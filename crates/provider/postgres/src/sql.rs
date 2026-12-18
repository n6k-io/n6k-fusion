//! Writes a plan as one Postgres statement.
//!
//! DataFusion's unparser renders the expressions. The relations are written here: the unparser names
//! derived tables alike, loses track of their columns and drops one side of a mark join, so most
//! joins come out as SQL Postgres refuses. Every relation gets a name of its own and numbered columns,
//! so no name from a client reaches Postgres.
//!
//! sqlparser renders a quote inside a string undoubled when it follows a backslash or another quote,
//! taking it for already escaped. Postgres disagrees: `'a\'` is a whole string, so the rest of the
//! value would run as SQL, and `'a''b'` is `a'b`. Values come from clients, so every one is rewritten
//! before it becomes text.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, NullEquality, ScalarValue, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    BinaryExpr, Cast, ColumnarValue, Distinct, Expr, FetchType, Join, JoinType, LogicalPlan, Operator,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, SkipType, TableScan, Volatility, lit,
};
use datafusion::sql::sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Value, ValueWithSpan, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect as ParsedAs;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::PostgreSqlDialect;

use crate::types::{self, Column as Served, Constant, Tables};
use n6k_fusion_core::fence::{Fence, expression_can_fail, plan_can_fail};
use n6k_fusion_core::split;
use n6k_fusion_core::types::{Type, cast_call};
use n6k_fusion_core::write::typed;
use n6k_fusion_core::write::{ROW_ID, SOURCE, TARGET, coerced};

/// Rows come back in the plan's column order, named `c0, c1, …`.
pub fn to_sql(plan: &LogicalPlan, tables: &Tables) -> Result<String> {
    Ok(relation(plan, tables)?.sql)
}

pub fn relation(plan: &LogicalPlan, tables: &Tables) -> Result<Relation> {
    let mut renderer =
        SqlRenderer { tables, relations: 0, fence: plan_can_fail(plan, &|scan| reading_can_fail(tables, scan))? };
    let relation = renderer.relation(plan)?;
    Ok(relation.served(&renderer.next_alias()))
}

pub fn columns_of<'a>(tables: &'a Tables, name: &TableReference) -> Result<&'a Vec<Served>> {
    tables
        .get(&(name.schema().unwrap_or_default().to_owned(), name.table().to_owned()))
        .ok_or_else(|| DataFusionError::Plan(format!("{name} is not served")))
}

fn reading_can_fail(tables: &Tables, scan: &TableScan) -> Result<bool> {
    Ok(columns_of(tables, &scan.table_name)?.iter().any(|c| c.narrows))
}

pub fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn unsupported<T>(what: impl std::fmt::Display) -> Result<T> {
    Err(DataFusionError::NotImplemented(format!("{what} in postgres")))
}

/// `NULL` where `column` is, and an empty text where it is not.
fn null_or_empty(column: &str) -> String {
    format!("(CASE WHEN {column} IS NULL THEN NULL ELSE ''::text END)")
}

/// A `SELECT` of `c0, c1, …`.
pub struct Relation {
    pub sql: String,
    /// Which of its columns hold the value of one of a type that is not supported.
    raw: Vec<bool>,
}

impl Relation {
    fn of(sql: String, raw: Vec<bool>) -> Self {
        Self { sql, raw }
    }

    /// Each column as it is served: of one of a type that is not supported, only whether it is NULL.
    fn served(self, name: &str) -> Self {
        if !self.raw.contains(&true) {
            return self;
        }
        let items: Vec<String> = (self.raw.iter().enumerate())
            .map(|(i, raw)| {
                let column = format!("\"{name}\".\"c{i}\"");
                if *raw { null_or_empty(&column) } else { column }
            })
            .collect();
        let raw = vec![false; items.len()];
        Self { sql: format!("{} FROM ({}) AS \"{name}\"", select(&items), self.sql), raw }
    }
}

/// What a column of the plan is called in the statement being written.
struct Named {
    plan: Column,
    sql: Column,
    /// What it is read as, where that is not its own type.
    cast: Option<DataType>,
    /// Read through `exact_double`.
    narrows: bool,
    /// Holds the value of a column of a type that is not supported, which only Postgres reads.
    raw: bool,
}

struct FromClause {
    /// The relations, as they follow `FROM`.
    sql: String,
    columns: Vec<Named>,
}

impl FromClause {
    /// Every column, as `c0, c1, …`.
    fn all(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.sql.quoted_flat_name()).collect()
    }

    fn raw(&self) -> Vec<bool> {
        self.columns.iter().map(|c| c.raw).collect()
    }
}

fn select(items: &[String]) -> String {
    let items: Vec<String> = items.iter().enumerate().map(|(i, item)| format!("{item} AS \"c{i}\"")).collect();
    format!("SELECT {}", items.join(", "))
}

struct SqlRenderer<'a> {
    tables: &'a Tables,
    relations: usize,
    /// Rows a client may not see are dropped before anything else runs. Postgres otherwise orders the
    /// parts of a `WHERE` itself, and an error from a client's part can tell of such a row. It costs the
    /// client's part its indexes, so only where something can fail.
    fence: bool,
}

impl SqlRenderer<'_> {
    fn next_alias(&mut self) -> String {
        self.relations += 1;
        format!("q{}", self.relations)
    }

    fn aliased_subquery(&mut self, input: &LogicalPlan) -> Result<FromClause> {
        let relation = self.relation(input)?;
        let name = self.next_alias();
        let columns = input
            .schema()
            .columns()
            .into_iter()
            .enumerate()
            .map(|(i, plan)| Named {
                plan,
                sql: Column::new(Some(name.as_str()), format!("c{i}")),
                cast: None,
                narrows: false,
                raw: relation.raw[i],
            })
            .collect();
        Ok(FromClause { sql: format!("({}) AS \"{name}\"", relation.sql), columns })
    }

    fn relation(&mut self, plan: &LogicalPlan) -> Result<Relation> {
        if let Some((scan, visible)) = split::scan(plan) {
            return self.scan(scan, visible);
        }
        match plan {
            LogicalPlan::SubqueryAlias(alias) => self.relation(&alias.input),
            LogicalPlan::Repartition(repartition) => self.relation(&repartition.input),
            LogicalPlan::Projection(projection) => {
                let mut from = self.aliased_subquery(&projection.input)?;
                let mut items = Vec::new();
                let mut raw = Vec::new();
                for expr in &projection.expr {
                    let passed = match expr.clone().unalias_nested().data {
                        Expr::Column(column) => find(&from.columns, &column).filter(|c| c.raw).map(|c| c.sql.clone()),
                        _ => None,
                    };
                    raw.push(passed.is_some());
                    items.push(match passed {
                        Some(column) => column.quoted_flat_name(),
                        None => self.item(expr, &mut from)?,
                    });
                }
                Ok(Relation::of(format!("{} FROM {}", select(&items), from.sql), raw))
            }
            LogicalPlan::Filter(filter) => {
                let mut from = self.aliased_subquery(&filter.input)?;
                let predicate = self.expr(&filter.predicate, &mut from)?;
                let sql = format!("{} FROM {} WHERE {predicate}", select(&from.all()), from.sql);
                Ok(Relation::of(sql, from.raw()))
            }
            LogicalPlan::Sort(sort) => {
                let mut from = self.aliased_subquery(&sort.input)?;
                let mut keys = Vec::new();
                for key in &sort.expr {
                    let expr = self.item(&key.expr, &mut from)?;
                    let direction = if key.asc { "ASC" } else { "DESC" };
                    let nulls = if key.nulls_first { "FIRST" } else { "LAST" };
                    keys.push(format!("{expr} {direction} NULLS {nulls}"));
                }
                let mut sql = format!("{} FROM {} ORDER BY {}", select(&from.all()), from.sql, keys.join(", "));
                if let Some(fetch) = sort.fetch {
                    sql += &format!(" LIMIT {fetch}");
                }
                Ok(Relation::of(sql, from.raw()))
            }
            LogicalPlan::Limit(limit) => {
                let from = self.aliased_subquery(&limit.input)?;
                let mut sql = format!("{} FROM {}", select(&from.all()), from.sql);
                match limit.get_fetch_type()? {
                    FetchType::Literal(Some(fetch)) => sql += &format!(" LIMIT {fetch}"),
                    FetchType::Literal(None) => {}
                    FetchType::UnsupportedExpr => return unsupported("a computed LIMIT"),
                }
                match limit.get_skip_type()? {
                    SkipType::Literal(0) => {}
                    SkipType::Literal(skip) => sql += &format!(" OFFSET {skip}"),
                    SkipType::UnsupportedExpr => return unsupported("a computed OFFSET"),
                }
                Ok(Relation::of(sql, from.raw()))
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let from = self.aliased_subquery(input)?;
                let items = select(&from.all()).replacen("SELECT", "SELECT DISTINCT", 1);
                Ok(Relation::of(format!("{items} FROM {}", from.sql), from.raw()))
            }
            LogicalPlan::Aggregate(aggregate) => {
                let groups = &aggregate.group_expr;
                if groups.iter().any(|e| matches!(e, Expr::GroupingSet(_))) {
                    return unsupported("grouping sets");
                }
                let mut from = self.aliased_subquery(&aggregate.input)?;
                let relations = from.sql.clone();
                let exprs: Vec<Expr> = groups.iter().chain(&aggregate.aggr_expr).cloned().collect();
                let items = self.items(&exprs, &mut from)?;
                if from.sql != relations {
                    return unsupported("a subquery in an aggregate");
                }
                let mut sql = format!("{} FROM {}", select(&items), from.sql);
                if !groups.is_empty() {
                    let positions: Vec<String> = (1..=groups.len()).map(|i| i.to_string()).collect();
                    sql += &format!(" GROUP BY {}", positions.join(", "));
                }
                Ok(Relation::of(sql, vec![false; exprs.len()]))
            }
            LogicalPlan::Window(window) => {
                let mut from = self.aliased_subquery(&window.input)?;
                let mut items = from.all();
                let mut raw = from.raw();
                items.extend(self.items(&window.window_expr, &mut from)?);
                raw.resize(items.len(), false);
                Ok(Relation::of(format!("{} FROM {}", select(&items), from.sql), raw))
            }
            LogicalPlan::Union(union) => {
                let mut branches = Vec::new();
                for input in &union.inputs {
                    let from = self.aliased_subquery(input)?;
                    let items: Vec<String> = (from.columns.iter())
                        .map(
                            |c| if c.raw { null_or_empty(&c.sql.quoted_flat_name()) } else { c.sql.quoted_flat_name() },
                        )
                        .collect();
                    branches.push(format!("({} FROM {})", select(&items), from.sql));
                }
                Ok(Relation::of(branches.join(" UNION ALL "), vec![false; union.schema.fields().len()]))
            }
            LogicalPlan::Join(join) => self.join(join),
            LogicalPlan::Extension(node) if let Some(fence) = Fence::of(node) => {
                let from = self.aliased_subquery(&fence.input)?;
                Ok(Relation::of(format!("{} FROM {} OFFSET 0", select(&from.all()), from.sql), from.raw()))
            }
            other => unsupported(format!("a {} node", other.display())),
        }
    }

    /// The columns of the rows that meet `visible`, through their casts, then its filters over those.
    fn scan(&mut self, scan: &TableScan, visible: Option<&Expr>) -> Result<Relation> {
        let served = columns_of(self.tables, &scan.table_name)?;
        let mut names: Vec<String> = scan.projected_schema.fields().iter().map(|f| f.name().clone()).collect();
        let projected = names.len();
        for column in scan.filters.iter().flat_map(Expr::column_refs) {
            if !names.contains(&column.name) {
                names.push(column.name.clone());
            }
        }
        let table = self.next_alias();
        let mut items = Vec::new();
        let mut columns = Vec::new();
        let name = self.next_alias();
        for (i, column) in names.into_iter().enumerate() {
            let plan = Column::new(Some(scan.table_name.clone()), column.clone());
            let sql = Column::new(Some(name.as_str()), format!("c{i}"));
            if column == ROW_ID && !served.iter().any(|c| c.name == ROW_ID) {
                items.push(row_id(&table));
                columns.push(Named { plan, sql, cast: None, narrows: false, raw: false });
                continue;
            }
            let column_served = served
                .iter()
                .find(|c| c.name == column)
                .ok_or_else(|| DataFusionError::Plan(format!("{} has no column {column}", scan.table_name)))?;
            let raw = !column_served.is_supported;
            items.push(if raw {
                format!("\"{table}\".{}", quoted(&column_served.name))
            } else {
                served_column(&table, column_served)
            });
            columns.push(Named { plan, sql, cast: None, narrows: false, raw });
        }
        let mut read = format!(
            "{} FROM {}.{} AS \"{table}\"",
            select(&items),
            quoted(scan.table_name.schema().unwrap_or_default()),
            quoted(scan.table_name.table()),
        );
        if let Some(visible) = visible {
            let visible = row_expression(&typed(visible, types::served(served).arrow())?, &table, served)?;
            let fence = if self.fence { " OFFSET 0" } else { "" };
            read += &format!(" WHERE {visible}{fence}");
        }
        if scan.filters.is_empty() && scan.fetch.is_none() && scan.skip.is_none() {
            return Ok(Relation::of(read, columns.iter().map(|c| c.raw).collect()));
        }
        let mut from = FromClause { sql: format!("({read}) AS \"{name}\""), columns };
        let filters = scan.filters.iter().map(|f| self.expr(f, &mut from)).collect::<Result<Vec<_>>>()?.join(" AND ");
        let mut sql = format!("{} FROM {}", select(&from.all()[..projected]), from.sql);
        if !filters.is_empty() {
            sql += &format!(" WHERE {filters}");
        }
        if let Some(fetch) = scan.fetch {
            sql += &format!(" LIMIT {fetch}");
        }
        if let Some(skip) = scan.skip {
            sql += &format!(" OFFSET {skip}");
        }
        Ok(Relation::of(sql, from.raw()[..projected].to_vec()))
    }

    fn join(&mut self, join: &Join) -> Result<Relation> {
        let left = self.aliased_subquery(&join.left)?;
        let right = self.aliased_subquery(&join.right)?;
        let (left_sql, right_sql) = (left.sql.clone(), right.sql.clone());
        let width = left.columns.len();
        let mut both = FromClause { sql: String::new(), columns: left.columns };
        both.columns.extend(right.columns);

        let equal = match join.null_equality {
            NullEquality::NullEqualsNothing => Operator::Eq,
            NullEquality::NullEqualsNull => Operator::IsNotDistinctFrom,
        };
        let mut keys = Vec::new();
        for (l, r) in &join.on {
            let pair = Expr::BinaryExpr(BinaryExpr::new(Box::new(l.clone()), equal, Box::new(r.clone())));
            keys.push(pair);
        }
        let on = keys.iter().chain(&join.filter).map(|e| self.expr(e, &mut both)).collect::<Result<Vec<_>>>()?;
        if !both.sql.is_empty() {
            return unsupported("a subquery in a join condition");
        }
        let on = if on.is_empty() { "TRUE".to_owned() } else { on.join(" AND ") };

        let (kept, other, kept_columns) = match join.join_type {
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                (&right_sql, &left_sql, &both.columns[width..])
            }
            _ => (&left_sql, &right_sql, &both.columns[..width]),
        };
        let mut items: Vec<String> = kept_columns.iter().map(|c| c.sql.quoted_flat_name()).collect();
        let mut raw: Vec<bool> = kept_columns.iter().map(|c| c.raw).collect();
        let matched = if join.null_aware {
            let [key] = &keys[..] else {
                return unsupported("IN over several columns");
            };
            let Expr::BinaryExpr(BinaryExpr { left, right, .. }) = key.clone() else {
                return unsupported("this NOT IN");
            };
            let (left, right) = (render(*left, &both.columns)?, render(*right, &both.columns)?);
            let compared = match &join.filter {
                Some(filter) => format!(" WHERE {}", self.expr(filter, &mut both)?),
                None => String::new(),
            };
            format!("{left} IN (SELECT {right} FROM {other}{compared})")
        } else {
            format!("EXISTS (SELECT 1 FROM {other} WHERE {on})")
        };
        let sql = match join.join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                if join.join_type == JoinType::Full && join.on.is_empty() {
                    return unsupported("a FULL JOIN without an equality");
                }
                let kind = match join.join_type {
                    JoinType::Inner => "INNER",
                    JoinType::Left => "LEFT",
                    JoinType::Right => "RIGHT",
                    _ => "FULL",
                };
                raw = both.raw();
                format!("{} FROM {left_sql} {kind} JOIN {right_sql} ON {on}", select(&both.all()))
            }
            JoinType::LeftSemi | JoinType::RightSemi => format!("{} FROM {kept} WHERE {matched}", select(&items)),
            JoinType::LeftAnti | JoinType::RightAnti => {
                format!("{} FROM {kept} WHERE NOT ({matched})", select(&items))
            }
            JoinType::LeftMark | JoinType::RightMark => {
                items.push(matched);
                raw.push(false);
                format!("{} FROM {kept}", select(&items))
            }
        };
        Ok(Relation::of(sql, raw))
    }

    fn items(&mut self, exprs: &[Expr], from: &mut FromClause) -> Result<Vec<String>> {
        exprs.iter().map(|e| self.item(e, from)).collect()
    }

    /// An expression whose value is passed on.
    fn item(&mut self, expr: &Expr, from: &mut FromClause) -> Result<String> {
        self.expr(expr, from)
    }

    /// A scalar subquery becomes a relation of one row, added to `from`.
    fn expr(&mut self, expr: &Expr, from: &mut FromClause) -> Result<String> {
        let expr = expr.clone().transform_down(|e| {
            let Expr::ScalarSubquery(subquery) = &e else {
                return Ok(Transformed::no(e));
            };
            let relation = self.relation(&subquery.subquery)?;
            let name = self.next_alias();
            let one = format!("(SELECT ({}) AS \"c0\") AS \"{name}\"", relation.sql);
            from.sql = if from.sql.is_empty() { one } else { format!("{} CROSS JOIN {one}", from.sql) };
            let column = Column::new(Some(name), "c0");
            from.columns.push(Named {
                plan: column.clone(),
                sql: column.clone(),
                cast: None,
                narrows: false,
                raw: false,
            });
            Ok(Transformed::new(Expr::Column(column), true, TreeNodeRecursion::Jump))
        });
        render(expr?.data, &from.columns)
    }
}

/// `expr`, a grant's, over the columns of `table`, on its row called `name`: columns are read as they are served, but
/// a numeric is rounded to its double, since an error would tell of a hidden row.
pub fn row_expression(expr: &Expr, name: &str, table: &[Served]) -> Result<String> {
    let columns: Vec<Named> = table
        .iter()
        .map(|c| Named {
            plan: Column::from_name(&c.name),
            sql: Column::new(Some(name), &c.name),
            cast: c.cast.filter(|_| c.is_supported).map(|_| c.data_type.storage()),
            narrows: false,
            raw: !c.is_supported,
        })
        .collect();
    render(expr.clone(), &columns)
}

/// Stands for `row_id` until an expression has been rendered: no expression names a `ctid` otherwise, since a table
/// cannot have a column of that name.
const CTID: &str = "ctid";

/// Where the row called `name` lies: its block, then its place there.
fn row_id(name: &str) -> String {
    let at = |i: usize| format!("((\"{name}\".ctid::text::point)[{i}])::bigint");
    format!("({} * 65536 + {})", at(0), at(1))
}

/// The columns a write's expressions name: those of the table's row, and of its source's.
pub struct Scope<'a> {
    table: &'a [Served],
    columns: Vec<Named>,
    schema: Arc<DFSchema>,
}

impl<'a> Scope<'a> {
    /// `row` and `source` are what the statement calls them.
    pub fn new(table: &'a [Served], row: &str, source: Option<(&str, &SchemaRef)>) -> Result<Self> {
        let mut fields = types::served(table).arrow().fields().to_vec();
        let has_row_id = !table.iter().any(|c| c.name == ROW_ID);
        if has_row_id {
            fields.push(Arc::new(Field::new(ROW_ID, DataType::Int64, true)));
        }
        let mut schema = DFSchema::try_from_qualified_schema(TARGET, &Schema::new(fields))?;
        let mut columns: Vec<Named> = table
            .iter()
            .map(|c| Named {
                plan: Column::new(Some(TARGET), &c.name),
                sql: Column::new(Some(row), &c.name),
                cast: c.cast.filter(|_| !c.narrows && c.is_supported).map(|_| c.data_type.storage()),
                narrows: c.narrows,
                raw: !c.is_supported,
            })
            .collect();
        if has_row_id {
            let (plan, sql) = (Column::new(Some(TARGET), ROW_ID), Column::new(Some(row), CTID));
            columns.push(Named { plan, sql, cast: None, narrows: false, raw: false });
        }
        if let Some((name, fields)) = source {
            schema = schema.join(&DFSchema::try_from_qualified_schema(SOURCE, fields)?)?;
            columns.extend((0..fields.fields().len()).map(|i| Named {
                plan: Column::new(Some(SOURCE), format!("c{i}")),
                sql: Column::new(Some(name), format!("c{i}")),
                cast: None,
                narrows: false,
                raw: false,
            }));
        }
        Ok(Self { table, columns, schema: Arc::new(schema) })
    }

    pub fn expr(&self, expr: &Expr) -> Result<String> {
        render(coerced(expr.clone(), &self.schema)?, &self.columns)
    }

    pub fn can_fail(&self, expr: &Expr) -> Result<bool> {
        let expr = coerced(expr.clone(), &self.schema)?;
        let read = expr.column_refs();
        let of_table = |c: &&Served| {
            read.iter().any(|r| r.name == c.name && r.relation.as_ref().is_some_and(|r| r.table() == TARGET))
        };
        Ok(expression_can_fail(&expr, &self.schema) || self.table.iter().filter(of_table).any(|c| c.narrows))
    }
}

/// A numeric as a double, or an error naming its column if digits would be lost. Postgres raises one only from a failing
/// cast; `left` makes that depend on the row, or it would fail when planned.
fn exact_double(table: &str, column: &str) -> String {
    let x = format!("\"{table}\".{}", quoted(column));
    let said = format!("column \"{column}\": more digits than the DOUBLE it is served as can hold");
    let said = said.replace('\\', "\\\\").replace('\'', "\\'");
    format!(
        "(CASE WHEN {x}::double precision::text::numeric <> {x} \
         THEN (E'{said}' || left({x}::text, 0))::double precision ELSE {x}::double precision END)"
    )
}

/// A column as it is served: through its cast.
pub fn served_column(table: &str, column: &Served) -> String {
    if column.narrows {
        return exact_double(table, &column.name);
    }
    if !column.is_supported {
        return null_or_empty(&format!("\"{table}\".{}", quoted(&column.name)));
    }
    let cast = column.cast.map(|cast| format!("::{cast}")).unwrap_or_default();
    format!("\"{table}\".{}{cast}", quoted(&column.name))
}

fn find<'a>(columns: &'a [Named], column: &Column) -> Option<&'a Named> {
    columns.iter().find(|c| c.plan == *column).or_else(|| {
        let mut named = columns.iter().filter(|c| column.relation.is_none() && c.plan.name == column.name);
        named.next().filter(|_| named.next().is_none())
    })
}

fn render(expr: Expr, columns: &[Named]) -> Result<String> {
    let expr = expr
        .unalias_nested()
        .data
        .transform_down(|e| {
            if let Some((input, _, to)) = cast_call(&e) {
                return cast(input, to, columns);
            }
            match e {
                Expr::Column(c) => {
                    let named = find(columns, &c).ok_or_else(|| DataFusionError::Plan(format!("no column {c}")))?;
                    let column = Expr::Column(named.sql.clone());
                    Ok(Transformed::new(
                        match &named.cast {
                            Some(cast) => Expr::Cast(Cast::new(Box::new(column), cast.clone())),
                            None => column,
                        },
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                }
                Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) | Expr::ScalarSubquery(_) => {
                    unsupported("a subquery here")
                }
                Expr::Literal(value, metadata) if !value.is_null() => literal(value, metadata),
                Expr::Cast(cast) if Type::try_from(cast.field.as_ref()).is_ok_and(|of| !types::has(&of)) => {
                    unsupported(format!("the type {}", cast.field.data_type()))
                }
                Expr::OuterReferenceColumn(..) | Expr::Placeholder(_) => unsupported(format!("the expression {e}")),
                _ => Ok(Transformed::no(e)),
            }
        })?
        .data;
    Ok(format!("({})", quote_for_postgres(Unparser::new(&PostgreSqlDialect {}).expr_to_sql(&expr)?, columns)?))
}

/// Postgres writes each of its types as text as a client does, and casts a column of a type that is not supported from
/// its own type.
fn cast(input: &Expr, to: &Type, columns: &[Named]) -> Result<Transformed<Expr>> {
    if *to == Type::Text {
        return Ok(Transformed::yes(Expr::Cast(Cast::new(Box::new(input.clone()), DataType::Utf8))));
    }
    let raw = match input {
        Expr::Column(column) => find(columns, column).filter(|c| c.raw),
        _ => None,
    };
    match raw {
        Some(raw) if types::has(to) => {
            let name = types::sent_as(to).map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let call = ScalarUDF::new_from_impl(PgCast::new()).call(vec![Expr::Column(raw.sql.clone()), lit(name)]);
            Ok(Transformed::new(call, true, TreeNodeRecursion::Jump))
        }
        _ => unsupported(format!("a cast to {to}")),
    }
}

/// `CAST(value AS name)`, for a Postgres type the unparser has no name for: the call is rewritten in `Quote`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgCast {
    signature: Signature,
}

const PG_CAST: &str = "n6k_pg_cast";

impl PgCast {
    fn new() -> Self {
        Self { signature: Signature::any(2, Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for PgCast {
    fn name(&self) -> &str {
        PG_CAST
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        unsupported("running a postgres cast")
    }
}

/// The `CAST` a `PgCast` call stands for.
fn pg_cast(call: &SqlExpr) -> Option<Result<SqlExpr, String>> {
    let SqlExpr::Function(function) = call else {
        return None;
    };
    if function.name.to_string() != PG_CAST {
        return None;
    }
    let FunctionArguments::List(list) = &function.args else {
        return Some(Err(format!("{call} has no arguments")));
    };
    let args: Vec<&SqlExpr> = (list.args.iter())
        .filter_map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        })
        .collect();
    let [value, SqlExpr::Value(ValueWithSpan { value: Value::SingleQuotedString(name), .. })] = &args[..] else {
        return Some(Err(format!("{call} is not a cast")));
    };
    let parsed =
        Parser::new(&ParsedAs {}).try_with_sql(&format!("CAST(NULL AS {name})")).and_then(|mut p| p.parse_expr());
    Some(match parsed {
        Ok(SqlExpr::Cast { kind, data_type, format, .. }) => {
            Ok(SqlExpr::Cast { kind, expr: Box::new((*value).clone()), data_type, format })
        }
        Ok(other) => Err(format!("{other} is not a cast")),
        Err(e) => Err(e.to_string()),
    })
}

fn literal(value: ScalarValue, metadata: Option<FieldMetadata>) -> Result<Transformed<Expr>> {
    let field = Field::new("", value.data_type(), true);
    let field = match &metadata {
        Some(metadata) => field.with_metadata(metadata.to_hashmap()),
        None => field,
    };
    let literal = |value| Expr::Literal(value, metadata.clone());
    let of = Type::try_from(&field);
    let constant = of.as_ref().ok().map(|of| types::constant(&value, of)).transpose()?.flatten();
    match constant {
        Some(Constant::Cast(text)) => {
            let cast = Cast::new(Box::new(Expr::Literal(ScalarValue::Utf8(Some(text)), None)), value.data_type());
            return Ok(Transformed::yes(Expr::Cast(cast)));
        }
        Some(Constant::Text(text)) => return Ok(Transformed::yes(Expr::Literal(ScalarValue::Utf8(Some(text)), None))),
        None => {}
    }
    let Ok(of) = of else {
        return Ok(Transformed::no(literal(value)));
    };
    if types::has(&of) {
        return Ok(Transformed::no(literal(value)));
    }
    match types::exactly(&value, &of)? {
        Some(same) => self::literal(same, None).map(|made| Transformed::yes(made.data)),
        None => unsupported(format!("the value {value}")),
    }
}

fn quote_for_postgres(mut expr: SqlExpr, columns: &[Named]) -> Result<SqlExpr> {
    match expr.visit(&mut Quote { columns }) {
        ControlFlow::Continue(()) => Ok(expr),
        ControlFlow::Break(refusal) => Err(DataFusionError::Plan(refusal)),
    }
}

struct Quote<'a> {
    columns: &'a [Named],
}

impl VisitorMut for Quote<'_> {
    type Break = String;

    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<String> {
        match &mut value.value {
            // `E'…'` is rendered with every quote and backslash escaped.
            Value::SingleQuotedString(s) => {
                if s.contains(['\'', '\\']) {
                    value.value = Value::EscapedStringLiteral(std::mem::take(s));
                }
                ControlFlow::Continue(())
            }
            Value::EscapedStringLiteral(_) | Value::Number(..) | Value::Boolean(_) | Value::Null => {
                ControlFlow::Continue(())
            }
            other => ControlFlow::Break(format!("n6k-fusion does not send the literal {other:?} to postgres")),
        }
    }

    fn pre_visit_ident(&mut self, ident: &mut Ident) -> ControlFlow<String> {
        match ident.quote_style {
            // Quotes doubled here are rendered as they are; undoubled ones only sometimes double.
            Some('"') => ident.value = ident.value.replace('"', "\"\""),
            Some(quote) => return ControlFlow::Break(format!("postgres has no {quote} identifiers")),
            None if ident.value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') => {}
            None => return ControlFlow::Break(format!("the name {:?} is not quoted", ident.value)),
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<String> {
        match pg_cast(expr) {
            Some(Ok(cast)) => *expr = cast,
            Some(Err(refusal)) => return ControlFlow::Break(refusal),
            None => {}
        }
        let SqlExpr::CompoundIdentifier(name) = expr else {
            return ControlFlow::Continue(());
        };
        let [row, column] = &name[..] else {
            return ControlFlow::Continue(());
        };
        let narrowed = self.columns.iter().find(|c| {
            c.narrows
                && c.sql.relation.as_ref().is_some_and(|r| r.table() == row.value)
                && c.sql.name.replace('"', "\"\"") == column.value
        });
        let sql = match narrowed {
            Some(narrowed) => exact_double(&row.value, &narrowed.sql.name),
            None if column.value == CTID => row_id(&row.value),
            None => return ControlFlow::Continue(()),
        };
        match Parser::new(&ParsedAs {}).try_with_sql(&sql).and_then(|mut p| p.parse_expr()) {
            Ok(parsed) => *expr = parsed,
            Err(e) => return ControlFlow::Break(e.to_string()),
        }
        if narrowed.is_some() {
            // Parsing undid its quoting.
            expr.visit(&mut Quote { columns: &[] })?;
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn parsed(sql: &str) -> SqlExpr {
        Parser::new(&PostgreSqlDialect {}).try_with_sql(sql).unwrap().parse_expr().unwrap()
    }

    /// Every string of up to 6 of the characters that matter survives rendering, as a value and as
    /// a name: Postgres's own reading of the text gives it back, with nothing left over.
    #[test]
    fn rendering_round_trips() {
        let alphabet = ['\'', '"', '\\', 'a'];
        let mut strings = vec![String::new()];
        let mut last = strings.clone();
        for _ in 0..6 {
            last = last.iter().flat_map(|s| alphabet.map(|c| format!("{s}{c}"))).collect();
            strings.extend(last.iter().cloned());
        }
        for s in strings.iter().filter(|s| !s.is_empty()) {
            let value = SqlExpr::Value(Value::SingleQuotedString(s.clone()).into());
            let text = format!("SELECT {} AS {}", quote_for_postgres(value, &[]).unwrap(), quoted(s));
            assert_eq!(read_select(&text), (s.clone(), s.clone()), "{text}");
        }
    }

    #[test]
    fn casts_to_text_as_postgres_does() {
        let column = Column::new(Some("t"), "u");
        let named = [Named { plan: column.clone(), sql: column.clone(), cast: None, narrows: false, raw: false }];
        let u = Expr::Column(column);
        assert_eq!(render(Type::Text.cast(&Type::Uuid, u.clone()), &named).unwrap(), "(CAST(\"t\".\"u\" AS VARCHAR))");
        assert!(render(Type::Uuid.cast(&Type::Text, u), &named).is_err());
    }

    /// Reads `SELECT <string> AS <name>` by Postgres's lexical rules.
    fn read_select(text: &str) -> (String, String) {
        let rest = text.strip_prefix("SELECT ").unwrap();
        let (value, rest) = match rest.strip_prefix("E'") {
            Some(rest) => read_quoted(rest, '\'', true),
            None => read_quoted(rest.strip_prefix('\'').unwrap(), '\'', false),
        };
        let (name, rest) = read_quoted(rest.strip_prefix(" AS \"").unwrap(), '"', false);
        assert_eq!(rest, "", "{text}");
        (value, name)
    }

    fn read_quoted(text: &str, quote: char, backslash_escapes: bool) -> (String, &str) {
        let mut out = String::new();
        let mut chars = text.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            if backslash_escapes && c == '\\' {
                out.push(chars.next().unwrap().1);
            } else if c != quote {
                out.push(c);
            } else if chars.peek().is_some_and(|(_, next)| *next == quote) {
                out.push(quote);
                chars.next();
            } else {
                return (out, &text[i + 1..]);
            }
        }
        panic!("unterminated: {text}");
    }

    #[test]
    fn refuses_what_it_cannot_quote() {
        assert!(quote_for_postgres(parsed("$$x$$"), &[]).is_err());
    }
}
