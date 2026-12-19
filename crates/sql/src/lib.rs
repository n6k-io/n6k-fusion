//! Writes a plan as one SQL statement, for a database whose `Dialect` says how it differs.
//!
//! DataFusion's unparser renders the expressions. The relations are written here: the unparser names
//! derived tables alike, loses track of their columns and drops one side of a mark join, so most
//! joins come out as SQL a database refuses. Every relation gets a name of its own and numbered columns,
//! so no name from a client reaches the database.
//!
//! sqlparser renders a quote inside a string undoubled when it follows a backslash or another quote,
//! taking it for already escaped. Postgres disagrees: `'a\'` is a whole string, so the rest of the
//! value would run as SQL, and `'a''b'` is `a'b`. Values come from clients, so every one is rewritten
//! by `Dialect::quote_value` before it becomes text.

pub mod write;

use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, NullEquality, ScalarValue, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    BinaryExpr, Cast, Distinct, Expr, FetchType, Join, JoinType, LogicalPlan, Operator, SkipType, TableScan,
};
use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, Ident, ValueWithSpan, VisitMut, VisitorMut};
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::unparser::Unparser;
use n6k_fusion_core::fence::{Fence, expression_can_fail, plan_can_fail};
use n6k_fusion_core::split;
use n6k_fusion_core::types::{Columns, Type, cast_call};
use n6k_fusion_core::write::typed;
use n6k_fusion_core::write::{ROW_ID, SOURCE, TARGET, coerced};
use n6k_fusion_executor_datafusion::functions::undeclared;

/// A column of a table, as a `Dialect` describes it.
pub trait Served {
    fn name(&self) -> &str;
    fn data_type(&self) -> &Type;
    /// Whether its own type is; only the database reads it if not.
    fn is_supported(&self) -> bool;
    /// Whether it is read through a cast to what it is served as.
    fn is_cast(&self) -> bool;
    /// Served as a narrower type than its own, which may not hold every value: read through `Dialect::narrowed`.
    fn narrows(&self) -> bool {
        false
    }
}

/// How a database's SQL differs.
pub trait Dialect: 'static {
    type Column: Served;
    /// In errors.
    const NAME: &'static str;
    /// Stands for a row's id until an expression has been rendered: no column can have the name.
    const ROW_ID_STAND_IN: &'static str;

    fn unparser() -> &'static dyn datafusion::sql::unparser::dialect::Dialect;
    fn parser() -> &'static dyn datafusion::sql::sqlparser::dialect::Dialect;
    /// A table's columns, as they are served.
    fn served(columns: &[Self::Column]) -> Columns;
    /// Whether the database reads and writes values of `of` as they are.
    fn has(of: &Type) -> bool;
    /// Whether it computes `name(args)` as fusion does, by DataFusion's name. A plan that calls another is not written,
    /// so its rows are read and the call computed after.
    fn has_function(name: &str, args: &[Type]) -> bool;
    /// `NULL` where `column` is, and an empty text where it is not.
    fn null_or_empty(column: &str) -> String;
    /// A column of the row called `table`, as it is served.
    fn served_column(table: &str, column: &Self::Column) -> String;
    /// `column` of the row called `table`, of one that `narrows`.
    fn narrowed(table: &str, column: &str) -> String;
    /// The id of the row called `name`.
    fn row_id(name: &str) -> String;
    /// A cast of `input` to `to` that DataFusion's own would not do. `raw`: what `input` names, of a column of a type
    /// that is not supported.
    fn cast(input: &Expr, to: &Type, raw: Option<&Column>) -> Result<Transformed<Expr>>;
    /// A constant, as the database takes it.
    fn literal(value: ScalarValue, metadata: Option<FieldMetadata>) -> Result<Transformed<Expr>>;
    /// A value, made safe to write as it is; a refusal says why it cannot be.
    fn quote_value(value: &mut ValueWithSpan) -> ControlFlow<String>;
    /// `value`, as `column` takes it.
    fn assigned(value: &str, column: &Self::Column) -> String;
    /// Whether it takes a `FULL JOIN`.
    const FULL_JOIN: bool = true;
    /// What follows a query to return `fetch` rows, or all, after the first `skip`.
    fn limit(fetch: Option<usize>, skip: usize) -> String {
        let mut sql = fetch.map(|fetch| format!(" LIMIT {fetch}")).unwrap_or_default();
        if skip > 0 {
            sql += &format!(" OFFSET {skip}");
        }
        sql
    }
    /// What follows a query that is to be run apart from what reads it.
    fn fence() -> &'static str {
        " OFFSET 0"
    }
    /// An `ORDER BY` key.
    fn sort_key(expr: &str, asc: bool, nulls_first: bool) -> String {
        let direction = if asc { "ASC" } else { "DESC" };
        let nulls = if nulls_first { "FIRST" } else { "LAST" };
        format!("{expr} {direction} NULLS {nulls}")
    }
    /// What the unparser wrote, where the database needs it otherwise.
    fn rewritten(_expr: &SqlExpr) -> Option<Result<SqlExpr, String>> {
        None
    }
}

/// The columns of each `(schema, table)` served.
pub type Tables<C> = HashMap<(String, String), Vec<C>>;

/// Rows come back in the plan's column order, named `c0, c1, …`.
pub fn to_sql<D: Dialect>(plan: &LogicalPlan, tables: &Tables<D::Column>) -> Result<String> {
    Ok(relation::<D>(plan, tables)?.sql)
}

pub fn relation<D: Dialect>(plan: &LogicalPlan, tables: &Tables<D::Column>) -> Result<Relation> {
    refuse_unlisted_calls::<D>(plan)?;
    let fence = plan_can_fail(plan, &|scan| reading_can_fail(tables, scan))?;
    let mut renderer = SqlRenderer::<D> { tables, relations: 0, fence };
    let relation = renderer.relation(plan)?;
    Ok(relation.served::<D>(&renderer.next_alias()))
}

fn refuse_unlisted_calls<D: Dialect>(plan: &LogicalPlan) -> Result<()> {
    let mut found = None;
    plan.apply_with_subqueries(|node| {
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        node.apply_expressions(|expr| {
            found = undeclared(expr, &schema, D::has_function)?;
            Ok(if found.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })
    })?;
    found.map_or(Ok(()), |call| unsupported::<D, _>(format!("the function {call}")))
}

pub fn columns_of<'a, C>(tables: &'a Tables<C>, name: &TableReference) -> Result<&'a Vec<C>> {
    tables
        .get(&(name.schema().unwrap_or_default().to_owned(), name.table().to_owned()))
        .ok_or_else(|| DataFusionError::Plan(format!("{name} is not served")))
}

fn reading_can_fail<C: Served>(tables: &Tables<C>, scan: &TableScan) -> Result<bool> {
    Ok(columns_of(tables, &scan.table_name)?.iter().any(Served::narrows))
}

pub fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn unsupported<D: Dialect, T>(what: impl std::fmt::Display) -> Result<T> {
    Err(DataFusionError::NotImplemented(format!("{what} in {}", D::NAME)))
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
    fn served<D: Dialect>(self, name: &str) -> Self {
        if !self.raw.contains(&true) {
            return self;
        }
        let items: Vec<String> = (self.raw.iter().enumerate())
            .map(|(i, raw)| {
                let column = format!("\"{name}\".\"c{i}\"");
                if *raw { D::null_or_empty(&column) } else { column }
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
    /// Holds the value of a column of a type that is not supported, which only the database reads.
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

/// Of no items, a `NULL` that nothing reads: not every database takes a `SELECT` of none.
fn select(items: &[String]) -> String {
    if items.is_empty() {
        return "SELECT NULL".to_owned();
    }
    let items: Vec<String> = items.iter().enumerate().map(|(i, item)| format!("{item} AS \"c{i}\"")).collect();
    format!("SELECT {}", items.join(", "))
}

struct SqlRenderer<'a, D: Dialect> {
    tables: &'a Tables<D::Column>,
    relations: usize,
    /// Rows a client may not see are dropped before anything else runs. A database otherwise orders the
    /// parts of a `WHERE` itself, and an error from a client's part can tell of such a row. It costs the
    /// client's part its indexes, so only where something can fail.
    fence: bool,
}

impl<D: Dialect> SqlRenderer<'_, D> {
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
                    keys.push(D::sort_key(&expr, key.asc, key.nulls_first));
                }
                let mut sql = format!("{} FROM {} ORDER BY {}", select(&from.all()), from.sql, keys.join(", "));
                sql += &D::limit(sort.fetch, 0);
                Ok(Relation::of(sql, from.raw()))
            }
            LogicalPlan::Limit(limit) => {
                let from = self.aliased_subquery(&limit.input)?;
                let fetch = match limit.get_fetch_type()? {
                    FetchType::Literal(fetch) => fetch,
                    FetchType::UnsupportedExpr => return unsupported::<D, _>("a computed LIMIT"),
                };
                let skip = match limit.get_skip_type()? {
                    SkipType::Literal(skip) => skip,
                    SkipType::UnsupportedExpr => return unsupported::<D, _>("a computed OFFSET"),
                };
                let sql = format!("{} FROM {}{}", select(&from.all()), from.sql, D::limit(fetch, skip));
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
                    return unsupported::<D, _>("grouping sets");
                }
                let mut from = self.aliased_subquery(&aggregate.input)?;
                let relations = from.sql.clone();
                let exprs: Vec<Expr> = groups.iter().chain(&aggregate.aggr_expr).cloned().collect();
                let items = self.items(&exprs, &mut from)?;
                if from.sql != relations {
                    return unsupported::<D, _>("a subquery in an aggregate");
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
                    let items: Vec<String> =
                        (from.columns.iter())
                            .map(|c| {
                                if c.raw {
                                    D::null_or_empty(&c.sql.quoted_flat_name())
                                } else {
                                    c.sql.quoted_flat_name()
                                }
                            })
                            .collect();
                    branches.push(format!("({} FROM {})", select(&items), from.sql));
                }
                Ok(Relation::of(branches.join(" UNION ALL "), vec![false; union.schema.fields().len()]))
            }
            LogicalPlan::Join(join) => self.join(join),
            LogicalPlan::Extension(node) if let Some(fence) = Fence::of(node) => {
                let from = self.aliased_subquery(&fence.input)?;
                Ok(Relation::of(format!("{} FROM {}{}", select(&from.all()), from.sql, D::fence()), from.raw()))
            }
            other => unsupported::<D, _>(format!("a {} node", other.display())),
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
            if column == ROW_ID && !served.iter().any(|c| c.name() == ROW_ID) {
                items.push(D::row_id(&table));
                columns.push(Named { plan, sql, cast: None, narrows: false, raw: false });
                continue;
            }
            let column_served = served
                .iter()
                .find(|c| c.name() == column)
                .ok_or_else(|| DataFusionError::Plan(format!("{} has no column {column}", scan.table_name)))?;
            let raw = !column_served.is_supported();
            items.push(if raw {
                format!("\"{table}\".{}", quoted(column_served.name()))
            } else {
                D::served_column(&table, column_served)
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
            let visible = row_expression::<D>(&typed(visible, D::served(served).arrow())?, &table, served)?;
            let fence = if self.fence { D::fence() } else { "" };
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
        sql += &D::limit(scan.fetch, scan.skip.unwrap_or(0));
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
            return unsupported::<D, _>("a subquery in a join condition");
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
                return unsupported::<D, _>("IN over several columns");
            };
            let Expr::BinaryExpr(BinaryExpr { left, right, .. }) = key.clone() else {
                return unsupported::<D, _>("this NOT IN");
            };
            let (left, right) = (render::<D>(*left, &both.columns)?, render::<D>(*right, &both.columns)?);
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
                if join.join_type == JoinType::Full && !D::FULL_JOIN {
                    return unsupported::<D, _>("a FULL JOIN");
                }
                if join.join_type == JoinType::Full && join.on.is_empty() {
                    return unsupported::<D, _>("a FULL JOIN without an equality");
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
        render::<D>(expr?.data, &from.columns)
    }
}

/// `expr`, a grant's, over the columns of `table`, on its row called `name`: columns are read as they are served, but
/// a numeric is rounded to its double, since an error would tell of a hidden row.
pub fn row_expression<D: Dialect>(expr: &Expr, name: &str, table: &[D::Column]) -> Result<String> {
    let columns: Vec<Named> = table
        .iter()
        .map(|c| Named {
            plan: Column::from_name(c.name()),
            sql: Column::new(Some(name), c.name()),
            cast: (c.is_cast() && c.is_supported()).then(|| c.data_type().storage()),
            narrows: false,
            raw: !c.is_supported(),
        })
        .collect();
    render::<D>(expr.clone(), &columns)
}

/// The columns a write's expressions name: those of the table's row, and of its source's.
pub struct Scope<'a, D: Dialect> {
    table: &'a [D::Column],
    columns: Vec<Named>,
    schema: Arc<DFSchema>,
}

impl<'a, D: Dialect> Scope<'a, D> {
    /// `row` and `source` are what the statement calls them.
    pub fn new(table: &'a [D::Column], row: &str, source: Option<(&str, &SchemaRef)>) -> Result<Self> {
        let mut fields = D::served(table).arrow().fields().to_vec();
        let has_row_id = !table.iter().any(|c| c.name() == ROW_ID);
        if has_row_id {
            fields.push(Arc::new(Field::new(ROW_ID, DataType::Int64, true)));
        }
        let mut schema = DFSchema::try_from_qualified_schema(TARGET, &Schema::new(fields))?;
        let mut columns: Vec<Named> = table
            .iter()
            .map(|c| Named {
                plan: Column::new(Some(TARGET), c.name()),
                sql: Column::new(Some(row), c.name()),
                cast: (c.is_cast() && !c.narrows() && c.is_supported()).then(|| c.data_type().storage()),
                narrows: c.narrows(),
                raw: !c.is_supported(),
            })
            .collect();
        if has_row_id {
            let (plan, sql) = (Column::new(Some(TARGET), ROW_ID), Column::new(Some(row), D::ROW_ID_STAND_IN));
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
        let expr = coerced(expr.clone(), &self.schema)?;
        // Refused, not computed elsewhere: a write runs whole in the database. To remove: compute such a value in
        // DataFusion over the rows the write reaches, and hand the database a write from that source of rows
        // (`write::Source::Rows`), as an `UPDATE … FROM` arrives on the wire.
        if let Some(call) = undeclared(&expr, &self.schema, D::has_function)? {
            return unsupported::<D, _>(format!("the function {call}"));
        }
        render::<D>(expr, &self.columns)
    }

    pub fn can_fail(&self, expr: &Expr) -> Result<bool> {
        let expr = coerced(expr.clone(), &self.schema)?;
        let read = expr.column_refs();
        let of_table = |c: &&D::Column| {
            read.iter().any(|r| r.name == c.name() && r.relation.as_ref().is_some_and(|r| r.table() == TARGET))
        };
        Ok(expression_can_fail(&expr, &self.schema) || self.table.iter().filter(of_table).any(|c| c.narrows()))
    }
}

fn find<'a>(columns: &'a [Named], column: &Column) -> Option<&'a Named> {
    columns.iter().find(|c| c.plan == *column).or_else(|| {
        let mut named = columns.iter().filter(|c| column.relation.is_none() && c.plan.name == column.name);
        named.next().filter(|_| named.next().is_none())
    })
}

fn render<D: Dialect>(expr: Expr, columns: &[Named]) -> Result<String> {
    let expr = expr.unalias_nested().data.transform_down(|e| rendered::<D>(e, columns))?.data;
    Ok(format!("({})", quote::<D>(Unparser::new(D::unparser()).expr_to_sql(&expr)?, columns)?))
}

fn rendered<D: Dialect>(e: Expr, columns: &[Named]) -> Result<Transformed<Expr>> {
    if let Some((input, _, to)) = cast_call(&e) {
        let raw = match input {
            Expr::Column(column) => find(columns, column).filter(|c| c.raw).map(|c| &c.sql),
            _ => None,
        };
        let input = input.clone().transform_down(|e| rendered::<D>(e, columns))?.data;
        return Ok(Transformed::new(D::cast(&input, to, raw)?.data, true, TreeNodeRecursion::Jump));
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
            unsupported::<D, _>("a subquery here")
        }
        Expr::Literal(value, metadata) if !value.is_null() => D::literal(value, metadata),
        Expr::Cast(cast) if Type::try_from(cast.field.as_ref()).is_ok_and(|of| !D::has(&of)) => {
            unsupported::<D, _>(format!("the type {}", cast.field.data_type()))
        }
        Expr::OuterReferenceColumn(..) | Expr::Placeholder(_) => unsupported::<D, _>(format!("the expression {e}")),
        _ => Ok(Transformed::no(e)),
    }
}

/// `expr`, with every value and name made safe to write.
pub fn quoted_expr<D: Dialect>(expr: SqlExpr) -> Result<SqlExpr> {
    quote::<D>(expr, &[])
}

fn quote<D: Dialect>(mut expr: SqlExpr, columns: &[Named]) -> Result<SqlExpr> {
    match expr.visit(&mut Quote::<D> { columns, dialect: PhantomData }) {
        ControlFlow::Continue(()) => Ok(expr),
        ControlFlow::Break(refusal) => Err(DataFusionError::Plan(refusal)),
    }
}

struct Quote<'a, D> {
    columns: &'a [Named],
    dialect: PhantomData<D>,
}

impl<D: Dialect> VisitorMut for Quote<'_, D> {
    type Break = String;

    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<String> {
        D::quote_value(value)
    }

    fn pre_visit_ident(&mut self, ident: &mut Ident) -> ControlFlow<String> {
        match ident.quote_style {
            // Quotes doubled here are rendered as they are; undoubled ones only sometimes double.
            Some('"') => ident.value = ident.value.replace('"', "\"\""),
            Some(quote) => return ControlFlow::Break(format!("{} has no {quote} identifiers", D::NAME)),
            None if ident.value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') => {}
            None => return ControlFlow::Break(format!("the name {:?} is not quoted", ident.value)),
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<String> {
        match D::rewritten(expr) {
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
            Some(narrowed) => D::narrowed(&row.value, &narrowed.sql.name),
            None if column.value == D::ROW_ID_STAND_IN => D::row_id(&row.value),
            None => return ControlFlow::Continue(()),
        };
        match Parser::new(D::parser()).try_with_sql(&sql).and_then(|mut p| p.parse_expr()) {
            Ok(parsed) => *expr = parsed,
            Err(e) => return ControlFlow::Break(e.to_string()),
        }
        if narrowed.is_some() {
            // Parsing undid its quoting.
            expr.visit(&mut Quote::<D> { columns: &[], dialect: PhantomData })?;
        }
        ControlFlow::Continue(())
    }
}
