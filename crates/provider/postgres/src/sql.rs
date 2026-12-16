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
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, NullEquality, ScalarValue, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::ExprSchemable;
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::{
    BinaryExpr, Cast, Distinct, Expr, FetchType, Join, JoinType, LogicalPlan, Operator, SkipType, TableScan,
};
use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, Ident, Value, ValueWithSpan, VisitMut, VisitorMut};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect as ParsedAs;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::PostgreSqlDialect;

use crate::types::{Column as Served, Tables, arrow_schema};
use n6k_fusion_core::split::visible;
use n6k_fusion_core::visible::typed;
use n6k_fusion_core::write::{ROW_ID, SOURCE, TARGET, coerced};

/// Rows come back in the plan's column order, named `c0, c1, …`.
pub fn to_sql(plan: &LogicalPlan, tables: &Tables) -> Result<String> {
    Ok(relation(plan, tables)?.sql)
}

pub fn relation(plan: &LogicalPlan, tables: &Tables) -> Result<Relation> {
    Writer { tables, relations: 0, fence: plan_can_fail(plan, tables)? }.relation(plan)
}

pub fn table_of<'a>(tables: &'a Tables, name: &TableReference) -> Result<&'a Vec<Served>> {
    tables
        .get(&(name.schema().unwrap_or_default().to_owned(), name.table().to_owned()))
        .ok_or_else(|| DataFusionError::Plan(format!("{name} is not served")))
}

pub fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn unsupported<T>(what: impl std::fmt::Display) -> Result<T> {
    Err(DataFusionError::NotImplemented(format!("{what} in postgres")))
}

/// A `SELECT` of `c0, c1, …`; `uuid` says which are uuids in Postgres, though the plan takes them for text.
pub struct Relation {
    pub sql: String,
    pub uuid: Vec<bool>,
}

/// What a column of the plan is called in the statement being written.
struct Named {
    plan: Column,
    sql: Column,
    /// What it is read as, where that is not its own type.
    cast: Option<DataType>,
    /// Read through `exact_double`.
    narrows: bool,
    uuid: bool,
}

struct From {
    /// The relations, as they follow `FROM`.
    sql: String,
    columns: Vec<Named>,
}

impl From {
    fn uuid(&self) -> Vec<bool> {
        self.columns.iter().map(|c| c.uuid).collect()
    }

    /// Every column, as `c0, c1, …`.
    fn all(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.sql.quoted_flat_name()).collect()
    }
}

fn select(items: &[String]) -> String {
    let items: Vec<String> = items.iter().enumerate().map(|(i, item)| format!("{item} AS \"c{i}\"")).collect();
    format!("SELECT {}", items.join(", "))
}

struct Writer<'a> {
    tables: &'a Tables,
    relations: usize,
    /// Rows a client may not see are dropped before anything else runs. Postgres otherwise orders the
    /// parts of a `WHERE` itself, and an error from a client's part can tell of such a row. It costs the
    /// client's part its indexes, so only where something can fail.
    fence: bool,
}

impl Writer<'_> {
    fn name(&mut self) -> String {
        self.relations += 1;
        format!("q{}", self.relations)
    }

    fn from(&mut self, input: &LogicalPlan) -> Result<From> {
        let relation = self.relation(input)?;
        let name = self.name();
        let columns = input
            .schema()
            .columns()
            .into_iter()
            .zip(relation.uuid)
            .enumerate()
            .map(|(i, (plan, uuid))| Named {
                plan,
                sql: Column::new(Some(name.as_str()), format!("c{i}")),
                cast: None,
                narrows: false,
                uuid,
            })
            .collect();
        Ok(From { sql: format!("({}) AS \"{name}\"", relation.sql), columns })
    }

    fn relation(&mut self, plan: &LogicalPlan) -> Result<Relation> {
        match plan {
            LogicalPlan::TableScan(scan) => self.scan(scan),
            LogicalPlan::SubqueryAlias(alias) => self.relation(&alias.input),
            LogicalPlan::Repartition(repartition) => self.relation(&repartition.input),
            LogicalPlan::Projection(projection) => {
                let mut from = self.from(&projection.input)?;
                let uuid = projection.expr.iter().map(|e| is_bare_uuid(e, &from.columns)).collect();
                let items = self.items(&projection.expr, &mut from)?;
                Ok(Relation { sql: format!("{} FROM {}", select(&items), from.sql), uuid })
            }
            LogicalPlan::Filter(filter) => {
                let mut from = self.from(&filter.input)?;
                let predicate = self.expr(&filter.predicate, &mut from)?;
                let sql = format!("{} FROM {} WHERE {predicate}", select(&from.all()), from.sql);
                Ok(Relation { sql, uuid: from.uuid() })
            }
            LogicalPlan::Sort(sort) => {
                let mut from = self.from(&sort.input)?;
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
                Ok(Relation { sql, uuid: from.uuid() })
            }
            LogicalPlan::Limit(limit) => {
                let from = self.from(&limit.input)?;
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
                Ok(Relation { sql, uuid: from.uuid() })
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let from = self.from(input)?;
                let items = select(&from.all()).replacen("SELECT", "SELECT DISTINCT", 1);
                Ok(Relation { sql: format!("{items} FROM {}", from.sql), uuid: from.uuid() })
            }
            LogicalPlan::Aggregate(aggregate) => {
                let groups = &aggregate.group_expr;
                if groups.iter().any(|e| matches!(e, Expr::GroupingSet(_))) {
                    return unsupported("grouping sets");
                }
                let mut from = self.from(&aggregate.input)?;
                let relations = from.sql.clone();
                let mut uuid: Vec<bool> = groups.iter().map(|e| is_bare_uuid(e, &from.columns)).collect();
                uuid.resize(groups.len() + aggregate.aggr_expr.len(), false);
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
                Ok(Relation { sql, uuid })
            }
            LogicalPlan::Window(window) => {
                let mut from = self.from(&window.input)?;
                let mut items = from.all();
                let mut uuid = from.uuid();
                items.extend(self.items(&window.window_expr, &mut from)?);
                uuid.resize(items.len(), false);
                Ok(Relation { sql: format!("{} FROM {}", select(&items), from.sql), uuid })
            }
            LogicalPlan::Union(union) => {
                let mut branches = Vec::new();
                for input in &union.inputs {
                    let from = self.from(input)?;
                    let items: Vec<String> = from
                        .columns
                        .iter()
                        .map(|c| c.sql.quoted_flat_name() + if c.uuid { "::text" } else { "" })
                        .collect();
                    branches.push(format!("({} FROM {})", select(&items), from.sql));
                }
                Ok(Relation { sql: branches.join(" UNION ALL "), uuid: vec![false; plan.schema().fields().len()] })
            }
            LogicalPlan::Join(join) => self.join(join),
            other => unsupported(format!("a {} node", other.display())),
        }
    }

    /// Its columns through their casts, then its filters over those.
    fn scan(&mut self, scan: &TableScan) -> Result<Relation> {
        let served = table_of(self.tables, &scan.table_name)?;
        let mut names: Vec<String> = scan.projected_schema.fields().iter().map(|f| f.name().clone()).collect();
        let projected = names.len();
        for column in scan.filters.iter().flat_map(Expr::column_refs) {
            if !names.contains(&column.name) {
                names.push(column.name.clone());
            }
        }
        let table = self.name();
        let mut items = Vec::new();
        let mut columns = Vec::new();
        let name = self.name();
        for (i, column) in names.into_iter().enumerate() {
            let plan = Column::new(Some(scan.table_name.clone()), column.clone());
            let sql = Column::new(Some(name.as_str()), format!("c{i}"));
            if column == ROW_ID && !served.iter().any(|c| c.name == ROW_ID) {
                items.push(row_id(&table));
                columns.push(Named { plan, sql, cast: None, narrows: false, uuid: false });
                continue;
            }
            let column_served = served
                .iter()
                .find(|c| c.name == column)
                .ok_or_else(|| DataFusionError::Plan(format!("{} has no column {column}", scan.table_name)))?;
            items.push(served_column(&table, column_served));
            columns.push(Named { plan, sql, cast: None, narrows: false, uuid: column_served.uuid });
        }
        let mut read = format!(
            "{} FROM {}.{} AS \"{table}\"",
            select(&items),
            quoted(scan.table_name.schema().unwrap_or_default()),
            quoted(scan.table_name.table()),
        );
        if let Some(visible) = visible(scan)? {
            let visible = row_expression(&typed(&visible, &arrow_schema(served))?, &table, served)?;
            let fence = if self.fence { " OFFSET 0" } else { "" };
            read += &format!(" WHERE {visible}{fence}");
        }
        let uuid = columns[..projected].iter().map(|c| c.uuid).collect();
        if scan.filters.is_empty() && scan.fetch.is_none() && scan.skip.is_none() {
            return Ok(Relation { sql: read, uuid });
        }
        let mut from = From { sql: format!("({read}) AS \"{name}\""), columns };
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
        Ok(Relation { sql, uuid })
    }

    fn join(&mut self, join: &Join) -> Result<Relation> {
        let left = self.from(&join.left)?;
        let right = self.from(&join.right)?;
        let (left_sql, right_sql) = (left.sql.clone(), right.sql.clone());
        let width = left.columns.len();
        let mut both = From { sql: String::new(), columns: left.columns };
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
        let mut uuid: Vec<bool> = kept_columns.iter().map(|c| c.uuid).collect();
        let matched = if join.null_aware {
            let [key] = &keys[..] else {
                return unsupported("IN over several columns");
            };
            let Expr::BinaryExpr(BinaryExpr { left, right, .. }) = cast_uuids(key.clone(), &both.columns)? else {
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
                uuid = both.uuid();
                format!("{} FROM {left_sql} {kind} JOIN {right_sql} ON {on}", select(&both.all()))
            }
            JoinType::LeftSemi | JoinType::RightSemi => format!("{} FROM {kept} WHERE {matched}", select(&items)),
            JoinType::LeftAnti | JoinType::RightAnti => {
                format!("{} FROM {kept} WHERE NOT ({matched})", select(&items))
            }
            JoinType::LeftMark | JoinType::RightMark => {
                items.push(matched);
                uuid.push(false);
                format!("{} FROM {kept}", select(&items))
            }
        };
        Ok(Relation { sql, uuid })
    }

    fn items(&mut self, exprs: &[Expr], from: &mut From) -> Result<Vec<String>> {
        exprs.iter().map(|e| self.item(e, from)).collect()
    }

    /// An expression whose value is passed on: a uuid column on its own stays one.
    fn item(&mut self, expr: &Expr, from: &mut From) -> Result<String> {
        if is_bare_uuid(expr, &from.columns) {
            return render(expr.clone(), &from.columns);
        }
        self.expr(expr, from)
    }

    /// A scalar subquery becomes a relation of one row, added to `from`.
    fn expr(&mut self, expr: &Expr, from: &mut From) -> Result<String> {
        let expr = expr.clone().transform_down(|e| {
            let Expr::ScalarSubquery(subquery) = &e else {
                return Ok(Transformed::no(e));
            };
            let relation = self.relation(&subquery.subquery)?;
            let name = self.name();
            let cast = if relation.uuid.contains(&true) { "::text" } else { "" };
            let one = format!("(SELECT ({}){cast} AS \"c0\") AS \"{name}\"", relation.sql);
            from.sql = if from.sql.is_empty() { one } else { format!("{} CROSS JOIN {one}", from.sql) };
            let column = Column::new(Some(name), "c0");
            from.columns.push(Named {
                plan: column.clone(),
                sql: column.clone(),
                cast: None,
                narrows: false,
                uuid: false,
            });
            Ok(Transformed::new(Expr::Column(column), true, TreeNodeRecursion::Jump))
        });
        render(cast_uuids(expr?.data, &from.columns)?, &from.columns)
    }
}

fn plan_can_fail(plan: &LogicalPlan, tables: &Tables) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        let schema = match node {
            LogicalPlan::TableScan(scan) => {
                found |= table_of(tables, &scan.table_name)?.iter().any(|c| c.narrows);
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            // Without a schema every cast counts as one that can fail.
            _ => node
                .inputs()
                .iter()
                .try_fold(DFSchema::empty(), |all, input| all.join(input.schema()))
                .unwrap_or_else(|_| DFSchema::empty()),
        };
        node.apply_expressions(|e| {
            found |= expression_can_fail(e, &schema);
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(found)
}

/// Unless everything in `expr` is known not to fail on any row.
fn expression_can_fail(expr: &Expr, schema: &DFSchema) -> bool {
    let is_text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let safe = |e: &Expr| match e {
        Expr::Column(_)
        | Expr::Literal(..)
        | Expr::Alias(_)
        | Expr::Not(_)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotUnknown(_)
        | Expr::Between(_)
        | Expr::InList(_)
        | Expr::Case(_)
        | Expr::ScalarSubquery(_)
        // These run on the rows a `WHERE` has kept.
        | Expr::AggregateFunction(_)
        | Expr::WindowFunction(_) => true,
        Expr::BinaryExpr(BinaryExpr { op, .. }) => matches!(
            op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::And
                | Operator::Or
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        ),
        // A pattern ending in an escape fails on the rows that match up to it.
        Expr::Like(like) => {
            like.escape_char.is_none()
                && matches!(&*like.pattern, Expr::Literal(ScalarValue::Utf8(Some(p)), _) if !p.contains('\\'))
        }
        Expr::ScalarFunction(call) => ["upper", "lower"].contains(&call.name()),
        Expr::Cast(cast) => match cast.expr.get_type(schema) {
            Ok(from) => {
                let to = cast.field.data_type();
                let widens = match (&from, to) {
                    (from, DataType::Float64) => from.is_integer() || *from == DataType::Float32,
                    (DataType::Int16, DataType::Int32) => true,
                    (from, DataType::Int64) => matches!(from, DataType::Int16 | DataType::Int32),
                    _ => false,
                };
                from == *to || is_text(to) || widens
            }
            Err(_) => false,
        },
        _ => false,
    };
    expr.exists(|e| Ok(!safe(e))).unwrap_or(true)
}

/// `expr`, a grant's, over the columns of `table`, on its row called `name`: columns are read as they are served, but
/// a numeric is rounded to its double, since an error would tell of a hidden row.
pub fn row_expression(expr: &Expr, name: &str, table: &[Served]) -> Result<String> {
    let columns: Vec<Named> = table
        .iter()
        .map(|c| Named {
            plan: Column::from_name(&c.name),
            sql: Column::new(Some(name), &c.name),
            cast: c.cast.map(|_| c.data_type.clone()),
            narrows: false,
            uuid: c.uuid,
        })
        .collect();
    render(cast_uuids(expr.clone(), &columns)?, &columns)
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
    pub fn new(table: &'a [Served], row: &str, source: Option<(&str, &SchemaRef, &[bool])>) -> Result<Self> {
        let mut fields = arrow_schema(table).fields().to_vec();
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
                cast: c.cast.filter(|_| !c.narrows).map(|_| c.data_type.clone()),
                narrows: c.narrows,
                uuid: c.uuid,
            })
            .collect();
        if has_row_id {
            let (plan, sql) = (Column::new(Some(TARGET), ROW_ID), Column::new(Some(row), CTID));
            columns.push(Named { plan, sql, cast: None, narrows: false, uuid: false });
        }
        if let Some((name, fields, uuid)) = source {
            schema = schema.join(&DFSchema::try_from_qualified_schema(SOURCE, fields)?)?;
            columns.extend(uuid.iter().enumerate().map(|(i, uuid)| Named {
                plan: Column::new(Some(SOURCE), format!("c{i}")),
                sql: Column::new(Some(name), format!("c{i}")),
                cast: None,
                narrows: false,
                uuid: *uuid,
            }));
        }
        Ok(Self { table, columns, schema: Arc::new(schema) })
    }

    pub fn expr(&self, expr: &Expr) -> Result<String> {
        render(cast_uuids(coerced(expr.clone(), &self.schema)?, &self.columns)?, &self.columns)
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
    let cast = column.cast.map(|cast| format!("::{cast}")).unwrap_or_default();
    format!("\"{table}\".{}{cast}", quoted(&column.name))
}

fn find<'a>(columns: &'a [Named], column: &Column) -> Option<&'a Named> {
    columns.iter().find(|c| c.plan == *column).or_else(|| {
        let mut named = columns.iter().filter(|c| column.relation.is_none() && c.plan.name == column.name);
        named.next().filter(|_| named.next().is_none())
    })
}

fn is_uuid(expr: &Expr, columns: &[Named]) -> bool {
    matches!(expr, Expr::Column(c) if find(columns, c).is_some_and(|c| c.uuid))
}

fn is_bare_uuid(expr: &Expr, columns: &[Named]) -> bool {
    match expr {
        Expr::Alias(alias) => is_bare_uuid(&alias.expr, columns),
        _ => is_uuid(expr, columns),
    }
}

/// A text equals a uuid's text exactly when it is a uuid as Postgres writes one, and equal.
fn is_canonical(expr: &Expr) -> bool {
    let Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) =
        expr
    else {
        return false;
    };
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => matches!(b, b'0'..=b'9' | b'a'..=b'f'),
        })
}

/// Casts uuid columns to text, except where comparing them as uuids says the same: that uses indexes.
fn cast_uuids(expr: Expr, columns: &[Named]) -> Result<Expr> {
    let uuid = |e: &Expr| is_uuid(e, columns);
    let leave = |e: Expr| Ok(Transformed::new(e, false, TreeNodeRecursion::Jump));
    expr.transform_down(|e| match &e {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq | Operator::NotEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom,
            right,
        }) if (uuid(left) && (uuid(right) || is_canonical(right))) || (is_canonical(left) && uuid(right)) => leave(e),
        Expr::InList(InList { expr, list, .. }) if uuid(expr) && list.iter().all(is_canonical) => leave(e),
        Expr::IsNull(inner) | Expr::IsNotNull(inner) if uuid(inner) => leave(e),
        Expr::Column(_) if uuid(&e) => {
            let text = Expr::Cast(Cast::new(Box::new(e), DataType::Utf8));
            Ok(Transformed::new(text, true, TreeNodeRecursion::Jump))
        }
        _ => Ok(Transformed::no(e)),
    })
    .map(|t| t.data)
}

fn render(expr: Expr, columns: &[Named]) -> Result<String> {
    let expr = expr
        .unalias_nested()
        .data
        .transform_down(|e| match e {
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
            // The unparser writes these as `inf`, a name, and `X'…'`, a bit string.
            Expr::Literal(ScalarValue::Float32(Some(f)), _) if !f.is_finite() => as_text_of(f, DataType::Float32),
            Expr::Literal(ScalarValue::Float64(Some(f)), _) if !f.is_finite() => as_text_of(f, DataType::Float64),
            Expr::Literal(ScalarValue::Binary(Some(bytes)), _) => {
                let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                as_text_of(format!("\\x{hex}"), DataType::Binary)
            }
            Expr::OuterReferenceColumn(..) | Expr::Placeholder(_) => unsupported(format!("the expression {e}")),
            _ => Ok(Transformed::no(e)),
        })?
        .data;
    Ok(format!("({})", quote_for_postgres(Unparser::new(&PostgreSqlDialect {}).expr_to_sql(&expr)?, columns)?))
}

fn as_text_of(value: impl std::fmt::Display, data_type: DataType) -> Result<Transformed<Expr>> {
    let text = Expr::Literal(ScalarValue::Utf8(Some(value.to_string())), None);
    Ok(Transformed::yes(Expr::Cast(Cast::new(Box::new(text), data_type))))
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
