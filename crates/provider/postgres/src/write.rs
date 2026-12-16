//! Writes to Postgres tables, each as one statement in the client's transaction.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use tokio_postgres::types::{ToSql, Type};

use n6k_fusion_core::error::ProviderError;
use n6k_fusion_core::visible::typed;
use n6k_fusion_core::write::{Action, MERGE_ACTION, Matched, Output, Source, Then, When, Write, fitted};
use crate::sql::{Scope, quoted, relation, row_expression, served_column};
use crate::transaction::Transaction;
use crate::types::{Column as Served, Encoded, Tables, arrow_schema, decode_rows, encode, sendable, sent_as};

/// What a statement calls the row it writes, and that of its source.
const ROW: &str = "n6k_row";
const FROM: &str = "n6k_from";

fn refused(e: String) -> DataFusionError {
    DataFusionError::Execution(e)
}

/// The rows a write is given, as a `SELECT` of `c0, c1, …`.
struct Given {
    sql: String,
    schema: SchemaRef,
    /// Which are uuids in Postgres, though the plan takes them for text.
    uuid: Vec<bool>,
    params: Vec<Encoded>,
}

pub struct Writer<'a> {
    tables: &'a Tables,
    write: &'a Write,
    columns: &'a Vec<Served>,
}

impl<'a> Writer<'a> {
    pub fn new(tables: &'a Tables, write: &'a Write) -> Result<Self> {
        let columns = tables
            .get(&(write.schema.clone(), write.table.clone()))
            .ok_or_else(|| DataFusionError::Plan(format!("{} is not served", write.name())))?;
        Ok(Self { tables, write, columns })
    }

    fn column(&self, name: &str) -> Result<&Served> {
        self.columns
            .iter()
            .find(|c| c.name == name)
            .ok_or_else(|| DataFusionError::Plan(format!("{} has no column {name:?}", self.write.name())))
    }

    fn target(&self) -> String {
        format!("{}.{}", quoted(&self.write.schema), quoted(&self.write.table))
    }

    /// A grant's filter on the row a statement writes; `None` for all.
    fn granted(&self, filter: Option<&Expr>) -> Result<Option<String>> {
        filter.map(|f| row_expression(&typed(f, &arrow_schema(self.columns))?, ROW, self.columns)).transpose()
    }

    fn given(&self) -> Result<Option<Given>> {
        let of_insert = match &self.write.action {
            Action::Insert(columns) => Some(columns),
            _ => None,
        };
        Ok(match &self.write.source {
            None => None,
            Some(Source::Plan(plan)) => {
                let relation = relation(plan, self.tables)?;
                let schema = numbered(plan.schema().as_arrow().fields().iter().map(|f| f.data_type().clone()));
                Some(Given { sql: relation.sql, schema, uuid: relation.uuid, params: Vec::new() })
            }
            Some(Source::Rows(rows)) => {
                let all = concat_batches(&rows.schema, &rows.batches)?;
                let mut arrays = Arrays::new(all.num_rows())?;
                let mut types = Vec::new();
                for (i, values) in all.columns().iter().enumerate() {
                    let (name, pg_type, values): (String, String, ArrayRef) = match of_insert {
                        Some(columns) => {
                            let column = self.column(&columns[i])?;
                            let field = Field::new(&column.name, column.data_type.clone(), true);
                            (column.name.clone(), column.pg_type.clone(), fitted(values, &field)?)
                        }
                        None => {
                            let field = Field::new(format!("c{i}"), sendable(values.data_type()), true);
                            let sent = sent_as(field.data_type()).map_err(refused)?;
                            (field.name().clone(), sent, fitted(values, &field)?)
                        }
                    };
                    types.push(values.data_type().clone());
                    arrays.column(&pg_type, values.as_ref()).map_err(|e| refused(format!("column {name:?}: {e}")))?;
                }
                let uuid = vec![false; types.len()];
                Some(Given { sql: arrays.select(), schema: numbered(types.into_iter()), uuid, params: arrays.params })
            }
        })
    }

    fn scope(&self, given: Option<&Given>) -> Result<Scope<'a>> {
        Scope::new(self.columns, ROW, given.map(|g| (FROM, &g.schema, &g.uuid[..])))
    }

    /// Rows that meet the client's `condition` and that it may reach. Postgres runs the parts of an `AND` in an
    /// order of its own, and an error from a client's part can tell of a row it may not reach, so a part that can
    /// fail waits for the rest.
    fn reached(&self, scope: &Scope<'_>, condition: Option<&Expr>, grants: &[Option<&Expr>]) -> Result<String> {
        let reachable = grants.iter().filter_map(|g| self.granted(*g).transpose()).collect::<Result<Vec<_>>>()?;
        let reachable = reachable.join(" AND ");
        let Some(condition) = condition else {
            return Ok(if reachable.is_empty() { "TRUE".to_owned() } else { reachable });
        };
        let can_fail = scope.can_fail(condition)?;
        let condition = scope.expr(condition)?;
        Ok(match (reachable.is_empty(), can_fail) {
            (true, _) => condition,
            (false, false) => format!("{reachable} AND {condition}"),
            (false, true) => format!("CASE WHEN {reachable} THEN {condition} ELSE FALSE END"),
        })
    }

    /// What a write answers of each row: the row, if it is asked back, then whether it keeps to `policy`, and
    /// whether the client may see it.
    fn returning(&self, policy: Option<&Expr>, new: bool) -> Result<String> {
        let mut items = Vec::new();
        if self.write.returning {
            items.extend(self.columns.iter().map(|c| served_column(ROW, c)));
        }
        let shown = if self.write.returning && new { self.write.select.filter() } else { None };
        for filter in [policy, shown] {
            let keeps = self.granted(filter)?;
            items.push(keeps.map_or_else(|| "TRUE".to_owned(), |k| format!("({k}) IS TRUE")));
        }
        Ok(items.join(", "))
    }

    fn assignments(&self, scope: &Scope<'_>, set: &[(String, Expr)]) -> Result<Vec<(String, String)>> {
        set.iter()
            .map(|(name, value)| Ok((quoted(name), format!("{}::{}", scope.expr(value)?, self.column(name)?.pg_type))))
            .collect()
    }

    pub async fn run(&self, transaction: &Transaction) -> Result<Output> {
        let given = self.given()?;
        let scope = self.scope(given.as_ref())?;
        let target = self.target();
        let from = given.as_ref().map(|g| format!("({}) AS {FROM}", g.sql));
        let write = self.write;
        let (verb, sql) = match &write.action {
            Action::Insert(columns) => {
                let policy = write.insert.filter();
                let returning = self.returning(policy, true)?;
                let sql = match &from {
                    None => format!("INSERT INTO {target} AS {ROW} DEFAULT VALUES RETURNING {returning}"),
                    Some(from) => {
                        let mut items = Vec::new();
                        for (i, name) in columns.iter().enumerate() {
                            items.push(format!("{FROM}.c{i}::{}", self.column(name)?.pg_type));
                        }
                        let names: Vec<String> = columns.iter().map(|c| quoted(c)).collect();
                        let (names, items) = (names.join(", "), items.join(", "));
                        format!("INSERT INTO {target} AS {ROW} ({names}) SELECT {items} FROM {from} RETURNING {returning}")
                    }
                };
                ("insert", sql)
            }
            Action::Update(set) => {
                let policy = write.update.filter();
                let set = self.assignments(&scope, set)?;
                let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                let sql = format!(
                    "UPDATE {target} AS {ROW} SET {}{} WHERE {} RETURNING {}",
                    set.join(", "),
                    from.map(|f| format!(" FROM {f}")).unwrap_or_default(),
                    self.reached(&scope, write.condition.as_ref(), &[write.select.filter(), policy])?,
                    self.returning(policy, true)?,
                );
                ("update", sql)
            }
            Action::Delete => {
                let sql = format!(
                    "DELETE FROM {target} AS {ROW}{} WHERE {} RETURNING {}",
                    from.map(|f| format!(" USING {f}")).unwrap_or_default(),
                    self.reached(&scope, write.condition.as_ref(), &[write.select.filter(), write.delete.filter()])?,
                    self.returning(None, false)?,
                );
                ("delete", sql)
            }
            Action::Merge(whens) => {
                let Some(given) = &given else {
                    return Err(DataFusionError::Plan("a MERGE has no source".to_owned()));
                };
                match self.merge(&scope, &given.sql, whens)? {
                    Some(sql) => ("merge", sql),
                    None if write.returning => return Ok(self.rows(Vec::new())),
                    None => return Ok(Output::Count(0)),
                }
            }
        };
        let params = given.map(|g| g.params).unwrap_or_default();
        let types: Vec<Type> = params.iter().map(|p| p.data_type.clone()).collect();
        let values: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as _).collect();
        let rows = transaction
            .run(async |client| {
                let statement = client.prepare_typed(&sql, &types).await?;
                client.query(&statement, &values).await
            })
            .await?;
        let answer = self.answered();
        let width = if write.returning { answer.fields().len() } else { 0 };
        // After them, for a MERGE: what was done, and whether any row was met twice.
        let holds = |row: &tokio_postgres::Row, i: usize| row.get::<_, bool>(width + i);
        for row in &rows {
            let verb = if verb == "merge" { row.get::<_, &str>(width + 2) } else { verb };
            if verb == "twice" {
                return Err(refused("MERGE would change a row twice: several rows of its source meet it".to_owned()));
            }
            if !holds(row, 0) {
                return Err(ProviderError::broken_policy(verb, &write.schema, &write.table));
            }
            if !holds(row, 1) {
                return Err(ProviderError::hidden_returned(&write.schema, &write.table));
            }
        }
        if !write.returning {
            return Ok(Output::Count(rows.len()));
        }
        Ok(self.rows(vec![decode_rows(&rows, &answer, self.tables)?]))
    }

    /// The columns of what RETURNING answers.
    fn answered(&self) -> SchemaRef {
        let mut fields = arrow_schema(self.columns).fields().to_vec();
        if matches!(self.write.action, Action::Merge(_)) {
            fields.push(Arc::new(Field::new(MERGE_ACTION, DataType::Utf8, true)));
        }
        Arc::new(Schema::new(fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()))
    }

    fn rows(&self, batches: Vec<RecordBatch>) -> Output {
        let batches = futures::stream::iter(batches.into_iter().map(Ok));
        Output::Rows(Box::pin(RecordBatchStreamAdapter::new(self.answered(), batches)))
    }

    /// Which clause takes each pair, then a statement for each clause: they see the table as it was, so none sees
    /// what another did. Postgres's own MERGE needs version 15, and for its RETURNING 17. `None` if it does nothing.
    fn merge(&self, scope: &Scope<'_>, source: &str, whens: &[When]) -> Result<Option<String>> {
        let (target, write) = (self.target(), self.write);
        let visible = write.select.filter();
        let on = self.reached(scope, write.condition.as_ref(), &[visible])?;
        let seen = self.granted(visible)?.unwrap_or_else(|| "TRUE".to_owned());
        // Of the clauses for `matched`, the one that takes a row; null where it may not reach it, or does nothing.
        let taken = |matched: Matched| -> Result<Option<String>> {
            let mut cases = String::new();
            for (i, when) in whens.iter().enumerate().filter(|(_, w)| w.matched == matched) {
                let condition = match &when.condition {
                    Some(condition) => scope.expr(condition)?,
                    None => "TRUE".to_owned(),
                };
                let reach = match when.then {
                    Then::Update(_) => self.granted(write.update.filter())?,
                    Then::Delete => self.granted(write.delete.filter())?,
                    Then::Insert(_) | Then::Nothing => None,
                };
                let then = match (&when.then, reach) {
                    (Then::Nothing, _) => "NULL".to_owned(),
                    (_, Some(reach)) => format!("CASE WHEN {reach} THEN {i} END"),
                    (_, None) => i.to_string(),
                };
                cases += &format!(" WHEN {condition} THEN {then}");
            }
            Ok((!cases.is_empty()).then(|| format!("(CASE{cases} END)::int")))
        };
        let row = format!("{ROW}.tableoid, {ROW}.ctid");
        let mut pairs = Vec::new();
        if let Some(taken) = taken(Matched::Both)? {
            pairs.push(format!("SELECT {row}, {FROM}.n, {taken} FROM {target} AS {ROW} JOIN n6k_source AS {FROM} ON {on}"));
        }
        if let Some(taken) = taken(Matched::SourceOnly)? {
            pairs.push(format!(
                "SELECT NULL::oid, NULL::tid, {FROM}.n, {taken} FROM n6k_source AS {FROM} \
                 WHERE NOT EXISTS (SELECT 1 FROM {target} AS {ROW} WHERE {on})"
            ));
        }
        if let Some(taken) = taken(Matched::TargetOnly)? {
            pairs.push(format!(
                "SELECT {row}, NULL::bigint, {taken} FROM {target} AS {ROW} \
                 WHERE {seen} AND NOT EXISTS (SELECT 1 FROM n6k_source AS {FROM} WHERE {on})"
            ));
        }
        let mut done = Vec::new();
        let mut answers = Vec::new();
        for (i, when) in whens.iter().enumerate() {
            let with_source = format!("n6k_pair LEFT JOIN n6k_source AS {FROM} ON {FROM}.n = n6k_pair.n");
            let met = format!("n6k_pair.taken = {i}");
            let this = format!("{met} AND {ROW}.tableoid = n6k_pair.o AND {ROW}.ctid = n6k_pair.c");
            let (sql, verb) = match &when.then {
                Then::Nothing => continue,
                Then::Insert(set) => {
                    let set = self.assignments(scope, set)?;
                    let (names, values): (Vec<_>, Vec<_>) = set.into_iter().unzip();
                    let returning = self.returning(write.insert.filter(), true)?;
                    if names.is_empty() {
                        return Err(DataFusionError::NotImplemented("a MERGE that inserts only defaults".to_owned()));
                    }
                    let into = format!("({}) SELECT {}", names.join(", "), values.join(", "));
                    (format!("INSERT INTO {target} AS {ROW} {into} FROM {with_source} WHERE {met} RETURNING {returning}"), "insert")
                }
                Then::Update(set) => {
                    let set = self.assignments(scope, set)?;
                    let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                    let returning = self.returning(write.update.filter(), true)?;
                    let set = set.join(", ");
                    (format!("UPDATE {target} AS {ROW} SET {set} FROM {with_source} WHERE {this} RETURNING {returning}"), "update")
                }
                Then::Delete => {
                    let returning = self.returning(None, false)?;
                    (format!("DELETE FROM {target} AS {ROW} USING {with_source} WHERE {this} RETURNING {returning}"), "delete")
                }
            };
            let width = if write.returning { self.columns.len() } else { 0 };
            let names: Vec<String> = (0..width).map(|i| format!("r{i}")).collect();
            let named: String = names.iter().map(|n| format!("{n}, ")).collect();
            let action = if write.returning { format!("'{}'::text, ", verb.to_uppercase()) } else { String::new() };
            // Where a row is met twice, which of the two Postgres does is chance.
            let twice = "EXISTS (SELECT 1 FROM n6k_pair WHERE c IS NOT NULL AND taken IS NOT NULL GROUP BY o, c HAVING count(*) > 1)";
            answers.push(format!(
                "SELECT {named}{action}keeps, shown, CASE WHEN {twice} THEN 'twice' ELSE '{verb}' END FROM n6k_{i}"
            ));
            done.push(format!("n6k_{i}({named}keeps, shown) AS ({sql})"));
        }
        if answers.is_empty() {
            return Ok(None);
        }
        Ok(Some(format!(
            "WITH n6k_source AS MATERIALIZED (SELECT row_number() OVER () AS n, q.* FROM ({source}) AS q), \
             n6k_pair(o, c, n, taken) AS MATERIALIZED ({}), {} {}",
            pairs.join(" UNION ALL "),
            done.join(", "),
            answers.join(" UNION ALL "),
        )))
    }
}

fn numbered(types: impl Iterator<Item = DataType>) -> SchemaRef {
    Arc::new(Schema::new(types.enumerate().map(|(i, t)| Field::new(format!("c{i}"), t, true)).collect::<Vec<_>>()))
}

/// Rows as a `SELECT` of `c0, c1, …` over arrays, one a column: a statement's size does not grow with its rows, so
/// its constraints see them all at once.
struct Arrays {
    params: Vec<Encoded>,
    /// Columns of `v`, the rows: `r` numbers them.
    names: Vec<String>,
    arrays: Vec<String>,
    items: Vec<String>,
    joins: String,
}

impl Arrays {
    fn new(rows: usize) -> Result<Self> {
        let numbers = i32::try_from(rows).map_err(|_| DataFusionError::Execution("too many rows".to_owned()))?;
        let mut arrays = Self {
            params: Vec::new(),
            names: vec!["r".to_owned()],
            arrays: Vec::new(),
            items: Vec::new(),
            joins: String::new(),
        };
        let numbers = datafusion::arrow::array::PrimitiveArray::<Int32Type>::from_iter_values(0..numbers);
        let numbers = arrays.param(&numbers).map_err(DataFusionError::Execution)?;
        arrays.arrays.push(numbers);
        Ok(arrays)
    }

    fn param(&mut self, values: &dyn Array) -> Result<String, String> {
        self.params.push(encode(values)?);
        Ok(format!("${}", self.params.len()))
    }

    fn column(&mut self, pg_type: &str, values: &dyn Array) -> Result<(), String> {
        let n = self.names.len();
        self.names.push(format!("c{n}"));
        if !matches!(values.data_type(), DataType::List(_)) {
            let array = self.param(values)?;
            self.arrays.push(array);
            self.items.push(format!("v.c{n}::{pg_type}"));
            return Ok(());
        }
        // `unnest` flattens arrays of arrays, so lists go as their elements and the rows those are from.
        let lists = values.as_list::<i32>();
        let present = datafusion::arrow::array::BooleanArray::from_iter(
            (0..lists.len()).map(|i| lists.is_valid(i).then_some(true)),
        );
        let present = self.param(&present)?;
        self.arrays.push(present);
        let mut rows = Vec::new();
        let mut elements = Vec::new();
        for i in (0..lists.len()).filter(|&i| lists.is_valid(i)) {
            let list = lists.value(i);
            rows.extend(std::iter::repeat_n(i as i32, list.len()));
            elements.push(list);
        }
        let elements: Vec<&dyn Array> = elements.iter().map(AsRef::as_ref).collect();
        let elements = if elements.is_empty() {
            lists.values().slice(0, 0)
        } else {
            datafusion::arrow::compute::concat(&elements).map_err(|e| e.to_string())?
        };
        let rows = self.param(&datafusion::arrow::array::Int32Array::from(rows))?;
        let elements = self.param(elements.as_ref())?;
        self.joins += &format!(
            " LEFT JOIN (SELECT r, array_agg(e ORDER BY i) AS items \
             FROM unnest({rows}, {elements}) WITH ORDINALITY AS u(r, e, i) GROUP BY r) AS l{n} ON l{n}.r = v.r"
        );
        self.items.push(format!("CASE WHEN v.c{n} THEN coalesce(l{n}.items, '{{}}') END::{pg_type}"));
        Ok(())
    }

    fn select(&self) -> String {
        let items: Vec<String> = self.items.iter().enumerate().map(|(i, item)| format!("{item} AS c{i}")).collect();
        format!(
            "SELECT {} FROM unnest({}) AS v({}){} ORDER BY v.r",
            items.join(", "),
            self.arrays.join(", "),
            self.names.join(", "),
            self.joins,
        )
    }
}
