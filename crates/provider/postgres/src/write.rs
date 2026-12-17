//! Writes to Postgres tables, each as one statement in the client's transaction.

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, RecordBatch, new_empty_array};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use tokio_postgres::types::{ToSql, Type};

use crate::sql::{Scope, quoted, relation, row_expression, served_column};
use crate::transaction::{Transaction, collected};
use crate::types::{Column as Served, Encoded, Tables, decode_rows, encode, sendable, sent_as, served};
use n6k_fusion_core::error::ProviderError;
use n6k_fusion_core::memory::{self, RowReservation};
use n6k_fusion_core::types::{self, ColumnError};
use n6k_fusion_core::write::typed;
use n6k_fusion_core::write::{Action, MERGE_ACTION, Matched, Output, Source, Then, When, Write};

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
    source: Option<Source>,
    columns: &'a Vec<Served>,
}

impl<'a> Writer<'a> {
    /// `source` is the write's: it is let go once its rows are ready to be sent.
    pub fn new(tables: &'a Tables, write: &'a Write, source: Option<Source>) -> Result<Self> {
        let columns = tables
            .get(&(write.schema.clone(), write.table.clone()))
            .ok_or_else(|| DataFusionError::Plan(format!("{} is not served", write.name())))?;
        Ok(Self { tables, write, source, columns })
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
        filter.map(|f| row_expression(&typed(f, served(self.columns).arrow())?, ROW, self.columns)).transpose()
    }

    /// `held` is to count what will be sent, twice: it is copied to be.
    fn take_encoded_source(&mut self, held: &MemoryReservation) -> Result<Option<Given>> {
        let of_insert = match &self.write.action {
            Action::Insert(columns) => Some(columns),
            _ => None,
        };
        Ok(match self.source.take() {
            None => None,
            Some(Source::Plan(plan)) => {
                let relation = relation(&plan, self.tables)?;
                let schema = numbered(plan.schema().as_arrow().fields().iter().map(|f| f.data_type().clone()));
                Some(Given { sql: relation.sql, schema, uuid: relation.uuid, params: Vec::new() })
            }
            Some(Source::Rows(rows)) => {
                let mut arrays = Arrays::new(rows.count(), held)?;
                let mut types = Vec::new();
                let whole = memory::reservation("a column");
                for i in 0..rows.schema.fields().len() {
                    whole.free();
                    let parts: Vec<&dyn Array> = rows.batches.iter().map(|b| b.column(i).as_ref()).collect();
                    let values = match parts[..] {
                        [] => new_empty_array(rows.schema.field(i).data_type()),
                        [_] => Arc::clone(rows.batches[0].column(i)),
                        _ => {
                            let sizes = parts.iter().map(|p| p.to_data().get_slice_memory_size());
                            whole.try_grow(sizes.sum::<Result<usize, _>>()?)?;
                            concat(&parts)?
                        }
                    };
                    let values = &values;
                    let (name, pg_type, to) = match of_insert {
                        Some(columns) => {
                            let column = self.column(&columns[i])?;
                            (column.name.clone(), column.assigned_as(), column.data_type.clone())
                        }
                        None => {
                            let to = match values.data_type() {
                                DataType::Null => types::Type::Text,
                                _ => {
                                    let of = types::Type::try_from(rows.schema.field(i))?;
                                    sendable(&of).ok_or_else(|| refused(format!("postgres has no {of}")))?
                                }
                            };
                            (format!("c{i}"), sent_as(&(&to).into()).map_err(refused)?, to)
                        }
                    };
                    let values = to.fit(values).map_err(|error| ColumnError { column: name.clone(), error })?;
                    types.push(values.data_type().clone());
                    arrays.push_column(&pg_type, values.as_ref()).map_err(|e| e.of_column(&name))?;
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
            .map(|(name, value)| {
                Ok((quoted(name), format!("{}::{}", scope.expr(value)?, self.column(name)?.assigned_as())))
            })
            .collect()
    }

    pub async fn run(mut self, transaction: &Transaction) -> Result<Output> {
        let held = memory::reservation("a write to postgres");
        let given = self.take_encoded_source(&held)?;
        let scope = self.scope(given.as_ref())?;
        let target = self.target();
        let from = given.as_ref().map(|g| format!("({}) AS {FROM}", g.sql));
        let write = self.write;
        let (verb, with, sql) = match &write.action {
            Action::Insert(columns) => {
                let policy = write.insert_check.filter();
                let returning = self.returning(policy, true)?;
                let sql = match &from {
                    None => format!("INSERT INTO {target} AS {ROW} DEFAULT VALUES RETURNING {returning}"),
                    Some(from) => {
                        let mut items = Vec::new();
                        for (i, name) in columns.iter().enumerate() {
                            items.push(format!("{FROM}.c{i}::{}", self.column(name)?.assigned_as()));
                        }
                        let names: Vec<String> = columns.iter().map(|c| quoted(c)).collect();
                        let (names, items) = (names.join(", "), items.join(", "));
                        format!(
                            "INSERT INTO {target} AS {ROW} ({names}) SELECT {items} FROM {from} RETURNING {returning}"
                        )
                    }
                };
                ("insert", None, sql)
            }
            Action::Update(set) => {
                let set = self.assignments(&scope, set)?;
                let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                let sql = format!(
                    "UPDATE {target} AS {ROW} SET {}{} WHERE {} RETURNING {}",
                    set.join(", "),
                    from.map(|f| format!(" FROM {f}")).unwrap_or_default(),
                    self.reached(&scope, write.condition.as_ref(), &[write.select.filter(), write.update.filter()])?,
                    self.returning(write.update_check.filter(), true)?,
                );
                ("update", None, sql)
            }
            Action::Delete => {
                let sql = format!(
                    "DELETE FROM {target} AS {ROW}{} WHERE {} RETURNING {}",
                    from.map(|f| format!(" USING {f}")).unwrap_or_default(),
                    self.reached(&scope, write.condition.as_ref(), &[write.select.filter(), write.delete.filter()])?,
                    self.returning(None, false)?,
                );
                ("delete", None, sql)
            }
            Action::Merge(whens) => {
                let Some(given) = &given else {
                    return Err(DataFusionError::Plan("a MERGE has no source".to_owned()));
                };
                match self.merge_sql(&scope, &given.sql, whens)? {
                    Some((with, sql)) => ("merge", Some(with), sql),
                    None if write.returning => return Ok(self.rows(Vec::new())),
                    None => return Ok(Output::Count(0)),
                }
            }
        };
        let params = given.map(|g| g.params).unwrap_or_default();
        let types: Vec<Type> = params.iter().map(|p| p.data_type.clone()).collect();
        let values: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as _).collect();
        let sql = match (&with, write.returning) {
            (Some(with), true) => format!("{with} {sql}"),
            (None, true) => sql,
            (Some(with), false) => format!("{with} {}", tallied(&format!("({sql})"))),
            (None, false) => {
                format!("WITH n6k_0 AS ({sql}) {}", tallied(&format!("(SELECT *, '{verb}' FROM n6k_0)")))
            }
        };
        let answered = memory::reservation("rows written");
        let rows = transaction
            .run(async |client| {
                let statement = client.prepare_typed(&sql, &types).await?;
                collected(client.query_raw(&statement, values).await?, &answered).await
            })
            .await?;
        drop(held);
        let twice = || refused("MERGE would change a row twice: several rows of its source meet it".to_owned());
        let broken = |verb: &str| ProviderError::broken_policy(verb, &write.schema, &write.table);
        let hidden = || ProviderError::hidden_returned(&write.schema, &write.table);
        if !write.returning {
            let row = rows.first().ok_or_else(|| DataFusionError::Internal("a tally without a row".to_owned()))?;
            if row.get("twice") {
                return Err(twice());
            }
            if let Some(verb) = row.get::<_, Option<&str>>("broken") {
                return Err(broken(verb));
            }
            return Ok(Output::Count(row.get::<_, i64>("written") as usize));
        }
        let answer = self.returning_schema();
        let width = answer.fields().len();
        // After them, for a MERGE: what was done, and whether any row was met twice.
        let holds = |row: &tokio_postgres::Row, i: usize| row.get::<_, bool>(width + i);
        for row in &rows {
            let verb = if verb == "merge" { row.get::<_, &str>(width + 2) } else { verb };
            if verb == "twice" {
                return Err(twice());
            }
            if !holds(row, 0) {
                return Err(broken(verb));
            }
            if !holds(row, 1) {
                return Err(hidden());
            }
        }
        let batch = decode_rows(&rows, &answer, self.tables)?;
        drop(rows);
        answered.free();
        let mut kept = RowReservation::default();
        kept.add(&batch)?;
        Ok(self.rows(vec![(batch, kept)]))
    }

    /// The columns of what RETURNING answers.
    fn returning_schema(&self) -> SchemaRef {
        let mut fields = served(self.columns).arrow().fields().to_vec();
        if matches!(self.write.action, Action::Merge(_)) {
            fields.push(Arc::new(Field::new(MERGE_ACTION, DataType::Utf8, true)));
        }
        Arc::new(Schema::new(fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()))
    }

    fn rows(&self, batches: Vec<(RecordBatch, RowReservation)>) -> Output {
        let batches = futures::stream::iter(batches.into_iter().map(|(batch, _)| Ok(batch)));
        Output::Rows(Box::pin(RecordBatchStreamAdapter::new(self.returning_schema(), batches)))
    }

    /// Which clause takes each pair, then a statement for each clause: they see the table as it was, so none sees
    /// what another did. Postgres's own MERGE needs version 15, and for its RETURNING 17. Its `WITH`, and what selects from
    /// that; `None` if it does nothing.
    fn merge_sql(&self, scope: &Scope<'_>, source: &str, whens: &[When]) -> Result<Option<(String, String)>> {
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
            pairs.push(format!(
                "SELECT {row}, {FROM}.n, {taken} FROM {target} AS {ROW} JOIN n6k_source AS {FROM} ON {on}"
            ));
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
                    let returning = self.returning(write.insert_check.filter(), true)?;
                    if names.is_empty() {
                        return Err(DataFusionError::NotImplemented("a MERGE that inserts only defaults".to_owned()));
                    }
                    let into = format!("({}) SELECT {}", names.join(", "), values.join(", "));
                    (
                        format!(
                            "INSERT INTO {target} AS {ROW} {into} FROM {with_source} WHERE {met} RETURNING {returning}"
                        ),
                        "insert",
                    )
                }
                Then::Update(set) => {
                    let set = self.assignments(scope, set)?;
                    let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                    let returning = self.returning(write.update_check.filter(), true)?;
                    let set = set.join(", ");
                    (
                        format!(
                            "UPDATE {target} AS {ROW} SET {set} FROM {with_source} WHERE {this} RETURNING {returning}"
                        ),
                        "update",
                    )
                }
                Then::Delete => {
                    let returning = self.returning(None, false)?;
                    (
                        format!("DELETE FROM {target} AS {ROW} USING {with_source} WHERE {this} RETURNING {returning}"),
                        "delete",
                    )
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
        let with = format!(
            "WITH n6k_source AS MATERIALIZED (SELECT row_number() OVER () AS n, q.* FROM ({source}) AS q), \
             n6k_pair(o, c, n, taken) AS MATERIALIZED ({}), {}",
            pairs.join(" UNION ALL "),
            done.join(", "),
        );
        Ok(Some((with, answers.join(" UNION ALL "))))
    }
}

/// Of `answers`, a relation of what `Writer::returning` answers and the verb: how many rows were written, the verb
/// of one that breaks its policy, and whether a MERGE met a row twice.
fn tallied(answers: &str) -> String {
    format!(
        "SELECT count(*) AS written, min(verb) FILTER (WHERE NOT keeps) AS broken, \
         coalesce(bool_or(verb = 'twice'), FALSE) AS twice FROM {answers} AS n6k_answer(keeps, shown, verb)"
    )
}

/// Why a column cannot be sent.
enum Unsent {
    Value(String),
    Memory(DataFusionError),
}

impl From<String> for Unsent {
    fn from(said: String) -> Self {
        Self::Value(said)
    }
}

impl Unsent {
    fn of_column(self, name: &str) -> DataFusionError {
        match self {
            Self::Value(said) => refused(format!("column {name:?}: {said}")),
            Self::Memory(error) => error,
        }
    }
}

fn numbered(types: impl Iterator<Item = DataType>) -> SchemaRef {
    Arc::new(Schema::new(types.enumerate().map(|(i, t)| Field::new(format!("c{i}"), t, true)).collect::<Vec<_>>()))
}

/// Rows as a `SELECT` of `c0, c1, …` over arrays, one a column: a statement's size does not grow with its rows, so
/// its constraints see them all at once.
struct Arrays<'a> {
    held: &'a MemoryReservation,
    params: Vec<Encoded>,
    /// Columns of `v`, the rows: `r` numbers them.
    names: Vec<String>,
    arrays: Vec<String>,
    items: Vec<String>,
    joins: String,
}

impl<'a> Arrays<'a> {
    fn new(rows: usize, held: &'a MemoryReservation) -> Result<Self> {
        let numbers = i32::try_from(rows).map_err(|_| DataFusionError::Execution("too many rows".to_owned()))?;
        let mut arrays = Self {
            held,
            params: Vec::new(),
            names: vec!["r".to_owned()],
            arrays: Vec::new(),
            items: Vec::new(),
            joins: String::new(),
        };
        let numbers = datafusion::arrow::array::PrimitiveArray::<Int32Type>::from_iter_values(0..numbers);
        let numbers = arrays.push_param(&numbers).map_err(|e| e.of_column("r"))?;
        arrays.arrays.push(numbers);
        Ok(arrays)
    }

    fn push_param(&mut self, values: &dyn Array) -> Result<String, Unsent> {
        let encoded = encode(values)?;
        self.held.try_grow(2 * encoded.size()).map_err(Unsent::Memory)?;
        self.params.push(encoded);
        Ok(format!("${}", self.params.len()))
    }

    fn push_column(&mut self, pg_type: &str, values: &dyn Array) -> Result<(), Unsent> {
        let n = self.names.len();
        self.names.push(format!("c{n}"));
        if !matches!(values.data_type(), DataType::List(_)) {
            let array = self.push_param(values)?;
            self.arrays.push(array);
            self.items.push(format!("v.c{n}::{pg_type}"));
            return Ok(());
        }
        // `unnest` flattens arrays of arrays, so lists go as their elements and the rows those are from.
        let lists = values.as_list::<i32>();
        let present = datafusion::arrow::array::BooleanArray::from_iter(
            (0..lists.len()).map(|i| lists.is_valid(i).then_some(true)),
        );
        let present = self.push_param(&present)?;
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
            concat(&elements).map_err(|e| e.to_string())?
        };
        let rows = self.push_param(&datafusion::arrow::array::Int32Array::from(rows))?;
        let elements = self.push_param(elements.as_ref())?;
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
