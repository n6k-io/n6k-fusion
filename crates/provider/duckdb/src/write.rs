//! Writes to DuckDB tables, each as statements in the client's transaction.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use duckdb::Connection;
use n6k_fusion_core::error::ProviderError;
use n6k_fusion_core::memory::RowReservation;
use n6k_fusion_core::types::{Columns, Type};
use n6k_fusion_core::write::{Action, MERGE_ACTION, Matched, Output, Source, Then, When, Write, typed};
use n6k_fusion_sql::{Scope as AnyScope, quoted, relation, row_expression};

use crate::sql::Duck;
use crate::transaction::{Transaction, duck_error};
use crate::types::{Column, Tables, served};

type Scope<'a> = AnyScope<'a, Duck>;

/// What UPDATE and DELETE call the row they write, and what a statement calls its source.
const ROW: &str = "n6k_row";
const FROM: &str = "n6k_from";
/// Where given rows are put for a statement to read.
const GIVEN: &str = "n6k_given";

fn refused(e: String) -> DataFusionError {
    DataFusionError::Execution(e)
}

/// The rows a write is given, as a `SELECT` of `c0, c1, …`.
struct Given {
    sql: String,
    schema: SchemaRef,
    /// Rows to put in `GIVEN` first, with the DuckDB type of each column.
    rows: Option<(RecordBatch, Vec<String>)>,
}

/// One statement, and what each row it answers is: a write's own `RETURNING`, or that of a MERGE's clause.
struct Statement {
    sql: String,
    verb: &'static str,
}

pub struct Writer<'a> {
    tables: &'a Tables,
    write: &'a Write,
    source: Option<Source>,
    columns: &'a Vec<Column>,
}

impl<'a> Writer<'a> {
    /// `source` is the write's: it is let go once its rows are ready to be sent.
    pub fn new(tables: &'a Tables, write: &'a Write, source: Option<Source>) -> Result<Self> {
        let columns = tables
            .get(&(write.schema.clone(), write.table.clone()))
            .ok_or_else(|| DataFusionError::Plan(format!("{} is not served", write.name())))?;
        Ok(Self { tables, write, source, columns })
    }

    fn column(&self, name: &str) -> Result<&Column> {
        self.columns
            .iter()
            .find(|c| c.name == name)
            .ok_or_else(|| DataFusionError::Plan(format!("{} has no column {name:?}", self.write.name())))
    }

    fn target(&self) -> String {
        format!("{}.{}", quoted(&self.write.schema), quoted(&self.write.table))
    }

    /// What an INSERT's RETURNING calls the row: DuckDB takes no alias there.
    fn inserted(&self) -> &str {
        &self.write.table
    }

    /// A grant's filter on the row a statement calls `row`; `None` for all.
    fn granted(&self, filter: Option<&Expr>, row: &str) -> Result<Option<String>> {
        filter.map(|f| row_expression::<Duck>(&typed(f, served(self.columns).arrow())?, row, self.columns)).transpose()
    }

    fn take_source(&mut self) -> Result<Option<Given>> {
        let of_insert = match &self.write.action {
            Action::Insert(columns) => Some(columns),
            _ => None,
        };
        Ok(match self.source.take() {
            None => None,
            Some(Source::Plan(plan)) => {
                let relation = relation::<Duck>(&plan, self.tables)?;
                let schema = numbered(plan.schema().as_arrow().fields().iter().map(|f| f.as_ref().clone()));
                Some(Given { sql: relation.sql, schema, rows: None })
            }
            Some(Source::Rows(rows)) => {
                let batch = concat_batches(&rows.schema, &rows.batches)?;
                let mut columns = Vec::new();
                let mut fields = Vec::new();
                let mut names = Vec::new();
                let mut items = Vec::new();
                let mut served = Vec::new();
                for i in 0..rows.schema.fields().len() {
                    let given = rows.schema.field(i);
                    let (name, duck_type, to) = match of_insert {
                        Some(columns) => {
                            let column = self.column(&columns[i])?;
                            (column.name.clone(), column.duck_type.clone(), column.data_type.clone())
                        }
                        None => {
                            let of = Type::try_from(given)?;
                            (format!("c{i}"), of.to_string(), of)
                        }
                    };
                    let values =
                        to.fit_of(given, batch.column(i)).map_err(|e| refused(format!("column {name:?}: {e}")))?;
                    served.push(to.field("", true));
                    if to.has_duckdb_layout() {
                        // Appended, DuckDB's own layouts are misread: these go as text, cast there.
                        let texts = (0..values.len()).map(|at| match values.is_null(at) {
                            true => Ok(None),
                            false => to.write_constant(&values.slice(at, 1)).map(Some).ok_or_else(|| {
                                refused(format!("column {name:?}: a value of {to} cannot be sent to duckdb"))
                            }),
                        });
                        let texts: StringArray = texts.collect::<Result<_>>()?;
                        fields.push(Field::new(format!("c{i}"), DataType::Utf8, true));
                        columns.push(Arc::new(texts) as ArrayRef);
                        items.push(format!("CAST(c{i} AS {duck_type}) AS c{i}"));
                        names.push("VARCHAR".to_owned());
                        continue;
                    }
                    let values = to.to_duckdb(&values).map_err(|e| refused(format!("column {name:?}: {e}")))?;
                    fields.push(to.duckdb_field(&format!("c{i}"), true));
                    columns.push(values);
                    items.push(format!("c{i}"));
                    names.push(duck_type);
                }
                let held = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
                let schema = numbered(served.into_iter());
                let sql = format!("SELECT {} FROM {GIVEN} ORDER BY rowid", items.join(", "));
                Some(Given { sql, schema, rows: Some((held, names)) })
            }
        })
    }

    fn scope(&self, row: &str, given: Option<&Given>) -> Result<Scope<'a>> {
        Scope::new(self.columns, row, given.map(|g| (FROM, &g.schema)))
    }

    /// Rows that meet the client's `condition` and that it may reach; a part that can fail waits for the rest.
    fn reached(&self, scope: &Scope<'_>, condition: Option<&Expr>, grants: &[Option<&Expr>]) -> Result<String> {
        let reachable = grants.iter().filter_map(|g| self.granted(*g, ROW).transpose()).collect::<Result<Vec<_>>>()?;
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

    /// What a write answers of each row, called `row`: the row, if it is asked back, then whether it keeps to
    /// `policy`, and whether the client may see it.
    fn returning(&self, row: &str, policy: Option<&Expr>, new: bool) -> Result<String> {
        let mut items = Vec::new();
        if self.write.returning {
            items.extend(self.columns.iter().map(|c| <Duck as n6k_fusion_sql::Dialect>::served_column(row, c)));
        }
        let shown = if self.write.returning && new { self.write.select.filter() } else { None };
        for filter in [policy, shown] {
            let keeps = self.granted(filter, row)?;
            items.push(keeps.map_or_else(|| "TRUE".to_owned(), |k| format!("({k}) IS TRUE")));
        }
        Ok(items.join(", "))
    }

    fn assignments(&self, scope: &Scope<'_>, set: &[(String, Expr)]) -> Result<Vec<(String, String)>> {
        set.iter()
            .map(|(name, value)| {
                Ok((quoted(name), format!("CAST({} AS {})", scope.expr(value)?, self.column(name)?.duck_type)))
            })
            .collect()
    }

    pub async fn run(mut self, transaction: &Transaction) -> Result<Output> {
        let given = self.take_source()?;
        let target = self.target();
        let from = given.as_ref().map(|g| format!("({}) AS {FROM}", g.sql));
        let write = self.write;
        let (prepare, statements) = match &write.action {
            Action::Insert(columns) => {
                let returning = self.returning(self.inserted(), write.insert_check.filter(), true)?;
                let sql = match &from {
                    None => format!("INSERT INTO {target} DEFAULT VALUES RETURNING {returning}"),
                    Some(from) => {
                        let mut items = Vec::new();
                        for (i, name) in columns.iter().enumerate() {
                            items.push(format!("CAST({FROM}.c{i} AS {})", self.column(name)?.duck_type));
                        }
                        let names: Vec<String> = columns.iter().map(|c| quoted(c)).collect();
                        let (names, items) = (names.join(", "), items.join(", "));
                        format!("INSERT INTO {target} ({names}) SELECT {items} FROM {from} RETURNING {returning}")
                    }
                };
                (Vec::new(), vec![Statement { sql, verb: "insert" }])
            }
            Action::Update(set) => {
                let scope = self.scope(ROW, given.as_ref())?;
                let set = self.assignments(&scope, set)?;
                let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                let sql = format!(
                    "UPDATE {target} AS {ROW} SET {}{} WHERE {} RETURNING {}",
                    set.join(", "),
                    from.map(|f| format!(" FROM {f}")).unwrap_or_default(),
                    self.reached(&scope, write.condition.as_ref(), &[write.select.filter(), write.update.filter()])?,
                    self.returning(ROW, write.update_check.filter(), true)?,
                );
                (Vec::new(), vec![Statement { sql, verb: "update" }])
            }
            Action::Delete => {
                let scope = self.scope(ROW, given.as_ref())?;
                let sql = format!(
                    "DELETE FROM {target} AS {ROW}{} WHERE {} RETURNING {}",
                    from.map(|f| format!(" USING {f}")).unwrap_or_default(),
                    self.reached(&scope, write.condition.as_ref(), &[write.select.filter(), write.delete.filter()])?,
                    self.returning(ROW, None, false)?,
                );
                (Vec::new(), vec![Statement { sql, verb: "delete" }])
            }
            Action::Merge(whens) => {
                let Some(given) = &given else {
                    return Err(DataFusionError::Plan("a MERGE has no source".to_owned()));
                };
                let scope = self.scope(ROW, Some(given))?;
                self.merge_sql(&scope, &given.sql, whens)?
            }
        };
        if statements.is_empty() {
            return Ok(if write.returning { self.rows(Vec::new()) } else { Output::Count(0) });
        }
        let width = if write.returning { self.columns.len() } else { 0 };
        let is_merge = matches!(write.action, Action::Merge(_));
        let rows = given.and_then(|g| g.rows);
        let answered = transaction
            .run(move |connection| {
                let done = write_all(connection, rows, &prepare, &statements, is_merge);
                let _ = connection.execute_batch(&format!(
                    "DROP TABLE IF EXISTS temp.{GIVEN}; DROP TABLE IF EXISTS temp.n6k_pair; \
                     DROP TABLE IF EXISTS temp.n6k_source"
                ));
                done
            })
            .await?;
        let twice = || refused("MERGE would change a row twice: several rows of its source meet it".to_owned());
        let broken = |verb: &str| ProviderError::broken_policy(verb, &write.schema, &write.table);
        let hidden = || ProviderError::hidden_returned(&write.schema, &write.table);
        let answered = match answered {
            Answered::Twice => return Err(twice()),
            Answered::Rows(answered) => answered,
        };
        let mut count = 0;
        let mut kept = Vec::new();
        for (verb, batch) in &answered {
            count += batch.num_rows();
            let flag = |i: usize| -> Result<BooleanArray> {
                let field = batch.schema_ref().field(width + i).clone();
                let of = Type::try_from(&field)?;
                let held = of.fit_of(&field, batch.column(width + i)).map_err(|e| refused(e.to_string()))?;
                Ok(held.as_boolean().clone())
            };
            let (keeps, shown) = (flag(0)?, flag(1)?);
            if keeps.iter().any(|k| k != Some(true)) {
                return Err(broken(verb));
            }
            if write.returning && shown.iter().any(|s| s != Some(true)) {
                return Err(hidden());
            }
            if write.returning {
                kept.push((*verb, batch.project(&(0..width).collect::<Vec<_>>())?));
            }
        }
        if !write.returning {
            return Ok(Output::Count(count));
        }
        let answer = self.returning_schema();
        let as_served = Columns::of_table(&Schema::new(answer.fields()[..width].to_vec()));
        let mut batches = Vec::new();
        for (verb, batch) in kept {
            let mut columns = as_served.fit(&batch).map_err(|e| refused(e.to_string()))?.columns().to_vec();
            if is_merge {
                let action = datafusion::arrow::array::StringArray::from(vec![verb.to_uppercase(); batch.num_rows()]);
                columns.push(Arc::new(action));
            }
            let batch = RecordBatch::try_new(Arc::clone(&answer), columns)?;
            let mut counted = RowReservation::default();
            counted.add(&batch)?;
            batches.push((batch, counted));
        }
        Ok(self.rows(batches))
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

    /// Which clause takes each pair, kept in `n6k_pair` by the row's id, then a statement for each clause: none sees
    /// a row another clause took, since each takes only its own.
    fn merge_sql(&self, scope: &Scope<'_>, source: &str, whens: &[When]) -> Result<(Vec<String>, Vec<Statement>)> {
        let (target, write) = (self.target(), self.write);
        let visible = write.select.filter();
        let on = self.reached(scope, write.condition.as_ref(), &[visible])?;
        let seen = self.granted(visible, ROW)?.unwrap_or_else(|| "TRUE".to_owned());
        // Of the clauses for `matched`, the one that takes a row; null where it may not reach it, or does nothing.
        let taken = |matched: Matched| -> Result<Option<String>> {
            let mut cases = String::new();
            for (i, when) in whens.iter().enumerate().filter(|(_, w)| w.matched == matched) {
                let condition = match &when.condition {
                    Some(condition) => scope.expr(condition)?,
                    None => "TRUE".to_owned(),
                };
                let reach = match when.then {
                    Then::Update(_) => self.granted(write.update.filter(), ROW)?,
                    Then::Delete => self.granted(write.delete.filter(), ROW)?,
                    Then::Insert(_) | Then::Nothing => None,
                };
                let then = match (&when.then, reach) {
                    (Then::Nothing, _) => "NULL".to_owned(),
                    (_, Some(reach)) => format!("CASE WHEN {reach} THEN {i} END"),
                    (_, None) => i.to_string(),
                };
                cases += &format!(" WHEN {condition} THEN {then}");
            }
            Ok((!cases.is_empty()).then(|| format!("CAST((CASE{cases} END) AS INTEGER)")))
        };
        let mut pairs = Vec::new();
        if let Some(taken) = taken(Matched::Both)? {
            pairs.push(format!(
                "SELECT {ROW}.rowid AS c, {FROM}.n AS n, {taken} AS taken \
                 FROM {target} AS {ROW} JOIN n6k_source AS {FROM} ON {on}"
            ));
        }
        if let Some(taken) = taken(Matched::SourceOnly)? {
            pairs.push(format!(
                "SELECT CAST(NULL AS BIGINT) AS c, {FROM}.n AS n, {taken} AS taken FROM n6k_source AS {FROM} \
                 WHERE NOT EXISTS (SELECT 1 FROM {target} AS {ROW} WHERE {on})"
            ));
        }
        if let Some(taken) = taken(Matched::TargetOnly)? {
            pairs.push(format!(
                "SELECT {ROW}.rowid AS c, CAST(NULL AS BIGINT) AS n, {taken} AS taken FROM {target} AS {ROW} \
                 WHERE {seen} AND NOT EXISTS (SELECT 1 FROM n6k_source AS {FROM} WHERE {on})"
            ));
        }
        let mut statements = Vec::new();
        for (i, when) in whens.iter().enumerate() {
            let with_source = format!("n6k_pair LEFT JOIN n6k_source AS {FROM} ON {FROM}.n = n6k_pair.n");
            let met = format!("n6k_pair.taken = {i}");
            let this = format!("{met} AND {ROW}.rowid = n6k_pair.c");
            let statement = match &when.then {
                Then::Nothing => continue,
                Then::Insert(set) => {
                    let set = self.assignments(scope, set)?;
                    let (names, values): (Vec<_>, Vec<_>) = set.into_iter().unzip();
                    if names.is_empty() {
                        return Err(DataFusionError::NotImplemented("a MERGE that inserts only defaults".to_owned()));
                    }
                    let returning = self.returning(self.inserted(), write.insert_check.filter(), true)?;
                    let into = format!("({}) SELECT {}", names.join(", "), values.join(", "));
                    Statement {
                        sql: format!(
                            "INSERT INTO {target} {into} FROM {with_source} WHERE {met} RETURNING {returning}"
                        ),
                        verb: "insert",
                    }
                }
                Then::Update(set) => {
                    let set = self.assignments(scope, set)?;
                    let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                    let returning = self.returning(ROW, write.update_check.filter(), true)?;
                    let set = set.join(", ");
                    Statement {
                        sql: format!(
                            "UPDATE {target} AS {ROW} SET {set} FROM {with_source} WHERE {this} RETURNING {returning}"
                        ),
                        verb: "update",
                    }
                }
                Then::Delete => {
                    let returning = self.returning(ROW, None, false)?;
                    Statement {
                        sql: format!(
                            "DELETE FROM {target} AS {ROW} USING {with_source} WHERE {this} RETURNING {returning}"
                        ),
                        verb: "delete",
                    }
                }
            };
            statements.push(statement);
        }
        if statements.is_empty() || pairs.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let prepare = vec![
            format!("CREATE TEMP TABLE n6k_source AS SELECT row_number() OVER () AS n, q.* FROM ({source}) AS q"),
            format!("CREATE TEMP TABLE n6k_pair AS {}", pairs.join(" UNION ALL ")),
        ];
        Ok((prepare, statements))
    }
}

enum Answered {
    Twice,
    Rows(Vec<(&'static str, RecordBatch)>),
}

/// Puts `rows` in `GIVEN`, runs `prepare`, then each statement; a MERGE first looks for a row met twice.
fn write_all(
    connection: &Connection,
    rows: Option<(RecordBatch, Vec<String>)>,
    prepare: &[String],
    statements: &[Statement],
    is_merge: bool,
) -> Result<Answered> {
    if let Some((rows, types)) = rows {
        let columns: Vec<String> = types.iter().enumerate().map(|(i, of)| format!("c{i} {of}")).collect();
        let create = format!("CREATE OR REPLACE TEMP TABLE {GIVEN} ({})", columns.join(", "));
        connection.execute_batch(&create).map_err(duck_error)?;
        if rows.num_rows() > 0 {
            let mut appender = connection.appender(GIVEN).map_err(duck_error)?;
            appender.append_record_batch(rows).map_err(duck_error)?;
            appender.flush().map_err(duck_error)?;
        }
    }
    for sql in prepare {
        connection.execute_batch(sql).map_err(duck_error)?;
    }
    if is_merge {
        let twice = "SELECT EXISTS (SELECT 1 FROM n6k_pair WHERE c IS NOT NULL AND taken IS NOT NULL \
                     GROUP BY c HAVING count(*) > 1)";
        if connection.query_row(twice, [], |row| row.get::<_, bool>(0)).map_err(duck_error)? {
            return Ok(Answered::Twice);
        }
    }
    let mut answered = Vec::new();
    for Statement { sql, verb } in statements {
        let mut statement = connection.prepare(sql).map_err(duck_error)?;
        for batch in statement.query_arrow([]).map_err(duck_error)? {
            answered.push((*verb, batch));
        }
    }
    Ok(Answered::Rows(answered))
}

fn numbered(fields: impl Iterator<Item = Field>) -> SchemaRef {
    let fields = fields.enumerate().map(|(i, field)| field.with_name(format!("c{i}")).with_nullable(true));
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}
