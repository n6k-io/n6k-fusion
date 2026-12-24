//! Writes to DuckDB tables, each as statements in the client's transaction.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use duckdb::Connection;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_common::types::{Column, Columns, Type};
use n6k_fusion_protocol::extension::Verb;
use n6k_fusion_protocol::provider::{Change, Context, Error, ErrorKind, Rows, Source, Written};
use n6k_fusion_sql::write::{Action, FROM, Matched, Then, When, Writer, source_column};
use n6k_fusion_sql::{Dialect, Granting, ROW, quoted};

use crate::catalog::values;
use crate::sql::{Duck, Params};
use crate::transaction::{Transaction, duck_error};

type Result<T> = std::result::Result<T, Error>;

/// Where given rows are put for a statement to read.
const GIVEN: &str = "n6k_given";

fn refused(why: String) -> Error {
    Error::new(ErrorKind::Other, why)
}

fn internal(error: arrow::error::ArrowError) -> Error {
    Error::new(ErrorKind::Internal, error.to_string())
}

/// The rows a write is given: a `SELECT` of them, what they are, and those to put in `GIVEN` first, with the DuckDB
/// type of each column.
struct Given {
    sql: String,
    types: Vec<Type>,
    params: Params,
    rows: Option<(RecordBatch, Vec<String>)>,
}

/// One statement, its values, and what each row it answers is: a write's own `RETURNING`, or that of a MERGE's clause.
struct Statement {
    sql: String,
    params: Params,
    verb: &'static str,
}

/// `source` as what follows `FROM`, its columns called as a write's are.
fn from(source: &Given) -> String {
    let names: Vec<String> = (0..source.types.len()).map(source_column).collect();
    let names = if names.is_empty() { String::new() } else { format!("({})", names.join(", ")) };
    format!("({}) AS {FROM}{names}", source.sql)
}

/// Each of `rows`, counted, made what DuckDB's appender takes.
async fn given(mut rows: Rows, into: Option<Vec<&crate::types::Column>>) -> Result<Given> {
    let (mut batches, mut kept) = (Vec::new(), RowReservation::default());
    while let Some(batch) = rows.batches.try_next().await? {
        kept.add(&batch)?;
        batches.push(batch);
    }
    let schema = batches.first().map_or(rows.schema, RecordBatch::schema);
    let batch = concat_batches(&schema, &batches).map_err(internal)?;
    let (mut columns, mut fields, mut names, mut items, mut types) = (vec![], vec![], vec![], vec![], vec![]);
    for (i, given) in schema.fields().iter().enumerate() {
        let (name, duck_type, to) = match &into {
            Some(columns) => (columns[i].name.clone(), columns[i].duck_type.clone(), columns[i].data_type.clone()),
            None => {
                let of = Type::try_from(given.as_ref())?;
                (format!("c{i}"), of.to_string(), of)
            }
        };
        let values = to.fit_of(given, batch.column(i)).map_err(|e| refused(format!("column {name:?}: {e}")))?;
        types.push(to.clone());
        if to.has_duckdb_layout() {
            // Appended, DuckDB's own layouts are misread: these go as text, cast there.
            let texts = (0..values.len()).map(|at| match values.is_null(at) {
                true => Ok(None),
                false => to
                    .write_constant(&values.slice(at, 1))
                    .map(Some)
                    .ok_or_else(|| refused(format!("column {name:?}: a value of {to} cannot be sent to duckdb"))),
            });
            let texts: StringArray = texts.collect::<Result<_>>()?;
            fields.push(Field::new(format!("c{i}"), DataType::Utf8, true));
            columns.push(Arc::new(texts) as ArrayRef);
            items.push(format!("CAST(c{i} AS {duck_type})"));
            names.push("VARCHAR".to_owned());
            continue;
        }
        let values = to.to_duckdb(&values).map_err(|e| refused(format!("column {name:?}: {e}")))?;
        fields.push(to.duckdb_field(&format!("c{i}"), true));
        columns.push(values);
        items.push(format!("c{i}"));
        names.push(duck_type);
    }
    let held = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(internal)?;
    let items = if items.is_empty() { "NULL".to_owned() } else { items.join(", ") };
    let sql = format!("SELECT {items} FROM {GIVEN} ORDER BY rowid");
    Ok(Given { sql, types, params: Params::default(), rows: Some((held, names)) })
}

pub async fn write(
    granting: &Granting<'_, Duck>,
    change: Change,
    transaction: &Transaction,
    context: &Context,
) -> Result<Written> {
    let Change { write, declared, source, .. } = change;
    // Before the rows of a source are waited for.
    granting.grants.check(&write)?;
    let given = match source {
        None => None,
        Some(Source::Plan(relation)) => {
            let query = granting.relation(&relation, &declared, Params::default())?;
            let types = query.columns.into_iter().map(|column| column.of).collect();
            Some(Given { sql: query.sql, types, params: query.params, rows: None })
        }
        Some(Source::Rows(rows)) => {
            let into = match write.merge || write.verb != Verb::Insert {
                true => None,
                false => {
                    let table = granting.tables.get(&(write.schema.clone(), write.table.clone()));
                    let table = table
                        .ok_or_else(|| Error::refused(format!("the table {:?}", [&write.schema, &write.table])))?;
                    let column = |name: &String| table.columns.iter().find(|column| column.name == *name);
                    let columns = write.set_columns.iter().map(column).collect::<Option<Vec<_>>>();
                    Some(columns.ok_or_else(|| Error::invalid("an INSERT sets a column that is not there"))?)
                }
            };
            Some(given(rows, into).await?)
        }
    };
    let types = given.as_ref().map(|given| &given.types[..]);
    let writer = Writer::new(granting, &write, &declared, types)?;
    if let (Some(Given { rows: Some((rows, _)), types, .. }), Action::Insert(columns)) = (&given, &writer.action) {
        for (i, name) in columns.iter().enumerate() {
            if rows.column(i).logical_null_count() < rows.num_rows() {
                writer.writable(name, &types[i])?;
            }
        }
    }
    let (prepare, statements) = statements(&writer, given.as_ref())?;
    if statements.is_empty() {
        return Ok(match write.returning() {
            true => answer(writer.returning_schema(), Vec::new()),
            false => Written::Count(0),
        });
    }
    let bound = |of: Vec<Statement>| -> Result<Vec<(String, Vec<duckdb::types::Value>, &'static str)>> {
        of.into_iter().map(|Statement { sql, params, verb }| Ok((sql, values(params, context)?, verb))).collect()
    };
    let (prepare, statements) = (bound(prepare)?, bound(statements)?);
    let rows = given.and_then(|given| given.rows);
    let width = if write.returning() { writer.table.columns.len() } else { 0 };
    let answered = transaction
        .run(move |connection| {
            let done = write_all(connection, rows, &prepare, &statements, write_merges(&prepare));
            let _ = connection.execute_batch(&format!(
                "DROP TABLE IF EXISTS temp.{GIVEN}; DROP TABLE IF EXISTS temp.n6k_pair; \
                 DROP TABLE IF EXISTS temp.n6k_source"
            ));
            done
        })
        .await?;
    let Some(answered) = answered else {
        return Err(refused("MERGE would change a row twice: several rows of its source meet it".to_owned()));
    };
    let mut count = 0;
    let mut kept = Vec::new();
    for (verb, batch) in &answered {
        count += batch.num_rows() as u64;
        let flag = |i: usize| -> Result<arrow::array::BooleanArray> {
            let field = batch.schema_ref().field(width + i).clone();
            let held = Type::Boolean.fit_of(&field, batch.column(width + i))?;
            Ok(held.as_boolean().clone())
        };
        let (keeps, shown) = (flag(0)?, flag(1)?);
        if keeps.iter().any(|keeps| keeps != Some(true)) {
            return Err(writer.broken_policy(verb));
        }
        if write.returning() && shown.iter().any(|shown| shown != Some(true)) {
            return Err(writer.hidden_returned());
        }
        if write.returning() {
            kept.push((*verb, batch.project(&(0..width).collect::<Vec<_>>()).map_err(internal)?));
        }
    }
    if !write.returning() {
        return Ok(Written::Count(count));
    }
    let schema = writer.returning_schema();
    let as_served = Columns::new(
        schema.fields()[..width]
            .iter()
            .map(|field| {
                let column = Column::new(field.name(), Type::try_from(field.as_ref()).unwrap_or(Type::Text), true);
                Column {
                    unsupported: n6k_fusion_common::types::unsupported::reason(field).map(|of| of.error),
                    ..column
                }
            })
            .collect(),
    );
    let mut batches = Vec::new();
    for (verb, batch) in kept {
        let mut columns = as_served.fit(&batch)?.columns().to_vec();
        if write.merge {
            columns.push(Arc::new(StringArray::from(vec![verb.to_uppercase(); batch.num_rows()])));
        }
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).map_err(internal)?;
        let mut counted = RowReservation::default();
        counted.add(&batch)?;
        batches.push((batch, counted));
    }
    Ok(answer(schema, batches))
}

fn write_merges(prepare: &[(String, Vec<duckdb::types::Value>, &'static str)]) -> bool {
    !prepare.is_empty()
}

fn answer(schema: SchemaRef, rows: Vec<(RecordBatch, RowReservation)>) -> Written {
    let batches = futures::stream::iter(rows.into_iter().map(|(batch, kept)| {
        drop(kept);
        Ok(batch)
    }));
    Written::Rows(Rows { schema, batches: batches.boxed() })
}

/// Those that make what the others read, then those that write.
fn statements(of: &Writer<'_, Duck>, given: Option<&Given>) -> Result<(Vec<Statement>, Vec<Statement>)> {
    let target = of.name();
    let select = of.granted("select").filter;
    let mut params = given.map_or_else(Params::default, |given| given.params.clone_named());
    let source = given.map(from);
    let (verb, sql) = match &of.action {
        Action::Insert(columns) => {
            // DuckDB takes no name for the row an INSERT writes.
            let row = quoted(&of.write.table);
            let returning = of.returning_of(&row, &of.granted("insert").check, true, &mut params);
            let sql = match &source {
                None => format!("INSERT INTO {target} DEFAULT VALUES RETURNING {returning}"),
                Some(source) => {
                    let item = |(i, name): (usize, &String)| {
                        Ok(Duck::assigned(&format!("{FROM}.{}", source_column(i)), of.column(name)?))
                    };
                    let items = columns.iter().enumerate().map(item).collect::<Result<Vec<_>>>()?.join(", ");
                    let names = columns.iter().map(|c| quoted(c)).collect::<Vec<_>>().join(", ");
                    format!("INSERT INTO {target} ({names}) SELECT {items} FROM {source} RETURNING {returning}")
                }
            };
            ("insert", sql)
        }
        Action::Update(set) => {
            let grant = of.granted("update");
            let set = of.assignments(set, &mut params)?;
            let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
            let sql = format!(
                "UPDATE {target} AS {ROW} SET {}{} WHERE {} RETURNING {}",
                set.join(", "),
                source.map(|source| format!(" FROM {source}")).unwrap_or_default(),
                of.reached(&[&select, &grant.filter], &mut params)?,
                of.returning(&grant.check, true, &mut params),
            );
            ("update", sql)
        }
        Action::Delete => {
            let sql = format!(
                "DELETE FROM {target} AS {ROW}{} WHERE {} RETURNING {}",
                source.map(|source| format!(" USING {source}")).unwrap_or_default(),
                of.reached(&[&select, &of.granted("delete").filter], &mut params)?,
                of.returning(&None, false, &mut params),
            );
            ("delete", sql)
        }
        Action::Merge(whens) => {
            let given = given.ok_or_else(|| Error::invalid("a MERGE has no source"))?;
            return merge(of, given, whens);
        }
    };
    Ok((Vec::new(), vec![Statement { sql, params, verb }]))
}

/// Which clause takes each pair, kept in `n6k_pair` by the row's id, then a statement for each clause: none sees a row
/// another clause took, since each takes only its own.
fn merge(of: &Writer<'_, Duck>, given: &Given, whens: &[When]) -> Result<(Vec<Statement>, Vec<Statement>)> {
    let target = of.name();
    let visible = of.granted("select").filter;
    let (update, delete) = (of.granted("update"), of.granted("delete"));
    let taken = |matched: Matched, params: &mut Params| -> Result<Option<String>> {
        let mut cases = String::new();
        for (i, when) in whens.iter().enumerate().filter(|(_, when)| when.matched == matched) {
            let condition = match &when.condition {
                Some(condition) => of.expr(condition, params)?,
                None => "TRUE".to_owned(),
            };
            let reach = match when.then {
                Then::Update(_) => update.filter.as_ref(),
                Then::Delete => delete.filter.as_ref(),
                Then::Insert(_) | Then::Nothing => None,
            };
            let then = match (&when.then, reach) {
                (Then::Nothing, _) => "NULL".to_owned(),
                (_, Some(reach)) => {
                    format!("CASE WHEN {} THEN {i} END", reach.write::<Duck, std::convert::Infallible>(params))
                }
                (_, None) => i.to_string(),
            };
            cases += &format!(" WHEN {condition} THEN {then}");
        }
        Ok((!cases.is_empty()).then(|| format!("CAST((CASE{cases} END) AS INTEGER)")))
    };
    let source = format!("n6k_source AS {FROM}");
    let mut params = Params::default();
    let mut pairs = Vec::new();
    if let Some(taken) = taken(Matched::Both, &mut params)? {
        let on = of.reached(&[&visible], &mut params)?;
        pairs.push(format!(
            "SELECT {ROW}.rowid AS n6k_t, {FROM}.n6k_n AS n6k_n, {taken} AS n6k_taken \
             FROM {target} AS {ROW} JOIN {source} ON {on}"
        ));
    }
    if let Some(taken) = taken(Matched::SourceOnly, &mut params)? {
        let on = of.reached(&[&visible], &mut params)?;
        pairs.push(format!(
            "SELECT CAST(NULL AS BIGINT) AS n6k_t, {FROM}.n6k_n AS n6k_n, {taken} AS n6k_taken FROM {source} \
             WHERE NOT EXISTS (SELECT 1 FROM {target} AS {ROW} WHERE {on})"
        ));
    }
    if let Some(taken) = taken(Matched::TargetOnly, &mut params)? {
        let seen = visible.as_ref().map(|visible| visible.write::<Duck, std::convert::Infallible>(&mut params));
        let seen = seen.unwrap_or_else(|| "TRUE".to_owned());
        let on = of.reached(&[&visible], &mut params)?;
        pairs.push(format!(
            "SELECT {ROW}.rowid AS n6k_t, CAST(NULL AS BIGINT) AS n6k_n, {taken} AS n6k_taken FROM {target} AS {ROW} \
             WHERE {seen} AND NOT EXISTS (SELECT 1 FROM {source} WHERE {on})"
        ));
    }
    let mut statements = Vec::new();
    for (i, when) in whens.iter().enumerate() {
        let mut params = Params::default();
        let with_source = format!("n6k_pair LEFT JOIN {source} ON {FROM}.n6k_n = n6k_pair.n6k_n");
        let met = format!("n6k_pair.n6k_taken = {i}");
        let this = format!("{met} AND {ROW}.rowid = n6k_pair.n6k_t");
        let (sql, verb) = match &when.then {
            Then::Nothing => continue,
            Then::Insert(set) => {
                let set = of.assignments(set, &mut params)?;
                let (names, values): (Vec<_>, Vec<_>) = set.into_iter().unzip();
                if names.is_empty() {
                    return Err(Error::not_implemented("a MERGE that inserts only defaults"));
                }
                let row = quoted(&of.write.table);
                let returning = of.returning_of(&row, &of.granted("insert").check, true, &mut params);
                let into = format!("({}) SELECT {}", names.join(", "), values.join(", "));
                (format!("INSERT INTO {target} {into} FROM {with_source} WHERE {met} RETURNING {returning}"), "insert")
            }
            Then::Update(set) => {
                let set = of.assignments(set, &mut params)?;
                let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                let returning = of.returning(&update.check, true, &mut params);
                let set = set.join(", ");
                let sql =
                    format!("UPDATE {target} AS {ROW} SET {set} FROM {with_source} WHERE {this} RETURNING {returning}");
                (sql, "update")
            }
            Then::Delete => {
                let returning = of.returning(&None, false, &mut params);
                let sql =
                    format!("DELETE FROM {target} AS {ROW} USING {with_source} WHERE {this} RETURNING {returning}");
                (sql, "delete")
            }
        };
        statements.push(Statement { sql, params, verb });
    }
    if statements.is_empty() || pairs.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let names: String = (0..given.types.len()).map(|i| format!(", {}", source_column(i))).collect();
    let source = Statement {
        sql: format!(
            "CREATE TEMP TABLE n6k_source AS SELECT row_number() OVER () AS n6k_n{names} FROM {}",
            from(given)
        ),
        params: given.params.clone_named(),
        verb: "merge",
    };
    let pairs = Statement {
        sql: format!("CREATE TEMP TABLE n6k_pair AS {}", pairs.join(" UNION ALL ")),
        params,
        verb: "merge",
    };
    Ok((vec![source, pairs], statements))
}

type Bound = (String, Vec<duckdb::types::Value>, &'static str);

/// Puts `rows` in `GIVEN`, runs `prepare`, then each statement; `None` where a MERGE meets a row twice.
fn write_all(
    connection: &Connection,
    rows: Option<(RecordBatch, Vec<String>)>,
    prepare: &[Bound],
    statements: &[Bound],
    is_merge: bool,
) -> Result<Option<Vec<(&'static str, RecordBatch)>>> {
    if let Some((rows, types)) = rows {
        let columns: Vec<String> = types.iter().enumerate().map(|(i, of)| format!("c{i} {of}")).collect();
        let columns = if columns.is_empty() { "n6k_none INTEGER".to_owned() } else { columns.join(", ") };
        let create = format!("CREATE OR REPLACE TEMP TABLE {GIVEN} ({columns})");
        connection.execute_batch(&create).map_err(duck_error)?;
        if rows.num_rows() > 0 && rows.num_columns() > 0 {
            let mut appender = connection.appender(GIVEN).map_err(duck_error)?;
            appender.append_record_batch(rows).map_err(duck_error)?;
            appender.flush().map_err(duck_error)?;
        }
    }
    for (sql, values, _) in prepare {
        crate::sql::set(connection, values).map_err(duck_error)?;
        connection.execute(sql, []).map_err(duck_error)?;
    }
    if is_merge {
        let twice = "SELECT EXISTS (SELECT 1 FROM n6k_pair WHERE n6k_t IS NOT NULL AND n6k_taken IS NOT NULL \
                     GROUP BY n6k_t HAVING count(*) > 1)";
        if connection.query_row(twice, [], |row| row.get::<_, bool>(0)).map_err(duck_error)? {
            return Ok(None);
        }
    }
    let mut answered = Vec::new();
    for (sql, values, verb) in statements {
        crate::sql::set(connection, values).map_err(duck_error)?;
        let mut statement = connection.prepare(sql).map_err(duck_error)?;
        for batch in statement.query_arrow([]).map_err(duck_error)? {
            answered.push((*verb, batch));
        }
    }
    Ok(Some(answered))
}
