//! Writes to Postgres tables, each as one statement in the client's transaction.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int32Array, new_empty_array};
use arrow::compute::concat;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::memory::{self, Reservation, RowReservation};
use n6k_fusion_common::types::{self, ColumnError};
use n6k_fusion_protocol::provider::{Change, Context, Error, ErrorKind, Rows, Source, Written};
use n6k_fusion_sql::write::{Action, FROM, Matched, Then, When, Writer, source_column};
use n6k_fusion_sql::{Dialect, Granting, Param, ROW, quoted};

use crate::sql::{Params, Postgres};
use crate::transaction::{Sql, Transaction, collected};
use crate::types::{Encoded, decode_rows, encode, encode_plain, sendable, sent_as};

type Result<T, E = Error> = std::result::Result<T, E>;

fn refused(why: String) -> Error {
    Error::new(ErrorKind::Other, why)
}

/// A source's rows that are here, counted.
struct Held {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    _kept: RowReservation,
}

impl Held {
    async fn of(mut rows: Rows) -> Result<Self> {
        let (mut batches, mut kept) = (Vec::new(), RowReservation::default());
        while let Some(batch) = rows.batches.try_next().await? {
            kept.add(&batch)?;
            batches.push(batch);
        }
        let schema = batches.first().map_or(rows.schema, RecordBatch::schema);
        Ok(Self { schema, batches, _kept: kept })
    }
}

/// The rows a write is given: a `SELECT` of `c0, c1, …`, and what they are.
struct Given {
    sql: String,
    types: Vec<types::Type>,
}

/// `held` is to count what will be sent, twice: it is copied to be. `into` is the columns an INSERT sets.
fn sent(
    rows: Held,
    into: Option<Vec<&crate::types::Column>>,
    params: &mut Params,
    held: &Reservation,
) -> Result<Given> {
    let count = rows.batches.iter().map(RecordBatch::num_rows).sum();
    let mut arrays = Arrays::new(count, held, params)?;
    let mut types = Vec::new();
    for (i, field) in rows.schema.fields().iter().enumerate() {
        let mut whole = memory::reservation();
        let parts: Vec<&dyn Array> = rows.batches.iter().map(|b| b.column(i).as_ref()).collect();
        let values = match parts[..] {
            [] => new_empty_array(field.data_type()),
            [_] => Arc::clone(rows.batches[0].column(i)),
            _ => {
                let sizes = parts.iter().map(|p| p.to_data().get_slice_memory_size());
                whole.try_resize(sizes.sum::<Result<usize, _>>().map_err(internal)?)?;
                concat(&parts).map_err(internal)?
            }
        };
        let (name, pg_type, to) = match &into {
            Some(columns) => {
                let column = columns[i];
                (column.name.clone(), column.assigned_as(), column.data_type.clone())
            }
            None => {
                let of = types::Type::try_from(field.as_ref())?;
                let to = sendable(&of).ok_or_else(|| Error::not_implemented(format!("postgres has no {of}")))?;
                (format!("c{i}"), sent_as(&to).map_err(refused)?, to)
            }
        };
        let values = to.fit_of(field, &values).map_err(|error| ColumnError { column: name.clone(), error })?;
        arrays.push_column(&pg_type, &values, &to).map_err(|e| e.of_column(&name))?;
        types.push(to);
    }
    Ok(Given { sql: arrays.select(), types })
}

fn internal(error: arrow::error::ArrowError) -> Error {
    Error::new(ErrorKind::Internal, error.to_string())
}

/// `source` as what follows `FROM`, its columns called as a write's are.
fn from(source: &Given) -> String {
    let names: Vec<String> = (0..source.types.len()).map(source_column).collect();
    let names = if names.is_empty() { String::new() } else { format!("({})", names.join(", ")) };
    format!("({}) AS {FROM}{names}", source.sql)
}

pub async fn write(
    granting: &Granting<'_, Postgres>,
    change: Change,
    transaction: &Transaction,
    context: &Context,
) -> Result<Written> {
    let Change { write, declared, source, .. } = change;
    // Before the rows of a source are waited for.
    granting.grants.check(&write)?;
    let (held, answered) = (memory::reservation(), memory::reservation());
    let mut params = Params::default();
    let given = match source {
        None => None,
        Some(Source::Plan(relation)) => {
            let query = granting.relation(&relation, &declared, params)?;
            params = query.params;
            let types = query.columns.into_iter().map(|column| column.of).collect();
            Some(Given { sql: query.sql, types })
        }
        Some(Source::Rows(rows)) => {
            let rows = Held::of(rows).await?;
            let into = match write.merge || write.verb != n6k_fusion_protocol::extension::Verb::Insert {
                true => None,
                false => {
                    let types = rows.schema.fields().iter().map(|field| types::Type::try_from(field.as_ref()));
                    let types = types.collect::<Result<Vec<_>, _>>()?;
                    let writer = Writer::new(granting, &write, &declared, Some(&types))?;
                    let columns = write.set_columns.iter().enumerate().map(|(i, name)| {
                        let nulls = rows.batches.iter().all(|b| b.column(i).logical_null_count() == b.num_rows());
                        if !nulls {
                            writer.writable(name, &types[i])?;
                        }
                        writer.column(name)
                    });
                    Some(columns.collect::<Result<Vec<_>>>()?)
                }
            };
            Some(sent(rows, into, &mut params, &held)?)
        }
    };
    let types = given.as_ref().map(|given| &given.types[..]);
    let writer = Writer::new(granting, &write, &declared, types)?;
    let Some(Statement { verb, sql }) = statement(&writer, given.as_ref(), &mut params)? else {
        return Ok(match write.returning() {
            true => answer(writer.returning_schema(), None),
            false => Written::Count(0),
        });
    };
    let sql = Sql::new(sql, params, context)?;
    let rows = transaction.run(async |client| collected(sql.query(client).await?, &answered).await).await?;
    drop((sql, held));
    let twice = || refused("MERGE would change a row twice: several rows of its source meet it".to_owned());
    if !write.returning() {
        let row = rows.first().ok_or_else(|| Error::new(ErrorKind::Internal, "a tally without a row"))?;
        if row.get("twice") {
            return Err(twice());
        }
        if let Some(verb) = row.get::<_, Option<&str>>("broken") {
            return Err(writer.broken_policy(verb));
        }
        return Ok(Written::Count(row.get::<_, i64>("written").unsigned_abs()));
    }
    let schema = writer.returning_schema();
    let width = schema.fields().len();
    // After them, for a MERGE: what was done, and whether any row was met twice.
    let holds = |row: &tokio_postgres::Row, i: usize| row.get::<_, bool>(width + i);
    for row in &rows {
        let verb = if verb == "merge" { row.get::<_, &str>(width + 2) } else { verb };
        if verb == "twice" {
            return Err(twice());
        }
        if !holds(row, 0) {
            return Err(writer.broken_policy(verb));
        }
        if !holds(row, 1) {
            return Err(writer.hidden_returned());
        }
    }
    let batch = decode_rows(&rows, &schema, granting.tables)?;
    drop((rows, answered));
    let mut kept = RowReservation::default();
    kept.add(&batch)?;
    Ok(answer(schema, Some((batch, kept))))
}

fn answer(schema: SchemaRef, rows: Option<(RecordBatch, RowReservation)>) -> Written {
    let batches = futures::stream::iter(rows.map(|(batch, _)| Ok(batch))).boxed();
    Written::Rows(Rows { schema, batches })
}

struct Statement {
    verb: &'static str,
    sql: String,
}

/// `None` for a write that does nothing.
fn statement(of: &Writer<'_, Postgres>, given: Option<&Given>, params: &mut Params) -> Result<Option<Statement>> {
    let target = of.name();
    let select = of.granted("select").filter;
    let source = given.map(from);
    let (verb, sql) = match &of.action {
        Action::Insert(columns) => {
            let returning = of.returning(&of.granted("insert").check, true, params);
            let sql = match &source {
                None => format!("INSERT INTO {target} AS {ROW} DEFAULT VALUES RETURNING {returning}"),
                Some(source) => {
                    let item = |(i, name): (usize, &String)| {
                        Ok(Postgres::assigned(&format!("{FROM}.{}", source_column(i)), of.column(name)?))
                    };
                    let items = columns.iter().enumerate().map(item).collect::<Result<Vec<_>>>()?.join(", ");
                    let names = columns.iter().map(|c| quoted(c)).collect::<Vec<_>>().join(", ");
                    format!(
                        "INSERT INTO {target} AS {ROW} ({names}) SELECT {items} FROM {source} RETURNING {returning}"
                    )
                }
            };
            ("insert", sql)
        }
        Action::Update(set) => {
            let grant = of.granted("update");
            let set = of.assignments(set, params)?;
            let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
            let sql = format!(
                "UPDATE {target} AS {ROW} SET {}{} WHERE {} RETURNING {}",
                set.join(", "),
                source.map(|source| format!(" FROM {source}")).unwrap_or_default(),
                of.reached(&[&select, &grant.filter], params)?,
                of.returning(&grant.check, true, params),
            );
            ("update", sql)
        }
        Action::Delete => {
            let sql = format!(
                "DELETE FROM {target} AS {ROW}{} WHERE {} RETURNING {}",
                source.map(|source| format!(" USING {source}")).unwrap_or_default(),
                of.reached(&[&select, &of.granted("delete").filter], params)?,
                of.returning(&None, false, params),
            );
            ("delete", sql)
        }
        Action::Merge(whens) => {
            let given = given.ok_or_else(|| Error::invalid("a MERGE has no source"))?;
            let Some((with, sql)) = merge_sql(of, given, whens, params)? else { return Ok(None) };
            let sql = match of.write.returning() {
                true => format!("{with} {sql}"),
                false => format!("{with} {}", tallied(&format!("({sql})"))),
            };
            return Ok(Some(Statement { verb: "merge", sql }));
        }
    };
    let sql = match of.write.returning() {
        true => sql,
        false => format!("WITH n6k_0 AS ({sql}) {}", tallied(&format!("(SELECT *, '{verb}' FROM n6k_0)"))),
    };
    Ok(Some(Statement { verb, sql }))
}

/// Which clause takes each pair, then a statement for each clause: they see the table as it was, so none sees
/// what another did. Postgres's own MERGE needs version 15, and for its RETURNING 17. Its `WITH`, and what selects from
/// that; `None` if it does nothing. A grant's filter may name a column of the table's alone, so none of those here has a
/// name a table's could have.
fn merge_sql(
    of: &Writer<'_, Postgres>,
    given: &Given,
    whens: &[When],
    params: &mut Params,
) -> Result<Option<(String, String)>> {
    let (target, write) = (of.name(), of.write);
    let visible = of.granted("select").filter;
    let (update, delete) = (of.granted("update"), of.granted("delete"));
    // Of the clauses for `matched`, the one that takes a row; null where it may not reach it, or does nothing.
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
                    format!("CASE WHEN {} THEN {i} END", reach.write::<Postgres, Encoded>(params))
                }
                (_, None) => i.to_string(),
            };
            cases += &format!(" WHEN {condition} THEN {then}");
        }
        Ok((!cases.is_empty()).then(|| format!("(CASE{cases} END)::int")))
    };
    let row = format!("{ROW}.tableoid, {ROW}.ctid");
    let source = format!("n6k_source AS {FROM}");
    let mut pairs = Vec::new();
    if let Some(taken) = taken(Matched::Both, params)? {
        let on = of.reached(&[&visible], params)?;
        pairs.push(format!("SELECT {row}, {FROM}.n6k_n, {taken} FROM {target} AS {ROW} JOIN {source} ON {on}"));
    }
    if let Some(taken) = taken(Matched::SourceOnly, params)? {
        let on = of.reached(&[&visible], params)?;
        pairs.push(format!(
            "SELECT NULL::oid, NULL::tid, {FROM}.n6k_n, {taken} FROM {source} \
             WHERE NOT EXISTS (SELECT 1 FROM {target} AS {ROW} WHERE {on})"
        ));
    }
    if let Some(taken) = taken(Matched::TargetOnly, params)? {
        let seen = visible.as_ref().map(|visible| visible.write::<Postgres, Encoded>(params));
        let seen = seen.unwrap_or_else(|| "TRUE".to_owned());
        let on = of.reached(&[&visible], params)?;
        pairs.push(format!(
            "SELECT {row}, NULL::bigint, {taken} FROM {target} AS {ROW} \
             WHERE {seen} AND NOT EXISTS (SELECT 1 FROM {source} WHERE {on})"
        ));
    }
    let mut done = Vec::new();
    let mut answers = Vec::new();
    for (i, when) in whens.iter().enumerate() {
        let with_source = format!("n6k_pair LEFT JOIN {source} ON {FROM}.n6k_n = n6k_pair.n6k_n");
        let met = format!("n6k_pair.n6k_taken = {i}");
        let this = format!("{met} AND {ROW}.tableoid = n6k_pair.n6k_o AND {ROW}.ctid = n6k_pair.n6k_t");
        let (sql, verb) = match &when.then {
            Then::Nothing => continue,
            Then::Insert(set) => {
                let set = of.assignments(set, params)?;
                let (names, values): (Vec<_>, Vec<_>) = set.into_iter().unzip();
                if names.is_empty() {
                    return Err(Error::not_implemented("a MERGE that inserts only defaults"));
                }
                let into = format!("({}) SELECT {}", names.join(", "), values.join(", "));
                let returning = of.returning(&of.granted("insert").check, true, params);
                let sql = format!(
                    "INSERT INTO {target} AS {ROW} {into} FROM {with_source} WHERE {met} RETURNING {returning}"
                );
                (sql, "insert")
            }
            Then::Update(set) => {
                let set = of.assignments(set, params)?;
                let set: Vec<String> = set.into_iter().map(|(name, value)| format!("{name} = {value}")).collect();
                let set = set.join(", ");
                let returning = of.returning(&update.check, true, params);
                let sql =
                    format!("UPDATE {target} AS {ROW} SET {set} FROM {with_source} WHERE {this} RETURNING {returning}");
                (sql, "update")
            }
            Then::Delete => {
                let returning = of.returning(&None, false, params);
                let sql =
                    format!("DELETE FROM {target} AS {ROW} USING {with_source} WHERE {this} RETURNING {returning}");
                (sql, "delete")
            }
        };
        let width = if write.returning() { of.table.columns.len() } else { 0 };
        let names: String = (0..width).map(|i| format!("r{i}, ")).collect();
        let action = if write.returning() { format!("'{}'::text, ", verb.to_uppercase()) } else { String::new() };
        // Where a row is met twice, which of the two Postgres does is chance.
        let twice = "EXISTS (SELECT 1 FROM n6k_pair WHERE n6k_t IS NOT NULL AND n6k_taken IS NOT NULL \
                     GROUP BY n6k_o, n6k_t HAVING count(*) > 1)";
        answers.push(format!(
            "SELECT {names}{action}keeps, shown, CASE WHEN {twice} THEN 'twice' ELSE '{verb}' END FROM n6k_{i}"
        ));
        done.push(format!("n6k_{i}({names}keeps, shown) AS ({sql})"));
    }
    if answers.is_empty() {
        return Ok(None);
    }
    let names: String = (0..given.types.len()).map(|i| format!(", {}", source_column(i))).collect();
    let with = format!(
        "WITH n6k_source(n6k_n{names}) AS MATERIALIZED (SELECT row_number() OVER () AS n, q.* FROM ({}) AS q), \
         n6k_pair(n6k_o, n6k_t, n6k_n, n6k_taken) AS MATERIALIZED ({}), {}",
        given.sql,
        pairs.join(" UNION ALL "),
        done.join(", "),
    );
    Ok(Some((with, answers.join(" UNION ALL "))))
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
    Memory(Error),
}

impl From<String> for Unsent {
    fn from(said: String) -> Self {
        Self::Value(said)
    }
}

impl Unsent {
    fn of_column(self, name: &str) -> Error {
        match self {
            Self::Value(said) => refused(format!("column {name:?}: {said}")),
            Self::Memory(error) => error,
        }
    }
}

/// Rows as a `SELECT` of `c0, c1, …` over arrays, one a column: a statement's size does not grow with its rows, so
/// its constraints see them all at once.
struct Arrays<'a> {
    held: &'a Reservation,
    params: &'a mut Params,
    /// Columns of `v`, the rows: `r` numbers them.
    names: Vec<String>,
    arrays: Vec<String>,
    items: Vec<String>,
    joins: String,
}

impl<'a> Arrays<'a> {
    fn new(rows: usize, held: &'a Reservation, params: &'a mut Params) -> Result<Self> {
        let numbers = i32::try_from(rows).map_err(|_| refused("too many rows".to_owned()))?;
        let mut arrays = Self {
            held,
            params,
            names: vec!["r".to_owned()],
            arrays: Vec::new(),
            items: Vec::new(),
            joins: String::new(),
        };
        let numbers = Int32Array::from_iter_values(0..numbers);
        let numbers = arrays.push_plain(&numbers).map_err(|e| e.of_column("r"))?;
        arrays.arrays.push(numbers);
        Ok(arrays)
    }

    fn push_plain(&mut self, values: &dyn Array) -> Result<String, Unsent> {
        self.push_encoded(encode_plain(values)?)
    }

    fn push_param(&mut self, values: &dyn Array, of: &types::Type) -> Result<String, Unsent> {
        self.push_encoded(encode(values, of)?)
    }

    fn push_encoded(&mut self, encoded: Encoded) -> Result<String, Unsent> {
        self.held.try_grow(2 * encoded.size()).map_err(|e| Unsent::Memory(e.into()))?;
        Ok(self.params.push::<Postgres>(Param::Given(encoded)))
    }

    fn push_column(&mut self, pg_type: &str, values: &ArrayRef, of: &types::Type) -> Result<(), Unsent> {
        let n = self.names.len();
        self.names.push(format!("c{n}"));
        let types::Type::List(item) = of else {
            let array = self.push_param(values.as_ref(), of)?;
            self.arrays.push(array);
            self.items.push(format!("v.c{n}::{pg_type}"));
            return Ok(());
        };
        // `unnest` flattens arrays of arrays, so lists go as their elements and the rows those are from.
        let lists = values.as_list::<i32>();
        let present = BooleanArray::from_iter((0..lists.len()).map(|i| lists.is_valid(i).then_some(true)));
        let present = self.push_plain(&present)?;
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
        let rows = self.push_plain(&Int32Array::from(rows))?;
        let elements = self.push_param(elements.as_ref(), item)?;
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
