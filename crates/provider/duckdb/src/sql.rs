//! DuckDB's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`. The client is DuckDB too, so a cast or a
//! function means the same here as there.

use std::sync::LazyLock;

use arrow::array::ArrayRef;
use n6k_fusion_common::functions::{self, Args};
use n6k_fusion_common::types::{Columns, Type};
use n6k_fusion_common::typing::options::bare;
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_sql::signatures::Signatures;
use n6k_fusion_sql::sqlparser::dialect::{Dialect as Words, DuckDbDialect};
use n6k_fusion_sql::{Called, Dialect, quoted, unsupported};

use crate::types::{self, Column as DuckColumn};

/// Those DuckDB has itself.
static OWN: LazyLock<Signatures> = LazyLock::new(|| Signatures::read(include_str!("functions.txt")));

/// By Substrait's names, those written as no function of DuckDB's by that name.
const WRITTEN: [&str; 7] = ["modulus", "negate", "str_concat", "regex_match", "regex_not_match", "logb", "negative"];

/// By Substrait's name, bare or compound: whether DuckDB runs it, of some arguments.
pub fn runs(name: &str) -> bool {
    let bare = bare(name).to_ascii_lowercase();
    functions::has_substrait(name) || OWN.has(&bare) || WRITTEN.contains(&&*bare)
}

/// `name`, which has no overload for a `TIMESTAMP_NS`, of each such argument as a `TIMESTAMP`: a constant a client's SQL
/// has is of nanoseconds.
fn in_microseconds(name: &str, types: &[Type], args: &[String]) -> Option<String> {
    let timestamp: Type = "TIMESTAMP".parse().ok()?;
    let is_finer = |of: &Type| of.to_string() == "TIMESTAMP_NS";
    if !types.iter().any(is_finer) {
        return None;
    }
    let args = types.iter().zip(args);
    let args = args.map(|(of, arg)| if is_finer(of) { cast_as(arg, &timestamp) } else { arg.clone() });
    let args: Vec<String> = args.collect();
    let types: Vec<Type> = types.iter().map(|of| if is_finer(of) { timestamp.clone() } else { of.clone() }).collect();
    Duck::call(name, &types, &args)
}

/// What DuckDB calls the function `name`, whatever it is of.
fn own_name(name: &str) -> &str {
    let listed = functions::functions().iter().find(|of| of.datafusion == name);
    listed.and_then(|of| of.duckdb.first()).map_or(name, |own| *own)
}

pub struct Duck;

/// A value a statement is given beside its text: none but grants' are.
pub type Params = n6k_fusion_sql::Params<std::convert::Infallible>;

/// `text` as a constant: DuckDB reads no escapes in one.
fn text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn variable(n: usize) -> String {
    format!("n6k_p{n}")
}

/// Sets what a statement's parameters stand for, in order, on `connection`.
pub fn set(connection: &duckdb::Connection, values: &[duckdb::types::Value]) -> duckdb::Result<()> {
    for (at, value) in values.iter().enumerate() {
        connection.execute(&format!("SET VARIABLE {} = ?", variable(at + 1)), [value])?;
    }
    Ok(())
}

fn cast_as(value: &str, of: &Type) -> String {
    format!("CAST({value} AS {of})")
}

/// Whether DuckDB has the type as it is.
fn has(of: &Type) -> bool {
    of.to_string().parse::<Type>().as_ref() == Ok(of)
}

/// The function fusion lists as `name`, of arguments of `types`, by DuckDB's name: none where DuckDB answers otherwise.
fn duckdb_name(name: &str, types: &[Type]) -> Option<&'static str> {
    let listed = functions::listed(name, types)?;
    let any = matches!(listed.args, Args::AnyOne);
    let called = listed.duckdb.iter().copied().find(|called| *called != "count_star" || types.is_empty());
    called.filter(|_| any || !types.is_empty() || name == "count")
}

impl Dialect for Duck {
    type Column = DuckColumn;
    const NAME: &'static str = "duckdb";

    fn words() -> &'static dyn Words {
        &DuckDbDialect {}
    }

    fn served(columns: &[DuckColumn]) -> Columns {
        types::served(columns)
    }

    /// DuckDB prepares no statement that returns rows it writes with a parameter: each value is a variable, set as
    /// `set` does.
    fn parameter(n: usize) -> String {
        format!("getvariable('{}')", variable(n))
    }

    fn constant(value: &ArrayRef, of: &Type) -> Result<String, Error> {
        let said = of.write_constant(value);
        let said =
            said.ok_or_else(|| Error::not_implemented(format!("n6k-fusion does not serve {of} constants yet")))?;
        Ok(cast_as(&text(&said), of))
    }

    fn null(of: &Type) -> String {
        if has(of) { cast_as("NULL", of) } else { "NULL".to_owned() }
    }

    fn cast(value: &str, _: &Type, to: &Type) -> Result<String, Error> {
        match has(to) {
            true => Ok(cast_as(value, to)),
            false => unsupported::<Self, _>(format!("a cast to {to}")),
        }
    }

    fn cast_at_source(column: &str, to: &Type) -> Result<String, Error> {
        Self::cast(column, &Type::Text, to)
    }

    fn call(name: &str, types: &[Type], args: &[String]) -> Option<String> {
        let Some(called) = duckdb_name(name, types) else {
            let texts = !types.is_empty() && types.iter().all(|of| *of == Type::Text);
            return match (name, args) {
                ("modulus", [left, right]) if OWN.takes("mod", types, false) => Some(format!("({left} % {right})")),
                ("divide_int", [left, right]) if functions::listed(name, types).is_some() => {
                    Some(format!("({left} // {right})"))
                }
                ("negate" | "negative", [of]) if OWN.takes("abs", types, false) => Some(format!("(- {of})")),
                ("str_concat", [left, right]) if texts => Some(format!("({left} || {right})")),
                ("regex_match", [of, regex]) if texts => Some(format!("regexp_matches({of}, {regex})")),
                ("regex_not_match", [of, regex]) if texts => Some(format!("(NOT regexp_matches({of}, {regex}))")),
                ("logb", [of, base]) if OWN.takes("log", types, false) => Some(format!("log({base}, {of})")),
                // Not a macro of the database's by that name.
                _ if OWN.takes(own_name(name), types, false) => {
                    Some(format!("system.main.{}({})", quoted(own_name(name)), args.join(", ")))
                }
                _ => in_microseconds(name, types, args),
            };
        };
        let is_word = called.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        Some(match (is_word, args) {
            (false, [left, right]) => format!("({left} {called} {right})"),
            (false, _) => return None,
            (true, _) => format!("{called}({})", args.join(", ")),
        })
    }

    fn over_rows(name: &str, types: &[Type], args: &[String]) -> Option<Called> {
        if functions::WINDOWS.contains(&name) {
            return Called::plain(args);
        }
        if duckdb_name(name, types).is_none() {
            return OWN.takes(name, types, true).then(|| Called { args: args.to_vec(), is_cast: true });
        }
        // DuckDB sums integers as a HUGEINT, as fusion does.
        Called::plain(args)
    }

    fn like(value: &str, pattern: &str, plain: bool) -> Option<String> {
        let escape = if plain { "" } else { " ESCAPE '\\'" };
        Some(format!("({value} LIKE {pattern}{escape})"))
    }

    fn fails(why: &str, _: &str) -> Option<String> {
        Some(format!("CAST(error({}) AS BOOLEAN)", text(why)))
    }

    fn null_or_empty(column: &str) -> String {
        format!("(CASE WHEN {column} IS NULL THEN NULL ELSE ''::VARCHAR END)")
    }

    fn served_column(row: &str, column: &DuckColumn) -> String {
        let read = format!("{row}.{}", quoted(&column.name));
        if column.is_supported { read } else { Self::null_or_empty(&read) }
    }

    fn row_id(row: &str) -> String {
        format!("{row}.rowid")
    }

    fn assigned(value: &str, column: &DuckColumn) -> String {
        format!("CAST({value} AS {})", column.duck_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// DuckDB reads each back as it was.
    #[test]
    fn constants_round_trip() {
        let connection = duckdb::Connection::open_in_memory().unwrap();
        let mut last = vec![String::new()];
        for _ in 0..5 {
            last = last.iter().flat_map(|s| ['\'', '"', '\\', '$', 'a'].map(|c| format!("{s}{c}"))).collect();
            for s in &last {
                let sql = format!("SELECT {} AS {}", text(s), quoted(s));
                let mut statement = connection.prepare(&sql).unwrap();
                let read: String = statement.query_row([], |row| row.get(0)).unwrap();
                assert_eq!(read, *s, "{sql}");
                assert_eq!(statement.column_name(0).unwrap(), s, "{sql}");
            }
        }
    }

    /// An upgrade of DuckDB that adds a function fails here: it goes in the list, to be called or not.
    #[test]
    fn list_is_of_what_duckdb_has() {
        use std::collections::BTreeSet;
        let connection = duckdb::Connection::open_in_memory().unwrap();
        let listed = "SELECT DISTINCT function_name, if(function_type = 'aggregate', 'aggregate ', '')
              || function_name || '(' || array_to_string(list_concat(
                list_filter(list_transform(parameter_types, lambda x: coalesce(x, 'ANY')), lambda x: x <> ''),
                CASE WHEN varargs IS NULL THEN [] ELSE [varargs || '...'] END), ', ') || ')'
            FROM duckdb_functions()
            WHERE function_type IN ('scalar', 'aggregate') AND internal AND database_name = 'system'
              AND regexp_full_match(function_name, '[a-z][a-z0-9_]*') AND NOT contains(function_name, 'collate_')";
        let mut statement = connection.prepare(listed).unwrap();
        let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
        let refused: BTreeSet<&str> = OWN.refused().collect();
        let mut has: Vec<(String, String)> = rows.collect::<Result<_, _>>().unwrap();
        has.retain(|(name, _)| !refused.contains(&**name));
        let missing: Vec<_> = has.iter().map(|(_, of)| of).filter(|of| OWN.lacks(of)).collect();
        let listed = include_str!("functions.txt").lines().filter(|line| line.ends_with(')'));
        let gone: Vec<_> = listed.filter(|line| !has.iter().any(|(_, of)| of == line)).collect();
        assert!(missing.is_empty() && gone.is_empty(), "not in the list: {missing:#?}\nnot in DuckDB: {gone:#?}");
    }

    #[test]
    fn calls_go_by_duckdbs_names() {
        let [bigint, text]: [Type; 2] = ["BIGINT", "VARCHAR"].map(|name| name.parse().unwrap());
        let args = ["a".to_owned(), "b".to_owned()];
        assert_eq!(Duck::call("+", &[bigint.clone(), bigint], &args).as_deref(), Some("(a + b)"));
        assert_eq!(
            Duck::call("character_length", std::slice::from_ref(&text), &args[..1]).as_deref(),
            Some("length(a)")
        );
        assert_eq!(
            Duck::call("date_trunc", &[text.clone(), "TIMESTAMP".parse().unwrap()], &args).as_deref(),
            Some("system.main.\"date_trunc\"(a, b)")
        );
        assert_eq!(
            Duck::call("date_trunc", &[text.clone(), "TIMESTAMP_NS".parse().unwrap()], &args).as_deref(),
            Some("system.main.\"date_trunc\"(a, CAST(b AS TIMESTAMP))")
        );
        assert_eq!(Duck::call("getenv", &[text], &args[..1]), None);
    }
}
