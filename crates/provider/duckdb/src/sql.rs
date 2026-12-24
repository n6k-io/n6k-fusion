//! DuckDB's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`. The client is DuckDB too, so a cast or a
//! function means the same here as there.

use arrow::array::ArrayRef;
use n6k_fusion_common::functions::{self, Args};
use n6k_fusion_common::types::{Columns, Type};
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_sql::sqlparser::dialect::{Dialect as Words, DuckDbDialect};
use n6k_fusion_sql::{Called, Dialect, quoted, unsupported};

use crate::types::{self, Column as DuckColumn};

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
        let called = duckdb_name(name, types)?;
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
        duckdb_name(name, types)?;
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

    #[test]
    fn calls_go_by_duckdbs_names() {
        let [bigint, text]: [Type; 2] = ["BIGINT", "VARCHAR"].map(|name| name.parse().unwrap());
        let args = ["a".to_owned(), "b".to_owned()];
        assert_eq!(Duck::call("+", &[bigint.clone(), bigint.clone()], &args).as_deref(), Some("(a + b)"));
        assert_eq!(
            Duck::call("character_length", std::slice::from_ref(&text), &args[..1]).as_deref(),
            Some("length(a)")
        );
        assert_eq!(Duck::call("power", &[bigint.clone(), bigint], &args), None);
    }
}
