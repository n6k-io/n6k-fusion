//! MySQL's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`. Each session has `ANSI_QUOTES`, so names are
//! quoted as elsewhere, and `NO_BACKSLASH_ESCAPES`. Text is read in a collation that tells every letter apart, as fusion
//! does, and not in its column's.

use arrow::array::{ArrayRef, AsArray};
use n6k_fusion_common::types::{Columns, Float, Int, Type};
use n6k_fusion_common::typing::Compare;
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_sql::sqlparser::dialect::{Dialect as Words, DuckDbDialect};
use n6k_fusion_sql::{Called, Dialect, quoted, unsupported};

use crate::types::{self, Column as MyColumn};

pub struct My;

/// Grants' values, each a variable of the session, set before the statement: they are never its text.
pub type Params = n6k_fusion_sql::Params<std::convert::Infallible>;

/// What `LIMIT` takes for all rows.
const ALL_ROWS: &str = "18446744073709551615";

const EXACT: &str = "utf8mb4_0900_bin";

pub fn variable(n: usize) -> String {
    format!("@n6k_p{n}")
}

fn cast_as(value: &str, name: &str) -> String {
    format!("CAST({value} AS {name})")
}

/// Text, in the collation of what is read.
fn text(text: &str) -> String {
    let hex: String = text.bytes().map(|byte| format!("{byte:02X}")).collect();
    format!("(_utf8mb4 X'{hex}' COLLATE {EXACT})")
}

const FLOATS: [Type; 2] = [Type::Float(Float::F64), Type::Float(Float::F32)];
const INTEGERS: [Type; 4] = [Type::Int(Int::I64), Type::Int(Int::I32), Type::Int(Int::I16), Type::Int(Int::I8)];

impl Dialect for My {
    type Column = MyColumn;
    const NAME: &'static str = "mysql";
    const FULL_JOIN: bool = false;

    /// As the session reads them.
    fn words() -> &'static dyn Words {
        &DuckDbDialect {}
    }

    fn served(columns: &[MyColumn]) -> Columns {
        types::served(columns)
    }

    fn parameter(n: usize) -> String {
        variable(n)
    }

    fn constant(value: &ArrayRef, of: &Type) -> Result<String, Error> {
        let none = || Error::not_implemented(format!("n6k-fusion does not hand mysql {of} constants"));
        if *of == Type::Text {
            return Ok(text(value.as_string::<i32>().value(0)));
        }
        if *of == Type::Binary {
            let hex: String = value.as_binary::<i32>().value(0).iter().map(|byte| format!("{byte:02X}")).collect();
            return Ok(format!("X'{hex}'"));
        }
        let said = of.write_constant(value).ok_or_else(none)?;
        match of {
            Type::Boolean => Ok(said.to_uppercase()),
            Type::Int(_) | Type::Decimal(_) => Ok(said),
            _ => {
                let name = types::cast_as(of).ok_or_else(none)?;
                // The session's time zone is UTC.
                Ok(cast_as(&format!("'{}'", said.trim_end_matches('Z').replace('\'', "''")), &name))
            }
        }
    }

    fn null(_: &Type) -> String {
        "NULL".to_owned()
    }

    /// Those that change no value, as fusion's do not.
    fn cast(value: &str, from: &Type, to: &Type) -> Result<String, Error> {
        let to_text = *to == Type::Text && matches!(from, Type::Int(_) | Type::Text | Type::Date);
        let nearest = matches!(from, Type::Int(_)) && *to == Type::Float(Float::F64);
        match types::cast_as(to) {
            Some(_) if to_text => Ok(format!("(CAST({value} AS CHAR) COLLATE {EXACT})")),
            Some(name) if nearest || from.widens_to(to) => Ok(cast_as(value, &name)),
            _ => unsupported::<Self, _>(format!("a cast of a {from} to a {to}")),
        }
    }

    fn cast_at_source(column: &str, to: &Type) -> Result<String, Error> {
        match to {
            Type::Text => Ok(format!("(CAST({column} AS CHAR) COLLATE {EXACT})")),
            _ => unsupported::<Self, _>(format!("a cast to {to}")),
        }
    }

    /// Of a number too large for it, MySQL's arithmetic fails too.
    fn call(name: &str, types: &[Type], args: &[String]) -> Option<String> {
        let same = |of: &[Type]| matches!(types, [x, y] if x == y && of.contains(x));
        match (name, args) {
            ("+" | "-" | "*", [left, right]) if same(&FLOATS) || same(&INTEGERS) => {
                Some(format!("({left} {name} {right})"))
            }
            ("/", [left, right]) if same(&FLOATS) => Some(format!("({left} / {right})")),
            _ => None,
        }
    }

    fn over_rows(name: &str, types: &[Type], args: &[String]) -> Option<Called> {
        let one = |of: &[Type]| matches!(types, [x] if of.contains(x));
        match name {
            "count" if args.len() < 2 => Called::plain(args),
            "sum" | "avg" if one(&[Type::Float(Float::F64)]) => Called::plain(args),
            // As a DECIMAL, which holds it.
            "sum" if one(&INTEGERS) => Called::plain(args),
            "min" | "max" if one(&FLOATS) || one(&INTEGERS) || one(&[Type::Text, Type::Date]) => Called::plain(args),
            "row_number" | "rank" | "dense_rank" | "percent_rank" | "cume_dist" if args.is_empty() => {
                Called::plain(args)
            }
            "ntile" | "first_value" | "last_value" | "nth_value" | "lead" | "lag" => Called::plain(args),
            _ => None,
        }
    }

    fn like(value: &str, pattern: &str, plain: bool) -> Option<String> {
        (!plain).then(|| format!("({value} LIKE {pattern} ESCAPE '\\')"))
    }

    /// MySQL has no way to fail as asked.
    fn fails(_: &str, _: &str) -> Option<String> {
        None
    }

    fn null_or_empty(column: &str) -> String {
        format!("(CASE WHEN {column} IS NULL THEN NULL ELSE '' END)")
    }

    fn served_column(row: &str, column: &MyColumn) -> String {
        let read = format!("{row}.{}", quoted(&column.name));
        match (column.is_supported, &column.data_type) {
            (false, _) => Self::null_or_empty(&read),
            (true, Type::Text) => format!("(CONVERT({read} USING utf8mb4) COLLATE {EXACT})"),
            (true, _) => read,
        }
    }

    fn row_id(_: &str) -> String {
        "NULL".to_owned()
    }

    fn assigned(value: &str, column: &MyColumn) -> String {
        match types::cast_as(&column.data_type) {
            Some(name) => cast_as(value, &name),
            None => value.to_owned(),
        }
    }

    fn compare(how: Compare, left: &str, right: &str) -> String {
        match how {
            Compare::NotDistinct => format!("({left} <=> {right})"),
            Compare::Distinct => format!("(NOT ({left} <=> {right}))"),
            Compare::Equal => format!("({left} = {right})"),
            Compare::NotEqual => format!("({left} <> {right})"),
            Compare::Less => format!("({left} < {right})"),
            Compare::LessOrEqual => format!("({left} <= {right})"),
            Compare::Greater => format!("({left} > {right})"),
            Compare::GreaterOrEqual => format!("({left} >= {right})"),
        }
    }

    fn limit(count: Option<u64>, skip: u64) -> String {
        match (count, skip) {
            (None, 0) => String::new(),
            (Some(count), 0) => format!(" LIMIT {count}"),
            (Some(count), skip) => format!(" LIMIT {count} OFFSET {skip}"),
            (None, skip) => format!(" LIMIT {ALL_ROWS} OFFSET {skip}"),
        }
    }

    /// MySQL merges a derived table into what reads it unless it has a `LIMIT`.
    fn fence() -> &'static str {
        " LIMIT 18446744073709551615"
    }

    fn once() -> &'static str {
        ""
    }

    fn sort_key(expr: &str, descending: bool, nulls_first: bool) -> String {
        let nulls = if nulls_first { "DESC" } else { "ASC" };
        let direction = if descending { "DESC" } else { "ASC" };
        format!("({expr} IS NULL) {nulls}, {expr} {direction}")
    }

    fn values(rows: &[Vec<String>], names: &[String], alias: &str) -> String {
        let rows: Vec<String> = rows.iter().map(|row| format!("ROW({})", row.join(", "))).collect();
        format!("(VALUES {}) AS {alias}({})", rows.join(", "), names.join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_in_a_filter_are_found_as_the_session_reads_it() {
        let filter = n6k_fusion_sql::Filter::read::<My>("name = $sub AND \"a)\" = 'x\\' AND `b)` = 1").unwrap();
        assert_eq!(filter.names().collect::<Vec<_>>(), ["sub"]);
    }
}
