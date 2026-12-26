//! Postgres's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`.

use std::sync::LazyLock;

use arrow::array::ArrayRef;
use n6k_fusion_common::functions;
use n6k_fusion_common::types::{Columns, Float, Int, Type};
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_sql::signatures::Signatures;
use n6k_fusion_sql::sqlparser::dialect::{Dialect as Words, PostgreSqlDialect};
use n6k_fusion_sql::{Called, Dialect, ROW, Served, quoted, unsupported};

use crate::types::{self, Column as PgColumn, Encoded};

/// Those Postgres has itself.
static OWN: LazyLock<Signatures> = LazyLock::new(|| Signatures::read(include_str!("functions.txt")));

/// By Substrait's names, those written as operators.
const OPERATORS: [&str; 8] = [
    "modulus",
    "negate",
    "negative",
    "str_concat",
    "regex_match",
    "regex_imatch",
    "regex_not_match",
    "regex_not_imatch",
];

/// By Substrait's name, bare: whether Postgres runs it, of some arguments, though fusion does not list it so.
pub fn has_own(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    OWN.has(functions::of_substrait(&name).unwrap_or(&name)) || OPERATORS.contains(&&*name)
}

/// Each moment is of UTC, whatever the session's time zone is.
fn own_call(name: &str, types: &[Type], args: &[String]) -> Option<String> {
    let zoned = types.get(1) == Some(&Type::TimestampTz);
    let written = match (name, args) {
        _ if !OWN.takes(name, types, false) => return None,
        ("date_trunc", [unit, of]) if zoned => format!("pg_catalog.date_trunc({unit}, {of}, 'UTC')"),
        ("date_part", [unit, of]) if zoned => {
            format!("pg_catalog.date_part({unit}, pg_catalog.timezone('UTC', {of}))")
        }
        _ => format!("pg_catalog.{}({})", quoted(name), args.join(", ")),
    };
    match functions::answers(name, types) {
        Some(of) => Postgres::cast(&written, &of, &of).ok(),
        None => Some(written),
    }
}

pub struct Postgres;

/// What a statement is given beside its text.
pub type Params = n6k_fusion_sql::Params<Encoded>;

impl Served for PgColumn {
    fn name(&self) -> &str {
        &self.name
    }

    fn is_supported(&self) -> bool {
        self.is_supported
    }

    fn narrows(&self) -> bool {
        self.narrows
    }
}

/// `text` as a constant of no type yet. Each is rendered so that it ends where it does whatever
/// `standard_conforming_strings` is.
fn text(text: &str) -> String {
    let doubled = text.replace('\'', "''");
    if doubled.contains('\\') { format!("E'{}'", doubled.replace('\\', "\\\\")) } else { format!("'{doubled}'") }
}

fn cast_as(value: &str, name: &str) -> String {
    format!("CAST({value} AS {name})")
}

const FLOATS: [Type; 2] = [Type::Float(Float::F64), Type::Float(Float::F32)];
const INTEGERS: [Type; 4] = [Type::Int(Int::I64), Type::Int(Int::I32), Type::Int(Int::I16), Type::Int(Int::I8)];

impl Dialect for Postgres {
    type Column = PgColumn;
    const NAME: &'static str = "postgres";

    fn words() -> &'static dyn Words {
        &PostgreSqlDialect {}
    }

    fn served(columns: &[PgColumn]) -> Columns {
        types::served(columns)
    }

    fn parameter(n: usize) -> String {
        format!("${n}")
    }

    fn constant(value: &ArrayRef, of: &Type) -> Result<String, Error> {
        let (said, of) = types::constant(value, of)?;
        let said = text(&said);
        Ok(match types::cast_name(&of) {
            Some(name) => cast_as(&said, &name),
            None => said,
        })
    }

    fn null(of: &Type) -> String {
        types::cast_name(of).map_or_else(|| "NULL".to_owned(), |name| cast_as("NULL", &name))
    }

    /// Postgres writes each of its types as text as a client does.
    fn cast(value: &str, from: &Type, to: &Type) -> Result<String, Error> {
        if *to == Type::Text {
            return Ok(cast_as(value, "text"));
        }
        let widened = || from.widens_to(to).then(|| types::sendable(to)).flatten();
        let to_name = match to.arrow_casts(from) || from.widens_to(to) {
            true => Some(to.clone()).filter(types::has).or_else(widened),
            false => None,
        };
        match to_name.as_ref().and_then(types::cast_name) {
            Some(name) => Ok(cast_as(value, &name)),
            None => unsupported::<Self, _>(format!("a cast of a {from} to a {to}")),
        }
    }

    fn cast_at_source(column: &str, to: &Type) -> Result<String, Error> {
        match Some(to).filter(|to| types::has(to)).and_then(types::cast_name) {
            Some(name) => Ok(cast_as(column, &name)),
            None => unsupported::<Self, _>(format!("a cast to {to}")),
        }
    }

    /// Those it answers alike, `upper` and `lower` but for characters outside ASCII.
    fn call(name: &str, types: &[Type], args: &[String]) -> Option<String> {
        let same = |of: &[Type]| matches!(types, [x, y] if x == y && of.contains(x));
        match (name, args) {
            ("+" | "-" | "*", [left, right]) if same(&FLOATS) || same(&INTEGERS) => {
                Some(format!("({left} {name} {right})"))
            }
            ("/", [left, right]) if same(&FLOATS) => Some(format!("({left} / {right})")),
            ("upper" | "lower", [of]) if types == [Type::Text] => Some(format!("{name}({of})")),
            ("character_length", [of]) if types == [Type::Text] => Some(cast_as(&format!("length({of})"), "bigint")),
            ("modulus", [left, right]) if OWN.takes("mod", types, false) => Some(format!("({left} % {right})")),
            ("negate" | "negative", [of]) if OWN.takes("abs", types, false) => Some(format!("(- {of})")),
            ("str_concat", [left, right]) if same(&[Type::Text]) => Some(format!("({left} || {right})")),
            ("regex_match", [of, regex]) if same(&[Type::Text]) => Some(format!("({of} ~ {regex})")),
            ("regex_imatch", [of, regex]) if same(&[Type::Text]) => Some(format!("({of} ~* {regex})")),
            ("regex_not_match", [of, regex]) if same(&[Type::Text]) => Some(format!("({of} !~ {regex})")),
            ("regex_not_imatch", [of, regex]) if same(&[Type::Text]) => Some(format!("({of} !~* {regex})")),
            _ => own_call(name, types, args),
        }
    }

    fn over_rows(name: &str, types: &[Type], args: &[String]) -> Option<Called> {
        let one = |of: &[Type]| matches!(types, [x] if of.contains(x));
        // Postgres counts rows in 32 bits here.
        let counted = |at: usize| {
            let count = |(i, arg): (usize, &String)| if i == at { cast_as(arg, "integer") } else { arg.clone() };
            args.iter().enumerate().map(count).collect::<Vec<_>>()
        };
        match name {
            "count" if args.len() < 2 => Called::plain(args),
            // Postgres adds a `real` up as one.
            "sum" | "avg" if one(&FLOATS) => {
                let args = args.iter().map(|arg| cast_as(arg, "double precision"));
                Some(Called { args: args.collect(), is_cast: false })
            }
            "sum" if one(&INTEGERS) => Some(Called { args: args.to_vec(), is_cast: true }),
            "min" | "max" if one(&FLOATS) || one(&INTEGERS) || one(&[Type::Text, Type::Date]) => Called::plain(args),
            "row_number" | "rank" | "dense_rank" | "percent_rank" | "cume_dist" if args.is_empty() => {
                Called::plain(args)
            }
            "ntile" => Some(Called { args: counted(0), is_cast: true }),
            "first_value" | "last_value" if args.len() == 1 => Called::plain(args),
            "nth_value" | "lead" | "lag" => Some(Called { args: counted(1), is_cast: false }),
            _ => OWN.takes(name, types, true).then(|| Called { args: args.to_vec(), is_cast: true }),
        }
    }

    fn like(value: &str, pattern: &str, plain: bool) -> Option<String> {
        let pattern = if plain { format!("replace({pattern}, E'\\\\', E'\\\\\\\\')") } else { pattern.to_owned() };
        Some(format!("({value} LIKE {pattern})"))
    }

    fn fails(why: &str, of: &str) -> Option<String> {
        Some(failing(why, of, "boolean"))
    }

    fn null_or_empty(column: &str) -> String {
        format!("(CASE WHEN {column} IS NULL THEN NULL ELSE ''::text END)")
    }

    /// Through its cast.
    fn served_column(row: &str, column: &PgColumn) -> String {
        if column.narrows {
            return exact_double(row, &column.name);
        }
        let own = format!("{row}.{}", quoted(&column.name));
        if !column.is_supported {
            return Self::null_or_empty(&own);
        }
        match column.cast {
            Some(cast) => format!("({own}::{cast})"),
            None => own,
        }
    }

    fn assigned(value: &str, column: &PgColumn) -> String {
        format!("{value}::{}", column.assigned_as())
    }

    /// Where the row lies: its block, then its place there.
    fn row_id(row: &str) -> String {
        let at = |i: usize| format!("(({row}.ctid::text::point)[{i}])::bigint");
        format!("({} * 65536 + {})", at(0), at(1))
    }
}

/// Postgres raises an error of ours only from a failing cast; `left` makes that depend on `of`, or it would fail when
/// planned.
fn failing(why: &str, of: &str, to: &str) -> String {
    format!("(E{} || left({of}::text, 0))::{to}", escaped(why))
}

fn escaped(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// A numeric as a double, or an error naming its column if digits would be lost.
fn exact_double(row: &str, column: &str) -> String {
    let x = format!("{row}.{}", quoted(column));
    let said = format!("column \"{column}\": more digits than the DOUBLE it is served as can hold");
    format!(
        "(CASE WHEN {x}::double precision::text::numeric <> {x} THEN {} ELSE {x}::double precision END)",
        failing(&said, &x, "double precision")
    )
}

/// What Postgres is asked to prepare, to say whether `filter` is a condition over the rows of a table.
pub fn trial(schema: &str, table: &str, filter: &n6k_fusion_sql::Filter) -> String {
    let filter = filter.write::<Postgres, Encoded>(&mut Params::default());
    format!("SELECT 1 FROM {}.{} AS {ROW} WHERE {filter}", quoted(schema), quoted(table))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every string of up to 6 of the characters that matter is read back by Postgres's own rules, with nothing left over.
    #[test]
    fn constants_round_trip() {
        let mut last = vec![String::new()];
        for _ in 0..6 {
            last = last.iter().flat_map(|s| ['\'', '"', '\\', 'a'].map(|c| format!("{s}{c}"))).collect();
            for s in &last {
                assert_eq!(read(&text(s)), *s);
                assert_eq!(read(&format!("E{}", escaped(s))), *s);
            }
        }
    }

    fn read(sql: &str) -> String {
        let (escapes, rest) = match sql.strip_prefix("E'") {
            Some(rest) => (true, rest),
            None => (false, sql.strip_prefix('\'').unwrap()),
        };
        assert!(escapes || !rest.contains('\\'), "{sql}");
        let (mut out, mut chars) = (String::new(), rest.chars().peekable());
        while let Some(c) = chars.next() {
            match c {
                '\\' => out.push(chars.next().unwrap()),
                '\'' if chars.peek() == Some(&'\'') => out.extend(chars.next()),
                '\'' => {
                    assert_eq!(chars.next(), None, "{sql}");
                    return out;
                }
                c => out.push(c),
            }
        }
        panic!("it does not end: {sql}");
    }

    #[test]
    fn casts_to_text_as_postgres_does() {
        assert_eq!(Postgres::cast("u", &Type::Uuid, &Type::Text).unwrap(), "CAST(u AS text)");
        assert!(Postgres::cast("u", &Type::Text, &Type::Uuid).is_err());
    }
}
