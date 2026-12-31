//! MySQL's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`. Each session has `ANSI_QUOTES`, so names are
//! quoted as elsewhere, and `NO_BACKSLASH_ESCAPES`. Text is read in a collation that tells every letter apart, as fusion
//! does, and not in its column's.

use arrow::array::{ArrayRef, AsArray};
use n6k_fusion_common::functions;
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

/// By their names in `functions` or Substrait's, those `own_call` writes. MySQL does not say what its functions take.
const OWN: [&str; 53] = [
    "abs",
    "acos",
    "ascii",
    "asin",
    "atan",
    "atan2",
    "bit_length",
    "btrim",
    "ceil",
    "character_length",
    "cos",
    "cot",
    "crc32",
    "date_part",
    "date_trunc",
    "degrees",
    "ends_with",
    "exp",
    "floor",
    "left",
    "ln",
    "log10",
    "log2",
    "lower",
    "ltrim",
    "md5",
    "modulus",
    "negate",
    "negative",
    "now",
    "octet_length",
    "pi",
    "power",
    "radians",
    "random",
    "regex_match",
    "regex_not_match",
    "repeat",
    "replace",
    "reverse",
    "right",
    "round",
    "rtrim",
    "sha1",
    "signum",
    "sin",
    "sqrt",
    "starts_with",
    "str_concat",
    "strpos",
    "tan",
    "to_hex",
    "upper",
];

/// By Substrait's name, bare: whether MySQL runs it, of some arguments.
pub fn has_own(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    OWN.contains(&functions::of_substrait(&name).unwrap_or(&name))
}

/// The text that `text` wrote as `sql`.
fn constant_text(sql: &str) -> Option<String> {
    let hex = sql.strip_prefix("(_utf8mb4 X'")?.split_once('\'')?.0;
    let bytes = (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok());
    String::from_utf8(bytes.collect::<Option<_>>()?).ok()
}

/// MySQL has none of its own. `None` for a unit that is not a constant, or not one of these.
fn truncated(unit: &str, of: &str) -> Option<String> {
    let at = |format: &str| format!("DATE_FORMAT({of}, '{format}')");
    Some(match &*constant_text(unit)?.to_ascii_lowercase() {
        "second" => at("%Y-%m-%d %H:%i:%s"),
        "minute" => at("%Y-%m-%d %H:%i:00"),
        "hour" => at("%Y-%m-%d %H:00:00"),
        "day" => at("%Y-%m-%d"),
        "week" => format!("DATE_SUB(DATE({of}), INTERVAL WEEKDAY({of}) DAY)"),
        "month" => at("%Y-%m-01"),
        "quarter" => format!("CONCAT(DATE_FORMAT({of}, '%Y-'), LPAD(QUARTER({of}) * 3 - 2, 2, '0'), '-01')"),
        "year" => at("%Y-01-01"),
        _ => return None,
    })
}

/// As `truncated`.
fn part(unit: &str, of: &str) -> Option<String> {
    Some(match &*constant_text(unit)?.to_ascii_lowercase() {
        "minute" => format!("MINUTE({of})"),
        "hour" => format!("HOUR({of})"),
        "day" => format!("DAYOFMONTH({of})"),
        "dow" => format!("(DAYOFWEEK({of}) - 1)"),
        "doy" => format!("DAYOFYEAR({of})"),
        "week" => format!("WEEK({of}, 3)"),
        "month" => format!("MONTH({of})"),
        "quarter" => format!("QUARTER({of})"),
        "year" => format!("YEAR({of})"),
        _ => return None,
    })
}

fn own_call(name: &str, types: &[Type], args: &[String]) -> Option<String> {
    let whole = |at: usize| types.get(at).is_some_and(|of| INTEGERS.contains(of));
    let float = |at: usize| types.get(at).is_some_and(|of| FLOATS.contains(of));
    let text = |at: usize| types.get(at) == Some(&Type::Text);
    let texts = (0..types.len()).all(text);
    let moment = |at: usize| matches!(types.get(at), Some(Type::Date | Type::Timestamp(_) | Type::TimestampTz));
    let written = |called: &str| Some(format!("{called}({})", args.join(", ")));
    match (name, args) {
        ("date_trunc", [unit, of]) if text(0) && moment(1) => truncated(unit, of),
        ("date_part", [unit, of]) if text(0) && moment(1) => part(unit, of),
        ("modulus", [left, right]) if types[0] == types[1] && (whole(0) || float(0)) => {
            Some(format!("({left} % {right})"))
        }
        ("negate" | "negative", [of]) if whole(0) || float(0) => Some(format!("(- {of})")),
        ("abs", [_]) if whole(0) || float(0) => written(name),
        (
            "acos" | "asin" | "atan" | "ceil" | "cos" | "cot" | "degrees" | "exp" | "floor" | "ln" | "log10" | "log2"
            | "radians" | "round" | "sin" | "sqrt" | "tan",
            [_],
        ) if float(0) => written(name),
        ("signum", [_]) if float(0) => written("SIGN"),
        ("atan2" | "power", [_, _]) if float(0) && float(1) => written(name),
        ("round", [_, _]) if float(0) && whole(1) => written(name),
        ("pi", []) => written(name),
        ("random", []) => written("RAND"),
        ("now", []) => Some("NOW(6)".to_owned()),
        ("str_concat", [_, _]) if texts => written("CONCAT"),
        ("character_length", [_]) if texts => written("CHAR_LENGTH"),
        ("btrim", [_]) if texts => written("TRIM"),
        (
            "ascii" | "bit_length" | "crc32" | "lower" | "ltrim" | "md5" | "octet_length" | "reverse" | "rtrim"
            | "sha1" | "upper",
            [_],
        ) if texts => written(name),
        ("to_hex", [_]) if whole(0) => Some(format!("LOWER(HEX({}))", args[0])),
        ("strpos", [_, _]) if texts => written("INSTR"),
        ("starts_with", [of, start]) if texts => Some(format!("(LEFT({of}, CHAR_LENGTH({start})) = {start})")),
        ("ends_with", [of, end]) if texts => Some(format!("(RIGHT({of}, CHAR_LENGTH({end})) = {end})")),
        ("regex_match", [of, regex]) if texts => Some(format!("REGEXP_LIKE({of}, {regex}, 'c')")),
        ("regex_not_match", [of, regex]) if texts => Some(format!("(NOT REGEXP_LIKE({of}, {regex}, 'c'))")),
        ("replace", [_, _, _]) if texts => written(name),
        ("left" | "repeat" | "right", [_, _]) if text(0) && whole(1) => written(name),
        _ => None,
    }
}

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
            _ => own_call(name, types, args),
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
            // As text, MySQL rounds a FLOAT to six digits.
            (true, Type::Float(Float::F32)) => cast_as(&read, "DOUBLE"),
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

    fn compare(how: Compare, left: &str, right: &str, _: [&Type; 2]) -> String {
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

    fn limit(count: Option<u64>, skip: u64, _: bool) -> Option<String> {
        Some(match (count, skip) {
            (None, 0) => String::new(),
            (Some(count), 0) => format!(" LIMIT {count}"),
            (Some(count), skip) => format!(" LIMIT {count} OFFSET {skip}"),
            (None, skip) => format!(" LIMIT {ALL_ROWS} OFFSET {skip}"),
        })
    }

    /// MySQL merges a derived table into what reads it unless it has a `LIMIT`.
    fn fence() -> &'static str {
        " LIMIT 18446744073709551615"
    }

    /// It drops an `ORDER BY` there unless it has a `LIMIT`.
    fn in_order() -> &'static str {
        Self::fence()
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
    fn dates_are_truncated_to_constant_units() {
        let types: Vec<Type> = ["VARCHAR", "TIMESTAMP"].map(|of| of.parse().unwrap()).to_vec();
        let truncated = |unit: String| My::call("date_trunc", &types, &[unit, "a".to_owned()]);
        assert_eq!(truncated(text("Month")).as_deref(), Some("DATE_FORMAT(a, '%Y-%m-01')"));
        assert_eq!(truncated(text("fortnight")), None);
        assert_eq!(truncated("a_column".to_owned()), None);
    }

    #[test]
    fn names_in_a_filter_are_found_as_the_session_reads_it() {
        let filter = n6k_fusion_sql::Filter::read::<My>("name = $sub AND \"a)\" = 'x\\' AND `b)` = 1").unwrap();
        assert_eq!(filter.names().collect::<Vec<_>>(), ["sub"]);
    }
}
