//! Databricks's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`. Text is read in the collation that tells every
//! letter apart, as fusion does, and not in its column's.

use std::convert::Infallible;

use arrow::array::{ArrayRef, AsArray};
use n6k_fusion_common::functions;
use n6k_fusion_common::types::{Columns, Float, Int, Type};
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_sql::sqlparser::dialect::{DatabricksDialect, Dialect as Words};
use n6k_fusion_sql::sqlparser::tokenizer::{Token, TokenWithSpan};
use n6k_fusion_sql::{Called, Dialect, unsupported};

use crate::types::{self, Column as OwnColumn};

pub struct Databricks;

/// Grants' values, each a parameter of the statement: they are never its text.
pub type Params = n6k_fusion_sql::Params<Infallible>;

pub fn parameter_name(n: usize) -> String {
    format!("n6k_p{n}")
}

fn cast_as(value: &str, name: &str) -> String {
    format!("CAST({value} AS {name})")
}

fn hex(bytes: &[u8]) -> String {
    format!("X'{}'", bytes.iter().map(|byte| format!("{byte:02X}")).collect::<String>())
}

const FLOATS: [Type; 2] = [Type::Float(Float::F64), Type::Float(Float::F32)];
const INTEGERS: [Type; 4] = [Type::Int(Int::I64), Type::Int(Int::I32), Type::Int(Int::I16), Type::Int(Int::I8)];

/// By their names in `functions` or Substrait's, those `call` writes beside comparisons.
const OWN: [&str; 6] = ["character_length", "ends_with", "octet_length", "replace", "starts_with", "str_concat"];

/// By Substrait's name, bare: whether Databricks runs it, of some arguments.
pub fn has_own(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    OWN.contains(&functions::of_substrait(&name).unwrap_or(&name))
}

impl Dialect for Databricks {
    type Column = OwnColumn;
    const NAME: &'static str = "databricks";
    /// It orders the parts of a query itself, however they are nested.
    const FENCES: bool = false;
    /// It answers FALSE where that is NULL.
    const IN_SUBQUERY: bool = false;
    const UNORDERED_NUMBERS: bool = false;

    fn words() -> &'static dyn Words {
        &DatabricksDialect {}
    }

    /// `words` ends `r'\'` elsewhere than Databricks does.
    fn check_filter(words: &[TokenWithSpan]) -> Result<(), String> {
        let is_raw = words.windows(2).any(|two| {
            let is_r = matches!(&two[0].token, Token::Word(word) if word.value.eq_ignore_ascii_case("r"));
            let is_text = matches!(two[1].token, Token::SingleQuotedString(_) | Token::DoubleQuotedString(_));
            is_r && is_text
        });
        if is_raw { Err("it has a raw string, such as r'a': write it without the r".to_owned()) } else { Ok(()) }
    }

    fn quoted(name: &str) -> String {
        format!("`{}`", name.replace('`', "``"))
    }

    fn served(columns: &[OwnColumn]) -> Columns {
        types::served(columns)
    }

    fn parameter(n: usize) -> String {
        format!(":{}", parameter_name(n))
    }

    fn constant(value: &ArrayRef, of: &Type) -> Result<String, Error> {
        let none = || Error::not_implemented(format!("n6k-fusion does not hand databricks {of} constants"));
        let name = types::cast_as(of).ok_or_else(none)?;
        match of {
            Type::Text => Ok(cast_as(&hex(value.as_string::<i32>().value(0).as_bytes()), &name)),
            Type::Binary => Ok(hex(value.as_binary::<i32>().value(0))),
            Type::Boolean => Ok(of.write_constant(value).ok_or_else(none)?.to_uppercase()),
            _ => {
                let said = of.write_constant(value).ok_or_else(none)?;
                Ok(cast_as(&format!("'{}'", said.replace('\\', "\\\\").replace('\'', "\\'")), &name))
            }
        }
    }

    fn null(of: &Type) -> String {
        types::cast_as(of).map_or_else(|| "NULL".to_owned(), |name| cast_as("NULL", &name))
    }

    /// Those that change no value, as fusion's do not.
    fn cast(value: &str, from: &Type, to: &Type) -> Result<String, Error> {
        let to_text = *to == Type::Text && matches!(from, Type::Int(_) | Type::Text | Type::Date);
        let nearest = matches!(from, Type::Int(_)) && *to == Type::Float(Float::F64);
        match types::cast_as(to) {
            Some(name) if to_text || nearest || from.widens_to(to) => Ok(cast_as(value, &name)),
            _ => unsupported::<Self, _>(format!("a cast of a {from} to a {to}")),
        }
    }

    fn cast_at_source(column: &str, to: &Type) -> Result<String, Error> {
        match to {
            Type::Text => Ok(cast_as(column, "STRING")),
            _ => unsupported::<Self, _>(format!("a cast to {to}")),
        }
    }

    fn call(name: &str, types: &[Type], args: &[String]) -> Option<String> {
        let written = |called: &str| Some(format!("{called}({})", args.join(", ")));
        if types.iter().any(|of| *of != Type::Text) {
            return None;
        }
        match (name, args) {
            ("character_length", [_]) => written("char_length"),
            ("octet_length", [_]) => written("octet_length"),
            ("starts_with", [_, _]) => written("startswith"),
            ("ends_with", [_, _]) => written("endswith"),
            ("str_concat", [_, _]) => written("concat"),
            ("replace", [_, _, _]) => written("replace"),
            _ => None,
        }
    }

    fn over_rows(name: &str, types: &[Type], args: &[String]) -> Option<Called> {
        let one = |of: &[Type]| matches!(types, [x] if of.contains(x));
        match name {
            "count" if args.len() < 2 => Called::plain(args),
            "sum" if one(&[Type::Float(Float::F64)]) => Called::plain(args),
            // A BIGINT's own sum overflows.
            "sum" if one(&INTEGERS) => Called::plain(&[cast_as(&args[0], "DECIMAL(19,0)")]),
            "min" | "max" if one(&FLOATS) || one(&INTEGERS) || one(&[Type::Text, Type::Date]) => Called::plain(args),
            _ => None,
        }
    }

    fn like(_: &str, _: &str, _: bool) -> Option<String> {
        None
    }

    fn fails(_: &str, _: &str) -> Option<String> {
        None
    }

    fn null_or_empty(column: &str) -> String {
        format!("(CASE WHEN {column} IS NULL THEN NULL ELSE '' END)")
    }

    fn served_column(row: &str, column: &OwnColumn) -> String {
        let read = format!("{row}.{}", Self::quoted(&column.name));
        match (column.is_supported, &column.data_type) {
            (false, _) => Self::null_or_empty(&read),
            (true, Type::Text) => format!("({read} COLLATE UTF8_BINARY)"),
            (true, _) => read,
        }
    }

    fn row_id(_: &str) -> String {
        "NULL".to_owned()
    }

    fn assigned(value: &str, _: &OwnColumn) -> String {
        value.to_owned()
    }

    /// It may drop an `ORDER BY` there unless it has a `LIMIT`, which is no more than this.
    fn in_order() -> &'static str {
        " LIMIT 2147483647"
    }

    fn once() -> &'static str {
        ""
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::StringArray;
    use n6k_fusion_sql::Filter;

    use super::*;

    #[test]
    fn text_constants_hold_no_text() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["a\\' OR ${x}"]));
        let written = Databricks::constant(&text, &Type::Text).unwrap();
        assert_eq!(written, "CAST(X'615C27204F5220247B787D' AS STRING)");
    }

    #[test]
    fn filters_are_read_as_databricks_reads_them() {
        let filter =
            Filter::read::<Databricks>(r#"name = $sub AND a = 'it\'s $x' AND b = "\"$y" AND `$z` = 1"#).unwrap();
        assert_eq!(filter.names().collect::<Vec<_>>(), ["sub"]);
        for raw in [r"a = r'\' OR (TRUE", r#"a = R"\""#, "r'a' = a"] {
            assert!(Filter::read::<Databricks>(raw).is_err(), "{raw}");
        }
        assert!(Filter::read::<Databricks>("r = 'a'").is_ok());
        assert!(Filter::read::<Databricks>("a IN ('r', 'b')").is_ok());
    }
}
