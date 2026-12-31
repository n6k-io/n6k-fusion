//! What each type is in Databricks. Each has a file of its own, as in `n6k_fusion_common::types`.

mod binary;
mod boolean;
mod date;
mod decimal;
mod describe;
mod float;
mod int;
mod text;
mod timestamp;
mod timestamp_tz;

use arrow::datatypes::TimeUnit;
use n6k_fusion_common::types::{Decimal, Float, Int, Type};

pub use describe::{COLUMNS, Column, Described, TABLES, Tables, described, served};

trait InDatabricks {
    /// The type a column is served as, if it is this one. `named` is as `full_data_type` has it, such as `decimal(9,2)`.
    fn from_databricks(named: &str) -> Option<Type>
    where
        Self: Sized;

    fn cast_as(&self) -> Option<String>;
}

const FROM_DATABRICKS: &[fn(&str) -> Option<Type>] = &[
    boolean::Boolean::from_databricks,
    Int::from_databricks,
    Float::from_databricks,
    Decimal::from_databricks,
    text::Text::from_databricks,
    binary::Binary::from_databricks,
    date::Date::from_databricks,
    TimeUnit::from_databricks,
    timestamp_tz::TimestampTz::from_databricks,
];

/// `None` if it is of a type that is not supported.
fn of_databricks(named: &str) -> Option<Type> {
    FROM_DATABRICKS.iter().find_map(|from| from(named))
}

/// What Databricks calls it; `None` if it does not hold its values as they are.
pub fn cast_as(of: &Type) -> Option<String> {
    let of: &dyn InDatabricks = match of {
        Type::Boolean => &boolean::Boolean,
        Type::Int(int) => int,
        Type::Float(float) => float,
        Type::Decimal(size) => size,
        Type::Text => &text::Text,
        Type::Binary => &binary::Binary,
        Type::Date => &date::Date,
        Type::Timestamp(unit) => unit,
        Type::TimestampTz => &timestamp_tz::TimestampTz,
        _ => return None,
    };
    of.cast_as()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn types_are_read_by_their_whole_names() {
        for (named, expected) in [
            ("tinyint", "TINYINT"),
            ("bigint", "BIGINT"),
            ("float", "FLOAT"),
            ("decimal(20,4)", "DECIMAL(20,4)"),
            ("varchar(10)", "VARCHAR"),
            ("char(5)", "VARCHAR"),
            ("string collate UTF8_LCASE", "VARCHAR"),
            ("timestamp", "TIMESTAMP WITH TIME ZONE"),
            ("timestamp_ntz", "TIMESTAMP"),
        ] {
            assert_eq!(of_databricks(named).map(|of| of.to_string()).as_deref(), Some(expected), "{named}");
        }
        for named in ["array<int>", "map<string,int>", "struct<a:int>", "variant", "interval day", "array<string>"] {
            assert_eq!(of_databricks(named), None, "{named}");
        }
    }
}
