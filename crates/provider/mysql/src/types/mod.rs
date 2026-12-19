//! What each type is in MySQL. Each has a file of its own, as in `n6k_fusion_core::types`.

mod binary;
mod boolean;
mod date;
mod decimal;
mod describe;
mod float;
mod int;
mod json;
mod text;
mod timestamp;
mod timestamp_tz;

use datafusion::arrow::datatypes::TimeUnit;
use n6k_fusion_core::types::{Decimal, Float, Int, Type};

pub use describe::{Column, Described, Tables, describe, served};

/// A column as `information_schema.COLUMNS` has it.
struct Declared<'a> {
    data_type: &'a str,
    /// Such as `int unsigned`.
    column_type: &'a str,
    precision: Option<u64>,
    scale: Option<u64>,
}

trait InMySql {
    /// The type a column of MySQL's is served as, if it is this one.
    fn from_mysql(_column: &Declared<'_>) -> Option<Type>
    where
        Self: Sized,
    {
        None
    }

    /// What MySQL's `CAST` calls it.
    fn cast_as(&self) -> Option<String> {
        None
    }

    /// Whether MySQL holds its values as they are.
    fn held(&self) -> bool {
        self.cast_as().is_some()
    }

    /// Whether a constant of it is written as DataFusion writes it; one that is not is its text, cast.
    fn literal_as_is(&self) -> bool {
        false
    }
}

struct Without;

impl InMySql for Without {}

fn in_mysql(of: &Type) -> &dyn InMySql {
    match of {
        Type::Boolean => &boolean::Boolean,
        Type::Int(int) => int,
        Type::Float(float) => float,
        Type::Decimal(size) => size,
        Type::Text => &text::Text,
        Type::Binary => &binary::Binary,
        Type::Date => &date::Date,
        Type::Timestamp(unit) => unit,
        Type::TimestampTz => &timestamp_tz::TimestampTz,
        Type::Json => &json::Json,
        _ => &Without,
    }
}

const FROM_MYSQL: &[fn(&Declared<'_>) -> Option<Type>] = &[
    Int::from_mysql,
    Float::from_mysql,
    Decimal::from_mysql,
    text::Text::from_mysql,
    binary::Binary::from_mysql,
    date::Date::from_mysql,
    TimeUnit::from_mysql,
    timestamp_tz::TimestampTz::from_mysql,
    json::Json::from_mysql,
];

/// What a column of MySQL's is served as; `None` if it is of a type that is not supported.
fn of_mysql(data_type: &str, column_type: &str, precision: Option<u64>, scale: Option<u64>) -> Option<Type> {
    let column = Declared { data_type, column_type, precision, scale };
    FROM_MYSQL.iter().find_map(|from| from(&column))
}

pub fn cast_as(of: &Type) -> Option<String> {
    in_mysql(of).cast_as()
}

pub fn has(of: &Type) -> bool {
    in_mysql(of).held()
}

pub fn literal_as_is(of: &Type) -> bool {
    in_mysql(of).literal_as_is()
}
