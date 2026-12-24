use n6k_fusion_common::types::{Decimal, Type};

use super::{Declared, InMySql};

impl InMySql for Decimal {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        let (precision, scale) = (column.precision?, column.scale?);
        (column.data_type == "decimal").then(|| format!("DECIMAL({precision},{scale})").parse().ok())?
    }

    fn cast_as(&self) -> Option<String> {
        Some(Type::Decimal(*self).to_string())
    }
}
