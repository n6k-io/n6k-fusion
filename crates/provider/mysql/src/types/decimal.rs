use n6k_fusion_core::types::{Decimal, Type};

use super::{Declared, InMySql};

impl InMySql for Decimal {
    fn from_mysql(column: &Declared<'_>) -> Option<Type> {
        let (precision, scale) = (column.precision?, column.scale?);
        (column.data_type == "decimal").then(|| format!("DECIMAL({precision},{scale})").parse().ok())?
    }

    fn cast_as(&self) -> Option<String> {
        Some(Type::Decimal(*self).to_string())
    }

    fn literal_as_is(&self) -> bool {
        true
    }
}
