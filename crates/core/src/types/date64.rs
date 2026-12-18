use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, exact};
use super::{Type, TypeError, moments};

/// A day, in milliseconds.
pub(super) struct Date64;

impl Definition for Date64 {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        (*held == DataType::Date64).then_some(Ok(Type::Date64))
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("DATE64").then_some(Type::Date64)
    }

    fn arrow(&self) -> DataType {
        DataType::Date64
    }

    fn name(&self) -> String {
        "DATE64".to_owned()
    }

    fn takes_constant(&self, of: &Type) -> bool {
        matches!(of, Type::Text | Type::Date | Type::Timestamp(_))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let is_midnight = |text: &str| moments::clock(text).chars().all(|c| matches!(c, '0' | ':' | '.'));
        match from {
            Type::Text => moments::from_text(values, &self.arrow(), is_midnight),
            _ => exact(values, &self.arrow(), values.data_type()),
        }
    }

    fn common(&self, other: &Type) -> Option<Type> {
        moments::common(&Type::Date64, other)
    }

    /// One may be out of a timestamp's range.
    fn widens_to(&self, _wider: &Type) -> bool {
        false
    }
}
