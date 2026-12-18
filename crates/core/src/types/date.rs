use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, exact, shown};
use super::{Type, TypeError, moments};

pub(super) struct Date;

impl Definition for Date {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        (*held == DataType::Date32).then_some(Ok(Type::Date))
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("DATE").then_some(Type::Date)
    }

    fn arrow(&self) -> DataType {
        DataType::Date32
    }

    fn name(&self) -> String {
        "DATE".to_owned()
    }

    fn takes_constant(&self, of: &Type) -> bool {
        matches!(of, Type::Text | Type::Timestamp(_))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let is_midnight = |text: &str| moments::clock(text).chars().all(|c| matches!(c, '0' | ':' | '.'));
        match from {
            Type::Text => moments::from_text(values, &self.arrow(), is_midnight),
            _ => exact(values, &self.arrow(), values.data_type()),
        }
    }

    fn common(&self, other: &Type) -> Option<Type> {
        moments::common(&Type::Date, other)
    }

    /// One may be out of a timestamp's range.
    fn widens_to(&self, _wider: &Type) -> bool {
        false
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }
}
