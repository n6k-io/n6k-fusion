use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, TimeUnit};

use super::definition::{Definition, exact, shown};
use super::{Type, TypeError, moments};

pub(super) struct Time;

impl Definition for Time {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        matches!(held, DataType::Time32(_) | DataType::Time64(_)).then_some(Ok(Type::Time))
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("TIME").then_some(Type::Time)
    }

    fn arrow(&self) -> DataType {
        DataType::Time64(TimeUnit::Microsecond)
    }

    fn name(&self) -> String {
        "TIME".to_owned()
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match from {
            Type::Text => moments::from_text(values, &self.arrow(), |text| moments::digits(text) <= 6),
            _ => exact(values, &self.arrow(), values.data_type()),
        }
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }
}
