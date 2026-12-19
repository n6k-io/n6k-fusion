use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, TimeUnit};

use super::definition::{Definition, exact, shown, strict};
use super::{Type, TypeError, moments};

pub(super) struct TimestampTz;

impl Definition for TimestampTz {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        matches!(held, DataType::Timestamp(_, Some(_))).then_some(Ok(Type::TimestampTz))
    }

    fn from_name(name: &str) -> Option<Type> {
        let is = matches!(name.to_ascii_uppercase().as_str(), "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE");
        is.then_some(Type::TimestampTz)
    }

    fn arrow(&self) -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    }

    fn name(&self) -> String {
        "TIMESTAMP WITH TIME ZONE".to_owned()
    }

    fn takes_constant(&self, of: &Type) -> bool {
        matches!(of, Type::Text | Type::Date | Type::Timestamp(_))
    }

    /// Arrow takes a date from the zone's own clock.
    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        match values.data_type() {
            DataType::Timestamp(unit, Some(_)) => strict(values, &DataType::Timestamp(*unit, Some("UTC".into()))),
            _ => Some(Arc::clone(values)),
        }
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match from {
            Type::Text => moments::from_text(values, &self.arrow(), |text| moments::digits(text) <= 6),
            _ => exact(values, &self.arrow(), values.data_type()),
        }
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        Some(shown(value)?.replace('T', " "))
    }
}
