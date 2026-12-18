use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, TimeUnit};

use super::definition::{Definition, exact, shown};
use super::{Type, TypeError, moments};

impl Definition for TimeUnit {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        match held {
            DataType::Timestamp(unit, None) => Some(Ok(Type::Timestamp(*unit))),
            _ => None,
        }
    }

    fn from_name(name: &str) -> Option<Type> {
        Some(Type::Timestamp(match name.to_ascii_uppercase().as_str() {
            "TIMESTAMP_S" => Self::Second,
            "TIMESTAMP_MS" => Self::Millisecond,
            "TIMESTAMP" => Self::Microsecond,
            "TIMESTAMP_NS" => Self::Nanosecond,
            _ => return None,
        }))
    }

    fn arrow(&self) -> DataType {
        DataType::Timestamp(*self, None)
    }

    fn name(&self) -> String {
        let name = match self {
            Self::Second => "TIMESTAMP_S",
            Self::Millisecond => "TIMESTAMP_MS",
            Self::Microsecond => "TIMESTAMP",
            Self::Nanosecond => "TIMESTAMP_NS",
        };
        name.to_owned()
    }

    fn takes(&self, from: &Type) -> bool {
        *from != Type::TimestampTz && can_cast_types(&from.storage(), &self.arrow())
    }

    fn takes_constant(&self, of: &Type) -> bool {
        matches!(of, Type::Text | Type::Date | Type::Timestamp(_))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let digits = match self {
            Self::Second => 0,
            Self::Millisecond => 3,
            Self::Microsecond => 6,
            Self::Nanosecond => 9,
        };
        // One with an offset would be moved to UTC.
        let has_no_offset = |text: &str| moments::clock(text).chars().all(|c| matches!(c, '0'..='9' | ':' | '.'));
        let holds = |text: &str| has_no_offset(text) && moments::digits(text) <= digits;
        match from {
            Type::Text => moments::from_text(values, &self.arrow(), holds),
            _ => exact(values, &self.arrow(), values.data_type()),
        }
    }

    fn common(&self, other: &Type) -> Option<Type> {
        moments::common(&Type::Timestamp(*self), other)
    }

    /// One may be out of a finer one's range.
    fn widens_to(&self, _wider: &Type) -> bool {
        false
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        Some(shown(value)?.replace('T', " "))
    }
}
