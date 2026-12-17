use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, exact, shown};
use super::{Type, TypeError, numbers};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Decimal {
    precision: u8,
    scale: u8,
}

impl Decimal {
    /// Of one whose size is not said: 29 digits before the point, and 9 after.
    pub const DEFAULT: Self = Self { precision: 38, scale: 9 };

    /// The widest whole number.
    pub const WHOLE: Self = Self { precision: 38, scale: 0 };

    /// `None` for a size that Arrow's 128 bits cannot hold.
    pub fn new(precision: u8, scale: u8) -> Option<Self> {
        ((1..=38).contains(&precision) && scale <= precision).then_some(Self { precision, scale })
    }

    pub fn precision(self) -> u8 {
        self.precision
    }

    pub fn scale(self) -> u8 {
        self.scale
    }
}

/// Of all that a `DECIMAL(38, s)` holds, whatever `s` is.
const FINEST: DataType = DataType::Decimal256(76, 38);

impl Definition for Decimal {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        let DataType::Decimal128(precision, scale) = held else {
            return None;
        };
        let size = u8::try_from(*scale).ok().and_then(|scale| Self::new(*precision, scale));
        Some(size.map(Type::Decimal).ok_or_else(|| TypeError::Unsupported(held.to_string())))
    }

    fn from_name(name: &str) -> Option<Type> {
        let size = match name.to_ascii_uppercase().as_str() {
            "DECIMAL" => Self::DEFAULT,
            // Arrow has no whole number of 128 bits. One of more digits does not fit, and is an error.
            "HUGEINT" => Self::WHOLE,
            other => sized(other)?,
        };
        Some(Type::Decimal(size))
    }

    fn arrow(&self) -> DataType {
        DataType::Decimal128(self.precision, self.scale as i8)
    }

    fn name(&self) -> String {
        format!("DECIMAL({},{})", self.precision, self.scale)
    }

    fn takes_constant(&self, of: &Type) -> bool {
        numbers::takes_constant(of)
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        // As text, 1.5 and 1.50 are not the same.
        let seen_as = if *from == Type::Text { &FINEST } else { values.data_type() };
        exact(values, &self.arrow(), seen_as)
    }

    fn common(&self, other: &Type) -> Option<Type> {
        numbers::common(&Type::Decimal(*self), other)
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }
}

fn sized(name: &str) -> Option<Decimal> {
    let size = name.strip_prefix("DECIMAL")?.trim_start().strip_prefix('(')?.strip_suffix(')')?;
    let (precision, scale) = size.split_once(',').unwrap_or((size, "0"));
    Decimal::new(precision.trim().parse().ok()?, scale.trim().parse().ok()?)
}
