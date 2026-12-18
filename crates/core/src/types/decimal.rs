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

    /// The most digits Arrow's 128 bits, and DuckDB's own, hold.
    pub const DUCKDB: u8 = 38;

    /// The most Arrow's 256 bits hold.
    const MOST: u8 = 76;

    /// `None` for a size that Arrow's 256 bits cannot hold.
    pub fn new(precision: u8, scale: u8) -> Option<Self> {
        ((1..=Self::MOST).contains(&precision) && scale <= precision).then_some(Self { precision, scale })
    }

    pub fn precision(self) -> u8 {
        self.precision
    }

    pub fn scale(self) -> u8 {
        self.scale
    }

    /// Of all a text may say of one of this size: as many digits after the point as there is room for.
    fn finest(self) -> DataType {
        DataType::Decimal256(Self::MOST, (Self::MOST - (self.precision - self.scale)) as i8)
    }
}

impl Definition for Decimal {
    /// Of any width, by its own size.
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        let (DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale)) = held
        else {
            return None;
        };
        let size = u8::try_from(*scale).ok().and_then(|scale| Self::new(*precision, scale));
        Some(size.map(Type::Decimal).ok_or_else(|| TypeError::Unsupported(held.to_string())))
    }

    fn from_name(name: &str) -> Option<Type> {
        let size = match name.to_ascii_uppercase().as_str() {
            "DECIMAL" => Self::DEFAULT,
            other => sized(other)?,
        };
        Some(Type::Decimal(size))
    }

    fn arrow(&self) -> DataType {
        if self.precision <= Self::DUCKDB {
            DataType::Decimal128(self.precision, self.scale as i8)
        } else {
            DataType::Decimal256(self.precision, self.scale as i8)
        }
    }

    fn name(&self) -> String {
        format!("DECIMAL({},{})", self.precision, self.scale)
    }

    fn takes_constant(&self, of: &Type) -> bool {
        numbers::takes_constant(of)
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        // As text, 1.5 and 1.50 are not the same.
        let seen_as = if *from == Type::Text { &self.finest() } else { values.data_type() };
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
