use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Float16Type, Float32Type, Float64Type};

use super::definition::{Definition, exact, shown, strict};
use super::{Type, TypeError, numbers};

/// In the order of their size.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Float {
    F16,
    F32,
    F64,
}

impl Definition for Float {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        match held {
            DataType::Float16 => Some(Ok(Type::Float(Self::F16))),
            DataType::Float32 => Some(Ok(Type::Float(Self::F32))),
            DataType::Float64 => Some(Ok(Type::Float(Self::F64))),
            _ => None,
        }
    }

    fn from_name(name: &str) -> Option<Type> {
        match name.to_ascii_uppercase().as_str() {
            "FLOAT16" | "HALFFLOAT" => Some(Type::Float(Self::F16)),
            "FLOAT" => Some(Type::Float(Self::F32)),
            "DOUBLE" => Some(Type::Float(Self::F64)),
            _ => None,
        }
    }

    fn arrow(&self) -> DataType {
        match self {
            Self::F16 => DataType::Float16,
            Self::F32 => DataType::Float32,
            Self::F64 => DataType::Float64,
        }
    }

    fn name(&self) -> String {
        match self {
            Self::F16 => "FLOAT16".to_owned(),
            Self::F32 => "FLOAT".to_owned(),
            Self::F64 => "DOUBLE".to_owned(),
        }
    }

    fn takes_constant(&self, of: &Type) -> bool {
        numbers::takes_constant(of)
    }

    /// The nearest there is to a text or another float, but none is infinite that was not.
    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let were_infinite = match from {
            Type::Text => says_infinity(values)?,
            Type::Float(_) => infinite(values)?,
            _ => return exact(values, &self.arrow(), values.data_type()),
        };
        let made = strict(values, &self.arrow())?;
        (infinite(&made)? == were_infinite).then_some(made)
    }

    fn common(&self, other: &Type) -> Option<Type> {
        numbers::common(&Type::Float(*self), other)
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }

    fn rounds(&self) -> bool {
        true
    }
}

/// Which values are.
fn infinite(floats: &ArrayRef) -> Option<Vec<bool>> {
    Some(match floats.data_type() {
        DataType::Float16 => {
            floats.as_primitive::<Float16Type>().iter().map(|v| v.is_some_and(|v| v.is_infinite())).collect()
        }
        DataType::Float32 => {
            floats.as_primitive::<Float32Type>().iter().map(|v| v.is_some_and(f32::is_infinite)).collect()
        }
        DataType::Float64 => {
            floats.as_primitive::<Float64Type>().iter().map(|v| v.is_some_and(f64::is_infinite)).collect()
        }
        _ => return None,
    })
}

fn says_infinity(texts: &ArrayRef) -> Option<Vec<bool>> {
    let says = |text: Option<&str>| text.is_some_and(|text| text.to_ascii_lowercase().contains("inf"));
    Some(strict(texts, &DataType::Utf8)?.as_string::<i32>().iter().map(says).collect())
}
