use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, shown, strict};
use super::{Type, TypeError};

pub(super) struct Boolean;

impl Definition for Boolean {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        (*held == DataType::Boolean).then_some(Ok(Type::Boolean))
    }

    fn from_extension(name: &str, _: Option<&str>, held: &DataType) -> Option<Type> {
        (name == "arrow.bool8" && *held == DataType::Int8).then_some(Type::Boolean)
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("BOOLEAN").then_some(Type::Boolean)
    }

    fn arrow(&self) -> DataType {
        DataType::Boolean
    }

    fn name(&self) -> String {
        "BOOLEAN".to_owned()
    }

    /// `arrow.bool8`: any number but 0 is true.
    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        strict(values, &DataType::Boolean)
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }
}
