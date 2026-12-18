use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, shown};
use super::{Type, TypeError};

pub(super) struct Text;

impl Definition for Text {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        matches!(held, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View).then_some(Ok(Type::Text))
    }

    /// It is held as text, though its own type is not supported (`unsupported`).
    fn from_extension(name: &str, _: Option<&str>, held: &DataType) -> Option<Type> {
        (name == crate::unsupported::LABEL && *held == DataType::Utf8).then_some(Type::Text)
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("VARCHAR").then_some(Type::Text)
    }

    fn arrow(&self) -> DataType {
        DataType::Utf8
    }

    fn name(&self) -> String {
        "VARCHAR".to_owned()
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        from.definition().as_text(values)
    }

    fn takes(&self, from: &Type) -> bool {
        from.definition().as_text(&datafusion::arrow::array::new_empty_array(&from.storage())).is_some()
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }
}
