use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, strict};
use super::{Type, TypeError};

pub(super) struct Text;

impl Definition for Text {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        matches!(held, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View).then_some(Ok(Type::Text))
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

    fn fitted(&self, _from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        strict(values, &DataType::Utf8)
    }
}
