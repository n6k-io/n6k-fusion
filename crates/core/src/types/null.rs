use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::Definition;
use super::{Type, TypeError};

pub(super) struct Null;

impl Definition for Null {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        (*held == DataType::Null).then_some(Ok(Type::Null))
    }

    fn from_name(name: &str) -> Option<Type> {
        ["\"NULL\"", "NULL"].iter().any(|own| name.eq_ignore_ascii_case(own)).then_some(Type::Null)
    }

    fn arrow(&self) -> DataType {
        DataType::Null
    }

    fn name(&self) -> String {
        "\"NULL\"".to_owned()
    }

    fn takes(&self, _from: &Type) -> bool {
        false
    }

    fn takes_constant(&self, _of: &Type) -> bool {
        false
    }

    fn fitted(&self, _from: &Type, _values: &ArrayRef) -> Option<ArrayRef> {
        None
    }
}
