use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, strict};
use super::{Type, TypeError};

pub(super) struct Binary;

impl Definition for Binary {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        let is = matches!(
            held,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)
        );
        is.then_some(Ok(Type::Binary))
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("BLOB").then_some(Type::Binary)
    }

    fn arrow(&self) -> DataType {
        DataType::Binary
    }

    fn name(&self) -> String {
        "BLOB".to_owned()
    }

    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        match values.data_type() {
            DataType::FixedSizeBinary(_) => strict(values, &DataType::Binary),
            _ => Some(Arc::clone(values)),
        }
    }
}
