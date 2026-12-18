use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, strict};
use super::{Type, TypeError};

/// Well-known binary, as GeoArrow labels it.
pub(super) struct Geometry;

const EXTENSION: &str = "geoarrow.wkb";

impl Definition for Geometry {
    fn from_arrow(_held: &DataType) -> Option<Result<Type, TypeError>> {
        None
    }

    fn from_extension(name: &str, _: Option<&str>, held: &DataType) -> Option<Type> {
        let binary = matches!(held, DataType::Binary | DataType::LargeBinary | DataType::BinaryView);
        (name == EXTENSION && binary).then_some(Type::Geometry)
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("GEOMETRY").then_some(Type::Geometry)
    }

    fn arrow(&self) -> DataType {
        DataType::Binary
    }

    fn name(&self) -> String {
        "GEOMETRY".to_owned()
    }

    fn extension(&self) -> Option<&'static str> {
        Some(EXTENSION)
    }

    /// Of no coordinate system.
    fn extension_metadata(&self) -> Option<String> {
        Some("{}".to_owned())
    }

    /// Databases do not order shapes by their bytes.
    fn is_comparable(&self) -> bool {
        false
    }

    fn takes(&self, _from: &Type) -> bool {
        false
    }

    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        match values.data_type() {
            DataType::Binary => Some(Arc::clone(values)),
            _ => strict(values, &DataType::Binary),
        }
    }

    fn fitted(&self, _from: &Type, _values: &ArrayRef) -> Option<ArrayRef> {
        None
    }
}
