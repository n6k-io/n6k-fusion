use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, UInt32Array, make_array};
use datafusion::arrow::datatypes::DataType;
use n6k_fusion_core::types::{Labels, Type};
use tokio_postgres::types::{Kind, Type as PgType};

use super::codec::{CodecResult, Items};
use super::{Base, Decoded, InPostgres};

/// Read as it is, which Postgres compares and sorts by its labels' order, as DuckDB does. Its labels are sent where it
/// is written, which Postgres casts to the column's type.
impl InPostgres for Labels {
    fn from_labels(labels: &[String]) -> Option<Base> {
        let of = Type::Enum(Labels::new(labels.to_vec())?);
        Some(Base { of, cast: None, name: None })
    }

    /// Postgres names each by its label, of those `sent` has in their order.
    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let Kind::Enum(labels) = sent.kind() else {
            return None;
        };
        let place = |raw: &[u8]| {
            let place = labels.iter().position(|label| label.as_bytes() == raw);
            place.and_then(|place| u32::try_from(place).ok()).ok_or_else(|| format!("{sent} has no such label"))
        };
        let places = values.iter().map(|v| v.map(place).transpose()).collect::<CodecResult<UInt32Array>>();
        Some(places.map(|places| Arc::new(places) as ArrayRef))
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Enum(self.clone()))
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let texts = labels(self, values)?;
        let texts: Vec<Option<String>> = texts.as_string::<i32>().iter().map(|t| t.map(str::to_owned)).collect();
        Ok(Items::new((PgType::TEXT_ARRAY, PgType::TEXT), texts.into_iter(), |v| Ok(v.into_bytes())))
    }

    /// DataFusion would write its place.
    fn constant_as_text(&self, value: &dyn Array) -> CodecResult<Option<String>> {
        Ok(Some(labels(self, value)?.as_string::<i32>().value(0).to_owned()))
    }
}

fn labels(of: &Labels, values: &dyn Array) -> CodecResult<ArrayRef> {
    let values = make_array(values.to_data());
    Type::Text.fit_from(&Type::Enum(of.clone()), &values).map_err(|e| e.to_string())
}
