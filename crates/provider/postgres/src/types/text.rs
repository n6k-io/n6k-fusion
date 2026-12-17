use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

pub(super) struct Text;

impl InPostgres for Text {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        match base {
            "text" | "varchar" => Some(Base::plain(Type::Text, "text")),
            "bpchar" | "name" => Some(Base::AS_TEXT),
            _ => None,
        }
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        match *sent {
            PgType::TEXT | PgType::VARCHAR | PgType::BPCHAR | PgType::NAME | PgType::UNKNOWN => Some(texts(values)),
            PgType::UUID => {
                Some(each(values, |v| Ok(uuid(fixed(v)?))).map(|uuids| Arc::new(StringArray::from(uuids)) as _))
            }
            _ => None,
        }
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Text)
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let of = (PgType::TEXT_ARRAY, PgType::TEXT);
        Ok(Items::new(of, values.as_string::<i32>().iter(), |v| Ok(v.as_bytes().to_vec())))
    }
}

fn texts(values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
    let text = |raw| std::str::from_utf8(raw).map_err(|e| e.to_string());
    let strings = values.iter().map(|v| v.map(text).transpose()).collect::<CodecResult<Vec<_>>>()?;
    Ok(Arc::new(StringArray::from(strings)))
}

fn uuid(bytes: [u8; 16]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}
