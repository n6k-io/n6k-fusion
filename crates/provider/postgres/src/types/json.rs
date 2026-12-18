use datafusion::arrow::array::{Array, AsArray};
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items};
use super::{Base, InPostgres};

/// Read as its text, which Postgres then compares as DuckDB does. Its text is cast to the column's type where it is
/// written.
pub(super) struct Json;

impl InPostgres for Json {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        matches!(base, "json" | "jsonb").then_some(Base { of: Type::Json, cast: Some("text"), name: None })
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Json)
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let of = (PgType::TEXT_ARRAY, PgType::TEXT);
        Ok(Items::new(of, values.as_string::<i32>().iter(), |v| Ok(v.as_bytes().to_vec())))
    }
}
