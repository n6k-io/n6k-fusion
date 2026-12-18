use datafusion::arrow::array::{ArrayRef, AsArray};
use n6k_fusion_core::types::{Map, Type, TypeError};
use serde_json::Value as Json;

use super::{InPlan, named, on_wire, sent, to_client};

/// Its keys' and values'.
impl InPlan for Map {
    /// The client says it by name.
    fn said(&self) -> Json {
        named(&Type::Map(self.clone()).to_string())
    }

    fn sent(&self, values: &ArrayRef) -> Result<(), TypeError> {
        let maps = values.as_map();
        sent(&self.key, maps.keys())?;
        sent(&self.value, maps.values())
    }

    fn to_client(&self) -> Option<Type> {
        let (key, value) = (to_client(&self.key), to_client(&self.value));
        (key.is_some() || value.is_some()).then(|| {
            Type::Map(Map::new(
                key.unwrap_or_else(|| (*self.key).clone()),
                value.unwrap_or_else(|| (*self.value).clone()),
            ))
        })
    }

    fn on_wire(&self) -> Option<Type> {
        let (key, value) = (on_wire(&self.key), on_wire(&self.value));
        (key.is_some() || value.is_some()).then(|| {
            Type::Map(Map::new(
                key.unwrap_or_else(|| (*self.key).clone()),
                value.unwrap_or_else(|| (*self.value).clone()),
            ))
        })
    }
}
