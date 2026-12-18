use datafusion::arrow::array::{ArrayRef, AsArray};
use n6k_fusion_core::types::{Type, TypeError};
use serde_json::{Value as Json, json};

use super::{InPlan, on_wire, readable, said, sent, substrait, to_client};

/// Its items'.
impl InPlan for Box<Type> {
    fn said(&self) -> Json {
        substrait("list", json!({ "type": said(self) }))
    }

    fn readable(&self) -> Json {
        substrait("list", json!({ "type": readable(self) }))
    }

    fn sent(&self, values: &ArrayRef) -> Result<(), TypeError> {
        sent(self, values.as_list::<i32>().values())
    }

    fn to_client(&self) -> Option<Type> {
        to_client(self).map(|item| Type::List(Self::new(item)))
    }

    fn on_wire(&self) -> Option<Type> {
        on_wire(self).map(|item| Type::List(Self::new(item)))
    }
}
