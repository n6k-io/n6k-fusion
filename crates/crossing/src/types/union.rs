use datafusion::arrow::array::{ArrayRef, AsArray};
use n6k_fusion_core::types::{Members, Type, TypeError};
use serde_json::Value as Json;

use super::{InPlan, named, on_wire, sent, to_client};

/// Its members'.
impl InPlan for Members {
    /// The client says it by name.
    fn said(&self) -> Json {
        named(&Type::Union(self.clone()).to_string())
    }

    fn sent(&self, values: &ArrayRef) -> Result<(), TypeError> {
        let unions = values.as_union();
        self.0.iter().zip(0..).try_for_each(|((_, of), id)| sent(of, unions.child(id)))
    }

    fn to_client(&self) -> Option<Type> {
        members(self, to_client)
    }

    fn on_wire(&self) -> Option<Type> {
        members(self, on_wire)
    }
}

fn members(of: &Members, made: fn(&Type) -> Option<Type>) -> Option<Type> {
    let others: Vec<_> = of.0.iter().map(|(_, of)| made(of)).collect();
    others.iter().any(Option::is_some).then(|| {
        let members =
            of.0.iter().zip(others).map(|((name, own), other)| (name.clone(), other.unwrap_or_else(|| own.clone())));
        Type::Union(Members::new(members.collect()).expect("the names it had"))
    })
}
