use datafusion::arrow::array::{ArrayRef, AsArray};
use n6k_fusion_core::types::{Fields, Type, TypeError};
use serde_json::Value as Json;

use super::{InPlan, body, named, on_wire, sent, to_client};

impl InPlan for Fields {
    /// Substrait's own has no names for its fields.
    fn said(&self) -> Json {
        named(&Type::Struct(self.clone()).to_string())
    }

    fn sent(&self, values: &ArrayRef) -> Result<(), TypeError> {
        self.iter().zip(values.as_struct().columns()).try_for_each(|((_, of), values)| sent(of, values))
    }

    fn on_wire(&self) -> Option<Type> {
        let fields: Vec<_> = self.iter().map(|(name, of)| (name, of, on_wire(of))).collect();
        fields.iter().any(|(_, _, other)| other.is_some()).then(|| {
            let called =
                |(name, of, other): (&String, &Type, Option<Type>)| (name.clone(), other.unwrap_or_else(|| of.clone()));
            Type::Struct(fields.into_iter().map(called).collect())
        })
    }

    fn to_client(&self) -> Option<Type> {
        let fields: Vec<_> = self.iter().map(|(name, of)| (name, of, to_client(of))).collect();
        fields.iter().any(|(_, _, other)| other.is_some()).then(|| {
            let called =
                |(name, of, other): (&String, &Type, Option<Type>)| (name.clone(), other.unwrap_or_else(|| of.clone()));
            Type::Struct(fields.into_iter().map(called).collect())
        })
    }
}

/// With names, it is a table's columns.
pub(super) fn unread(node: &Json) -> Option<Result<Type, TypeError>> {
    body(node, "struct")
        .filter(|_| node.get("names").is_none())
        .map(|_| Err(TypeError::Unsupported("a STRUCT without names".to_owned())))
}
