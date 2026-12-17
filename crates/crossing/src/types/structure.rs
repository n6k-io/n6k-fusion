use n6k_fusion_core::types::{Fields, Type};
use serde_json::Value as Json;

use super::{InPlan, named, to_client};

impl InPlan for Fields {
    /// Substrait's own has no names for its fields.
    fn said(&self) -> Json {
        named(&Type::Struct(self.clone()).to_string())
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
