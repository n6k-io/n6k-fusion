use n6k_fusion_common::types::Type;

use super::InDatabricks;

pub(super) struct Text;

impl InDatabricks for Text {
    fn from_databricks(named: &str) -> Option<Type> {
        let is = named == "string" || ["string collate ", "varchar(", "char("].iter().any(|of| named.starts_with(of));
        is.then_some(Type::Text)
    }

    fn cast_as(&self) -> Option<String> {
        Some("STRING".to_owned())
    }
}
