use n6k_fusion_common::types::Type;

use super::InDatabricks;

pub(super) struct Date;

impl InDatabricks for Date {
    fn from_databricks(named: &str) -> Option<Type> {
        (named == "date").then_some(Type::Date)
    }

    fn cast_as(&self) -> Option<String> {
        Some("DATE".to_owned())
    }
}
