//! A remote table's columns: what the remote has them as, and what they are served as.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use n6k_fusion_common::types::{self, Type, TypeError, UNSUPPORTED};
use n6k_fusion_common::wire::types::{named, of_duckdb_type};
use n6k_fusion_protocol::substrait::proto;
use serde_json::Value as Json;

pub struct Column {
    pub name: String,
    pub data_type: Type,
    /// In a plan, exactly as the remote has it: it refuses a read that names another.
    pub remote: proto::Type,
    /// What its own type is called, if that is not supported: it is then read as text.
    pub unsupported: Option<String>,
}

/// A type of the remote's own, called `name` there.
fn of_remote(name: &str) -> proto::Type {
    serde_json::from_value(named(name)).expect("it is a type")
}

/// As they are served.
pub fn served(columns: &[Column]) -> types::Columns {
    let column = |c: &Column| match &c.unsupported {
        Some(named) => types::Column::read_at_source(&c.name, named, true),
        None => types::Column::new(&c.name, c.data_type.clone(), true),
    };
    types::Columns::new(columns.iter().map(column).collect())
}

/// What DuckDB calls a type that Arrow has none for.
fn opaque(metadata: &str) -> Option<String> {
    let metadata: Json = serde_json::from_str(metadata).ok()?;
    let name = metadata.get("type_name")?.as_str().filter(|_| metadata["vendor_name"] == "DuckDB")?;
    Some(if name == "time_tz" { "TIME WITH TIME ZONE".to_owned() } else { name.to_uppercase() })
}

/// What the remote calls a type of its own that holds others: DuckDB's name, built of those of the types it holds.
fn remote_name(field: &Field) -> Option<String> {
    if let Ok(of) = Type::try_from(field) {
        return Some(of.to_string());
    }
    if let Some(name) = field.extension_type_name() {
        return (name == "arrow.parquet.variant").then(|| "VARIANT".to_owned());
    }
    Some(match field.data_type() {
        DataType::Map(entries, _) => {
            let DataType::Struct(parts) = entries.data_type() else { return None };
            let [key, value] = &parts[..] else { return None };
            format!("MAP({}, {})", remote_name(key)?, remote_name(value)?)
        }
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            format!("{}[]", remote_name(item)?)
        }
        DataType::Struct(fields) => {
            let field = |f: &Arc<Field>| Some(format!("\"{}\" {}", f.name().replace('"', "\"\""), remote_name(f)?));
            format!("STRUCT({})", fields.iter().map(field).collect::<Option<Vec<_>>>()?.join(", "))
        }
        _ => return None,
    })
}

impl Column {
    pub fn of(field: &Field) -> Result<Self, TypeError> {
        let metadata = field.extension_type_metadata().unwrap_or_default();
        let name = field.name().clone();
        let as_text = |name, remote, called: &str| {
            Ok(Self { name, data_type: Type::Text, remote, unsupported: Some(called.to_owned()) })
        };
        if let Ok(data_type) = Type::try_from(field) {
            return Ok(Self { name, remote: types::to_substrait(&data_type), data_type, unsupported: None });
        }
        match field.extension_type_name() {
            Some("arrow.opaque") => {
                if let Some(called) = opaque(metadata) {
                    return as_text(name, of_remote(&called), &called);
                }
            }
            Some("n6k.duckdb_type") if metadata == UNSUPPORTED => {
                return as_text(name, types::to_substrait(&Type::Text), "n6k_unsupported");
            }
            Some("n6k.duckdb_type") => {
                if let Some(data_type) = of_duckdb_type(metadata) {
                    return Ok(Self { name, remote: types::to_substrait(&data_type), data_type, unsupported: None });
                }
            }
            _ => {}
        }
        match remote_name(field) {
            Some(called) => as_text(name, of_remote(&called), &called),
            None => Err(Type::try_from(field).expect_err("it is not supported")),
        }
    }
}
