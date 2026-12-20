//! Crossing's own relations, as a plan says them, for whoever reads one and whoever writes one. What an expression and a
//! type are there, `E` and `T`, is theirs to choose. A key of two words may be read spelled either way, as in protobuf's
//! JSON.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value as Json, json};

pub const CROSSING: &str = "type.googleapis.com/crossing.";

pub trait Relation: Serialize {
    const NAME: &str;

    /// Its `detail`.
    fn detail(&self) -> Json {
        let mut detail = serde_json::to_value(self).expect("every key is text");
        detail["@type"] = format!("{CROSSING}{}", Self::NAME).into();
        detail
    }

    /// The relation it is over `input`.
    fn over(&self, input: Json) -> Json {
        json!({ "extensionSingle": { "input": input, "detail": self.detail() } })
    }

    fn leaf(&self) -> Json {
        json!({ "extensionLeaf": { "detail": self.detail() } })
    }
}

/// What the other side runs as one pipeline.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Slice {
    pub id: i64,
    pub ordered: bool,
}

impl Relation for Slice {
    const NAME: &str = "Slice";
}

/// Rows that are sent to the other side.
#[derive(Serialize, Deserialize)]
pub struct Seam<T> {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub ordered: bool,
    #[serde(default = "Vec::new")]
    pub types: Vec<T>,
}

impl<T: Serialize> Relation for Seam<T> {
    const NAME: &str = "Seam";
}

/// The rows of a `read` that a grant lets be seen. Nothing over it runs on a row it drops.
#[derive(Serialize, Deserialize)]
pub struct Granted<E> {
    /// Over the read's columns.
    pub condition: E,
}

impl<E: Serialize> Relation for Granted<E> {
    const NAME: &str = "Granted";
}

/// Its expressions are over the columns of its table, then its source's.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Write<E, T> {
    /// `None` for the link's own.
    #[serde(default, with = "empty_is_none")]
    pub catalog: Option<String>,
    #[serde(default = "main")]
    pub schema: String,
    #[serde(default)]
    pub table: String,
    #[serde(default)]
    pub verb: Verb,
    #[serde(default)]
    pub merge: bool,
    #[serde(default, alias = "on_conflict")]
    pub on_conflict: i64,
    #[serde(default, alias = "target_columns")]
    pub target_columns: Vec<String>,
    #[serde(default, alias = "source_width")]
    pub source_width: usize,
    #[serde(default = "Option::default", skip_serializing_if = "Option::is_none")]
    pub condition: Option<E>,
    #[serde(default, alias = "set_columns")]
    pub set_columns: Vec<String>,
    #[serde(default = "Vec::new")]
    pub values: Vec<E>,
    #[serde(default)]
    pub returning: Vec<String>,
    #[serde(default = "Vec::new", alias = "returning_types")]
    pub returning_types: Vec<T>,
    #[serde(default = "Vec::new")]
    pub actions: Vec<Clause<E>>,
}

impl<E: Serialize, T: Serialize> Relation for Write<E, T> {
    const NAME: &str = "Write";
}

impl<E, T> Write<E, T> {
    /// Its table, as it names it.
    pub fn named(&self) -> (Option<String>, String, String) {
        (self.catalog.clone(), self.schema.clone(), self.table.clone())
    }

    pub fn returning(&self) -> bool {
        !self.returning.is_empty()
    }

    /// For the log.
    pub fn verb(&self) -> &'static str {
        match self.verb {
            _ if self.merge => "merge",
            Verb::Insert => "insert",
            Verb::Update => "update",
            Verb::Delete => "delete",
            Verb::Create => "create",
        }
    }
}

fn main() -> String {
    "main".to_owned()
}

mod empty_is_none {
    use super::*;

    pub fn deserialize<'de, D: Deserializer<'de>>(name: D) -> Result<Option<String>, D::Error> {
        String::deserialize(name).map(|name| (!name.is_empty()).then_some(name))
    }

    pub fn serialize<S: Serializer>(name: &Option<String>, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(name.as_deref().unwrap_or_default())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "i64", into = "i64")]
pub enum Verb {
    #[default]
    Create,
    Insert,
    Update,
    Delete,
}

impl TryFrom<i64> for Verb {
    type Error = String;

    fn try_from(number: i64) -> Result<Self, String> {
        match number {
            0 => Ok(Self::Create),
            1 => Ok(Self::Insert),
            2 => Ok(Self::Update),
            3 => Ok(Self::Delete),
            _ => Err(format!("{number} is no verb")),
        }
    }
}

impl From<Verb> for i64 {
    fn from(verb: Verb) -> Self {
        verb as Self
    }
}

/// Of a MERGE.
#[derive(Serialize, Deserialize)]
pub struct Clause<E> {
    pub when: ClauseWhen,
    #[serde(rename = "type")]
    pub then: ClauseThen,
    #[serde(default = "Option::default", skip_serializing_if = "Option::is_none")]
    pub condition: Option<E>,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default = "Vec::new")]
    pub values: Vec<E>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub enum ClauseWhen {
    #[serde(rename = "WHEN_MATCHED")]
    Matched,
    #[serde(rename = "WHEN_NOT_MATCHED_BY_TARGET")]
    NotMatchedByTarget,
    #[serde(rename = "WHEN_NOT_MATCHED_BY_SOURCE")]
    NotMatchedBySource,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum ClauseThen {
    #[serde(rename = "MERGE_UPDATE")]
    Update,
    #[serde(rename = "MERGE_DELETE")]
    Delete,
    #[serde(rename = "MERGE_INSERT")]
    Insert,
    #[serde(rename = "MERGE_DO_NOTHING")]
    Nothing,
    #[serde(other)]
    Other,
}
