//! Crossing's own relations, as a plan says them, for whoever reads one and whoever writes one. What an expression and a
//! type are there, `E` and `T`, is theirs to choose. A key of two words may be read spelled either way, as in protobuf's
//! JSON.

use pbjson_types::Any;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value as Json, json};
use substrait::proto::{Expression, SortField, Type};

use crate::provider::Error;

pub const CROSSING: &str = "type.googleapis.com/crossing.";

/// The function option, and capability, of a LIKE's escape character.
pub const COMPAT_ESCAPE: &str = "compat_escape";
/// The `Compat` option of a single join, and capability.
pub const COMPAT_SINGLE_ROWS: &str = "compat_single_rows";

pub trait Relation: Serialize {
    const NAME: &str;

    /// Its `detail`.
    fn detail(&self) -> Json {
        let mut detail = serde_json::to_value(self).expect("every key is text");
        detail["@type"] = format!("{CROSSING}{}", Self::NAME).into();
        detail
    }

    /// Its `detail` in a plan in process: its JSON, as bytes.
    fn any(&self) -> Any {
        let json = serde_json::to_vec(self).expect("every key is text");
        Any { type_url: format!("{CROSSING}{}", Self::NAME), value: json.into() }
    }

    /// The relation it is over `input`.
    fn over(&self, input: Json) -> Json {
        json!({ "extensionSingle": { "input": input, "detail": self.detail() } })
    }

    fn leaf(&self) -> Json {
        json!({ "extensionLeaf": { "detail": self.detail() } })
    }
}

/// The name of the relation `detail` is of, without `crossing.`.
pub fn name_of(detail: &Any) -> Result<&str, Error> {
    let named = detail.type_url.strip_prefix(CROSSING);
    named.ok_or_else(|| Error::refused(format!("the extension relation {:?}", detail.type_url)))
}

/// `detail`, which `name_of` says is an `R`, in a plan in process.
pub fn read<R: Relation + DeserializeOwned>(detail: &Any) -> Result<R, Error> {
    // Its expressions may be as deep as a plan's.
    let mut reading = serde_json::Deserializer::from_slice(&detail.value);
    reading.disable_recursion_limit();
    R::deserialize(&mut reading).map_err(|e| Error::invalid(format!("a {}: {e}", R::NAME)))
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

/// A relation its body may read more than once, as `CteRef`.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub struct MaterializedCte {
    pub cte: u64,
}

impl Relation for MaterializedCte {
    const NAME: &str = "MaterializedCte";
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CteRef {
    pub cte: u64,
}

impl Relation for CteRef {
    const NAME: &str = "CteRef";
}

/// The first row, by `sorts`, of those alike in `targets`.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DistinctOn {
    pub targets: Vec<Expression>,
    pub sorts: Vec<SortField>,
}

impl Relation for DistinctOn {
    const NAME: &str = "DistinctOn";
}

/// The rows of its two inputs side by side, by their places.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PositionalJoin {}

impl Relation for PositionalJoin {
    const NAME: &str = "PositionalJoin";
}

/// Each row of its first input beside the nearest of its second.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AsOfJoin {
    /// As a join's, `JOIN_TYPE_…`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Over the columns of both.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expression: Option<Expression>,
}

impl Relation for AsOfJoin {
    const NAME: &str = "AsOfJoin";
}

/// Some rows of its input.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct Sample {
    /// `Reservoir`, `Bernoulli` or `System`.
    pub method: String,
    pub size: String,
    pub percentage: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
}

impl Relation for Sample {
    const NAME: &str = "Sample";
}

/// Its input has `group_count` columns, then for each aggregate a list, and last a list of names, as long as those: what
/// is at a name's place is the value of that name's column, and `empty` that of a column whose name is not there.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Pivot {
    #[serde(alias = "group_count")]
    pub group_count: usize,
    #[serde(alias = "pivot_values")]
    pub pivot_values: Vec<String>,
    /// Of each aggregate.
    pub empty: Vec<Expression>,
    /// Of each column it gives.
    pub types: Vec<Type>,
}

impl Relation for Pivot {
    const NAME: &str = "Pivot";
}

pub const SERIES: &str = "type.googleapis.com/crossing.Series";

/// Each row of its input once for each whole number from the one in its column `at` to the one in its last column but
/// one, by the step in its last. It gives neither of those: the number is in place of the first. None of the wire's: only
/// fusion writes and runs one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Hash, Serialize, Deserialize)]
pub struct Series {
    pub at: usize,
    /// Whether the last number is given too.
    pub inclusive: bool,
}

impl Relation for Series {
    const NAME: &str = "Series";
}

/// Which reading a relation means, where engines read it differently (IMPLEMENTING.md, Function options).
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Compat {
    pub options: Vec<CompatOption>,
}

impl Relation for Compat {
    const NAME: &str = "Compat";
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CompatOption {
    pub name: String,
    pub preference: Vec<String>,
}

/// The rows of a `read` that a grant lets be seen. Nothing over it runs on a row it drops.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Granted<E> {
    /// Over the read's columns.
    pub condition: E,
}

impl<E: Serialize> Relation for Granted<E> {
    const NAME: &str = "Granted";
}

/// Its expressions are over the columns of its table, then its source's.
#[derive(Clone, Serialize, Deserialize)]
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
#[derive(Clone, Serialize, Deserialize)]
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
