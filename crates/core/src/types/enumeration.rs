use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray, UInt32Array};
use datafusion::arrow::datatypes::{DataType, UInt32Type};

use super::definition::{Definition, strict};
use super::{Type, TypeError};

/// The values an enum may have, in the order it sorts them. Each is held as its place in that order.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Labels(Arc<[String]>);

const EXTENSION: &str = "n6k.enum";

impl Labels {
    /// `None` if there are none, or two are the same.
    pub fn new(labels: Vec<String>) -> Option<Self> {
        let unique = labels.iter().collect::<std::collections::HashSet<_>>().len() == labels.len();
        (unique && !labels.is_empty()).then(|| Self(labels.into()))
    }

    pub fn iter(&self) -> impl Iterator<Item = &String> {
        self.0.iter()
    }

    fn places(&self) -> HashMap<&str, u32> {
        self.0.iter().zip(0..).map(|(label, place)| (label.as_str(), place)).collect()
    }
}

impl Definition for Labels {
    fn from_arrow(_held: &DataType) -> Option<Result<Type, TypeError>> {
        None
    }

    fn from_extension(name: &str, metadata: Option<&str>, held: &DataType) -> Option<Type> {
        if name != EXTENSION || *held != DataType::UInt32 {
            return None;
        }
        let labels = serde_json::from_str::<Vec<String>>(metadata?).ok()?;
        Self::new(labels).map(Type::Enum)
    }

    /// As DuckDB writes it: `ENUM('a', 'b')`.
    fn from_name(name: &str) -> Option<Type> {
        let (kind, rest) = name.split_once('(')?;
        if !kind.trim_end().eq_ignore_ascii_case("ENUM") {
            return None;
        }
        let mut rest = rest.strip_suffix(')')?.trim();
        let mut labels = Vec::new();
        while !rest.is_empty() {
            let (label, after) = quoted(rest)?;
            labels.push(label);
            rest = after.trim_start();
            rest = match rest.strip_prefix(',') {
                Some(after) => after.trim_start(),
                None if rest.is_empty() => rest,
                None => return None,
            };
        }
        Self::new(labels).map(Type::Enum)
    }

    fn arrow(&self) -> DataType {
        DataType::UInt32
    }

    fn name(&self) -> String {
        let labels: Vec<String> = self.0.iter().map(|label| format!("'{}'", label.replace('\'', "''"))).collect();
        format!("ENUM({})", labels.join(", "))
    }

    fn extension(&self) -> Option<&'static str> {
        Some(EXTENSION)
    }

    fn extension_metadata(&self) -> Option<String> {
        serde_json::to_string(&self.0).ok()
    }

    /// By the order of its labels, as DuckDB and Postgres sort them.
    fn is_comparable(&self) -> bool {
        true
    }

    fn takes(&self, from: &Type) -> bool {
        *from == Type::Text
    }

    /// Beside a text, DuckDB compares its label.
    fn takes_constant(&self, _of: &Type) -> bool {
        false
    }

    fn common(&self, other: &Type) -> Option<Type> {
        (*other == Type::Text).then_some(Type::Text)
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        if *from != Type::Text {
            return None;
        }
        let texts = strict(values, &DataType::Utf8)?;
        let places = self.places();
        let made = texts.as_string::<i32>().iter().map(|text| text.map(|text| places.get(text).copied()));
        Some(Arc::new(
            made.map(|place| place.map_or(Some(None), |place| place.map(Some))).collect::<Option<UInt32Array>>()?,
        ))
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        let place = value.as_primitive_opt::<UInt32Type>()?.value(0);
        self.0.get(usize::try_from(place).ok()?).cloned()
    }

    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        let places = values.as_primitive_opt::<UInt32Type>()?;
        let label = |place: u32| self.0.get(usize::try_from(place).ok()?).map(String::as_str);
        let made = places.iter().map(|place| place.map(label).map_or(Some(None), |label| label.map(Some)));
        Some(Arc::new(made.collect::<Option<StringArray>>()?))
    }
}

/// The text of `'…'` at the start of `text`, and what follows it.
fn quoted(text: &str) -> Option<(String, &str)> {
    let mut rest = text.strip_prefix('\'')?;
    let mut label = String::new();
    loop {
        let (part, after) = rest.split_once('\'')?;
        label.push_str(part);
        match after.strip_prefix('\'') {
            Some(after) => {
                label.push('\'');
                rest = after;
            }
            None => return Some((label, after)),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;

    use super::*;

    fn levels() -> Type {
        Type::Enum(Labels::new(vec!["low".into(), "it's".into(), "high".into()]).unwrap())
    }

    #[test]
    fn is_named_as_duckdb_names_it() {
        assert_eq!(levels().to_string(), "ENUM('low', 'it''s', 'high')");
        assert_eq!("enum('low', 'it''s','high')".parse::<Type>(), Ok(levels()));
        for wrong in ["ENUM()", "ENUM('a', 'a')", "ENUM('a' 'b')", "ENUM(a)"] {
            assert!(wrong.parse::<Type>().is_err(), "{wrong}");
        }
    }

    #[test]
    fn beside_text_is_its_label() {
        use datafusion::arrow::datatypes::Schema;
        use datafusion::common::DFSchema;
        use datafusion::prelude::SessionContext;

        let schema =
            DFSchema::try_from(Schema::new(vec![levels().field("p", true), levels().field("q", true)])).unwrap();
        let written = |sql: &str| {
            let expr = SessionContext::new().parse_sql_expr(sql, &schema).unwrap();
            crate::align::aligned_expr(expr, &schema).unwrap().data.to_string()
        };
        assert!(written("p > 'low'").starts_with("n6k_cast(p) > "), "{}", written("p > 'low'"));
        assert_eq!(written("p > q"), "p > q");
    }

    #[test]
    fn is_held_as_its_place_and_told_by_its_label() {
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some("high"), None, Some("it's")]));
        let places = levels().fit_from(&Type::Text, &texts).unwrap();
        assert_eq!(places.as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(), [Some(2), None, Some(1)]);
        assert_eq!(Type::try_from(&levels().field("p", true)), Ok(levels()));
        assert_eq!(Type::Text.fit_from(&levels(), &places).unwrap().as_ref(), texts.as_ref());
        let nope: ArrayRef = Arc::new(StringArray::from(vec!["nope"]));
        assert!(levels().fit_from(&Type::Text, &nope).is_err());
        assert!(places.is_null(1));
    }
}
