use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::DataType;

use super::definition::{Definition, strict};
use super::{Type, TypeError};

pub(super) struct Json;

pub(super) const EXTENSION: &str = "arrow.json";

impl Definition for Json {
    fn from_arrow(_held: &DataType) -> Option<Result<Type, TypeError>> {
        None
    }

    /// Without the label, it is any text.
    fn from_extension(name: &str, _: Option<&str>, held: &DataType) -> Option<Type> {
        (name == EXTENSION && *held == DataType::Utf8).then_some(Type::Json)
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("JSON").then_some(Type::Json)
    }

    fn arrow(&self) -> DataType {
        DataType::Utf8
    }

    fn name(&self) -> String {
        "JSON".to_owned()
    }

    fn extension(&self) -> Option<&'static str> {
        Some(EXTENSION)
    }

    /// By its text, as DuckDB compares it.
    fn is_comparable(&self) -> bool {
        true
    }

    fn takes(&self, from: &Type) -> bool {
        *from == Type::Text
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match from {
            Type::Text => valid(values),
            _ => None,
        }
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        Some(value.as_string_opt::<i32>()?.value(0).to_owned())
    }

    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        strict(values, &DataType::Utf8)
    }
}

/// `values` if each is JSON. serde_json refuses JSON nested more than 128 deep.
fn valid(values: &ArrayRef) -> Option<ArrayRef> {
    let texts = strict(values, &DataType::Utf8)?;
    let all =
        texts.as_string::<i32>().iter().flatten().all(|text| serde_json::from_str::<serde_json::Value>(text).is_ok());
    all.then(|| Arc::clone(&texts) as ArrayRef).filter(|made| made.len() == values.len())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::StringArray;

    use super::*;

    #[test]
    fn is_text_that_is_json() {
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some(r#"{"a": [1, null]}"#), None, Some(" 2 ")]));
        assert_eq!(Type::Json.fit_from(&Type::Text, &texts).unwrap().as_ref(), texts.as_ref());
        for wrong in ["", "{", "{'a': 1}", "[1,]", "1 2"] {
            let texts: ArrayRef = Arc::new(StringArray::from(vec![wrong]));
            assert!(Type::Json.fit_from(&Type::Text, &texts).is_err(), "{wrong}");
        }
    }

    #[test]
    fn is_told_from_other_text_by_its_label() {
        let plain = datafusion::arrow::datatypes::Field::new("j", DataType::Utf8, true);
        assert_eq!(Type::try_from(&plain), Ok(Type::Text));
        assert_eq!(Type::try_from(&Type::Json.field("j", true)), Ok(Type::Json));
        assert_eq!("json".parse::<Type>(), Ok(Type::Json));
    }

    #[test]
    fn is_its_text() {
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some(r#"{"b":"x"}"#), None]));
        let made = crate::types::Cast::new(&Type::Json, &Type::Text).unwrap().apply(&texts).unwrap();
        assert_eq!(made.as_ref(), texts.as_ref());
    }
}
