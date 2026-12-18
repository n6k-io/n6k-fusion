//! DuckDB's own Arrow layouts of the types Arrow has none for, as it writes them with `arrow_lossless_conversion` and
//! its reader takes them back.

use std::collections::HashMap;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field};

use super::{Type, TypeError};

const OPAQUE: &str = "arrow.opaque";

/// DuckDB's name of the type `name` and `metadata` label, if it is one of DuckDB's own.
pub(super) fn opaque(name: &str, metadata: Option<&str>) -> Option<String> {
    if name != OPAQUE {
        return None;
    }
    let said: serde_json::Value = serde_json::from_str(metadata?).ok()?;
    (said.get("vendor_name")?.as_str()? == "DuckDB").then_some(said.get("type_name")?.as_str()?.to_owned())
}

/// One of DuckDB's own, by its name there, held as `held`.
pub(super) fn opaque_field(name: &str, nullable: bool, held: DataType, called: &str) -> Field {
    let said = serde_json::json!({ "type_name": called, "vendor_name": "DuckDB" }).to_string();
    Field::new(name, held, nullable).with_metadata(HashMap::from([
        ("ARROW:extension:name".to_owned(), OPAQUE.to_owned()),
        ("ARROW:extension:metadata".to_owned(), said),
    ]))
}

impl Type {
    /// A field of it as DuckDB's Arrow reader takes it.
    pub fn duckdb_field(&self, name: &str, nullable: bool) -> Field {
        self.definition().duckdb_field(name, nullable).unwrap_or_else(|| self.field(name, nullable))
    }

    /// Whether DuckDB's Arrow reader takes it in another layout than its own.
    pub fn has_duckdb_layout(&self) -> bool {
        self.definition().duckdb_field("", true).is_some()
    }

    /// `values`, held as this holds its own, as `duckdb_field` holds them.
    pub fn to_duckdb(&self, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        self.definition().to_duckdb(values).unwrap_or_else(|| Ok(std::sync::Arc::clone(values)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, ListArray, StringArray};
    use datafusion::arrow::buffer::OffsetBuffer;

    use super::*;

    #[test]
    fn to_duckdb_and_back() {
        for (name, texts) in [
            ("HUGEINT", vec!["-170141183460469231731687303715884105728", "170141183460469231731687303715884105727"]),
            ("UHUGEINT", vec!["0", "340282366920938463463374607431768211455"]),
            ("BIGNUM", vec!["-1", "0", "256", &"9".repeat(76)]),
            ("TIMETZ", vec!["01:02:03.5+05:30", "00:00:00-15:59:59"]),
            ("BIT", vec!["1", "10110", "000000001"]),
        ] {
            let of: Type = name.parse().unwrap();
            let texts: ArrayRef =
                Arc::new(StringArray::from(texts.into_iter().map(Some).chain([None]).collect::<Vec<_>>()));
            let held = of.fit_from(&Type::Text, &texts).unwrap();
            let sent = of.to_duckdb(&held).unwrap();
            let field = of.duckdb_field("c", true);
            assert_eq!(field.data_type(), sent.data_type(), "{name}");
            assert_eq!(Type::try_from(&field), Ok(of.clone()), "{name}");
            assert_eq!(of.fit_of(&field, &sent).unwrap().as_ref(), held.as_ref(), "{name}");
            assert_eq!(Type::Text.fit_from(&of, &held).unwrap().as_ref(), texts.as_ref(), "{name}");

            let list = Type::List(Box::new(of.clone()));
            let lists: ArrayRef = Arc::new(ListArray::new(
                Arc::new(of.field("item", true)),
                OffsetBuffer::from_lengths([held.len()]),
                Arc::clone(&held),
                None,
            ));
            let sent = list.to_duckdb(&lists).unwrap();
            assert_eq!(list.fit_of(&list.duckdb_field("c", true), &sent).unwrap().as_ref(), lists.as_ref(), "{name}[]");
        }
    }

    #[test]
    fn values_out_of_range_do_not_fit() {
        for (name, text) in [
            ("HUGEINT", "170141183460469231731687303715884105728"),
            ("UHUGEINT", "-1"),
            ("BIGNUM", &"9".repeat(77)),
            ("HUGEINT", "1.5"),
            ("BIT", "102"),
            ("TIMETZ", "25:00:00+00"),
        ] {
            let of: Type = name.parse().unwrap();
            let texts: ArrayRef = Arc::new(StringArray::from(vec![text]));
            assert_eq!(of.fit_from(&Type::Text, &texts).unwrap_err(), TypeError::DoesNotFit(of), "{text}");
        }
    }
}
