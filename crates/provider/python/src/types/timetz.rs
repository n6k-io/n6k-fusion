use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::text::STR;
use super::time::TIME;
use crate::column::{self, Cell, wrong, wrong_value};
use crate::kind::Kind;
use crate::rows::{self, Values};

/// A `datetime.time` that knows its offset.
pub(super) struct TimeTz;

impl InPython for TimeTz {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let text = |kind: &Kind, v: &Bound<'_, PyAny>| {
            if *kind == STR {
                return v.extract::<String>();
            }
            if v.call_method0("utcoffset")?.is_none() {
                return wrong("a time without an offset is no TIME WITH TIME ZONE".to_owned());
            }
            v.call_method0("isoformat")?.extract::<String>()
        };
        let texts = column::each(cells, &Type::TimeTz, &[&TIME, &STR], text)?;
        let texts: ArrayRef = Arc::new(StringArray::from(texts));
        Type::TimeTz.fit_from(&Type::Text, &texts).map_err(wrong_value)
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let texts = Type::Text.fit_from(&Type::TimeTz, values).map_err(wrong_value)?;
        let texts = texts.as_string::<i32>();
        let time = py.import("datetime")?.getattr("time")?;
        rows::each(py, texts, |at| time.call_method1("fromisoformat", (iso(texts.value(at)),)))
    }
}

/// Python reads an offset of hours and minutes, and of 24:00 no time.
fn iso(text: &str) -> String {
    let at = text.rfind(['+', '-']).unwrap_or(text.len());
    let (clock, offset) = text.split_at(at);
    let clock = if clock.starts_with("24:") { "00:00:00" } else { clock };
    if offset.len() == 3 { format!("{clock}{offset}:00") } else { format!("{clock}{offset}") }
}
