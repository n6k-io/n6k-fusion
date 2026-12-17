use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Decimal128Array};
use datafusion::arrow::datatypes::Decimal128Type;
use n6k_fusion_core::types::{Decimal, Type};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyInt;

use super::InPython;
use super::int::INT;
use crate::column::{self, Cell, wrong};
use crate::kind::{Class, Kind};
use crate::rows::{self, Values};

static CLASS: Class = Class::new("decimal", "Decimal");

pub static DECIMAL: Kind = Kind {
    name: "Decimal",
    is: |value| CLASS.holds(value),
    declared: Some((|py| CLASS.get(py), Type::Decimal(Decimal::DEFAULT))),
    told_by: |_| Ok(Type::Decimal(Decimal::DEFAULT)),
    numpy: None,
};

impl InPython for Decimal {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Decimal(*self);
        let digits = column::each(cells, &to, &[&DECIMAL, &INT], |_, v| unscaled(v, *self))?;
        let sized = Decimal128Array::from(digits).with_precision_and_scale(self.precision(), self.scale() as i8);
        Ok(Arc::new(sized.map_err(|e| PyValueError::new_err(e.to_string()))?))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values = values.as_primitive::<Decimal128Type>();
        let decimal = py.import("decimal")?.getattr("Decimal")?;
        rows::each(py, values, |at| decimal.call1((values.value_as_string(at),)))
    }

    fn takes_numpy(&self, kind: char) -> bool {
        matches!(kind, 'i' | 'u')
    }
}

fn unscaled(value: &Bound<'_, PyAny>, size: Decimal) -> PyResult<i128> {
    let shown: String =
        value.call_method1("__format__", (if value.is_instance_of::<PyInt>() { "d" } else { "f" },))?.extract()?;
    let (negative, digits) = shown.strip_prefix('-').map_or((false, shown.as_str()), |digits| (true, digits));
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    if !whole.bytes().all(|b| b.is_ascii_digit()) {
        return wrong("a value is NaN or infinite, and no DECIMAL is");
    }
    let (part, scale) = (part.trim_end_matches('0'), usize::from(size.scale()));
    if part.len() > scale {
        return wrong(format!("a value has more than {scale} decimal places"));
    }
    let digits = format!("{whole}{part:0<scale$}");
    let digits = digits.trim_start_matches('0');
    if digits.len() > usize::from(size.precision()) {
        return wrong(format!("a value has too many digits for a {}", Type::Decimal(size)));
    }
    let value: i128 = if digits.is_empty() { 0 } else { digits.parse().expect("at most 38 digits") };
    Ok(if negative { -value } else { value })
}
