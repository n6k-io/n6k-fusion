use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::TimeUnit;
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::moments::{datetimes, moment};
use crate::column::{self, Cell, DECLARE, wrong, wrong_value};
use crate::kind::{Class, Kind};
use crate::rows::Values;

static CLASS: Class = Class::new("datetime", "datetime");

pub static DATETIME: Kind = Kind {
    name: "datetime",
    is: |value| CLASS.holds(value),
    declared: Some((|py| CLASS.get(py), Type::Timestamp(TimeUnit::Microsecond))),
    told_by: with_or_without_a_zone,
    numpy: None,
};

fn with_or_without_a_zone(cells: &[Cell<'_>]) -> PyResult<Type> {
    let mut zoned =
        cells.iter().flatten().map(|(_, value)| Ok::<_, PyErr>(!value.call_method0("utcoffset")?.is_none()));
    let first = zoned.next().unwrap_or(Ok(false))?;
    for other in zoned {
        if other? != first {
            return wrong(format!("only some of its values have a timezone: {DECLARE}"));
        }
    }
    Ok(if first { Type::TimestampTz } else { Type::Timestamp(TimeUnit::Microsecond) })
}

impl InPython for TimeUnit {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Timestamp(*self);
        let values = column::each(cells, &to, &[&DATETIME], |_, v| moment(v, false))?;
        Ok(Arc::new(TimestampMicrosecondArray::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let values =
            Type::Timestamp(Self::Microsecond).fit_from(&Type::Timestamp(*self), values).map_err(wrong_value)?;
        datetimes(py, &values, false)
    }

    fn takes_numpy(&self, kind: char) -> bool {
        kind == 'M'
    }

    fn numpy_type(&self) -> Option<&'static str> {
        Some(match self {
            Self::Second => "M8[s]",
            Self::Millisecond => "M8[ms]",
            Self::Microsecond => "M8[us]",
            Self::Nanosecond => "M8[ns]",
        })
    }
}
