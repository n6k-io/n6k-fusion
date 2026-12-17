use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::TimeUnit;
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use super::InPython;
use super::moments::{datetimes, moment};
use crate::column::{self, Cell, Kind, fitted};
use crate::rows::Values;

impl InPython for TimeUnit {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Timestamp(*self);
        let values = column::each(cells, &to, &[Kind::DateTime], |_, v| moment(v, false))?;
        Ok(Arc::new(TimestampMicrosecondArray::from(values)))
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        datetimes(py, &fitted(values, &Type::Timestamp(Self::Microsecond))?, false)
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
