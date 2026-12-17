//! Days and microseconds, of Python's dates and times.

use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::TimestampMicrosecondType;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::column::{DAY_US, wrong};
use crate::rows::{self, Values};

/// `date(1970, 1, 1).toordinal()`
pub const EPOCH: i64 = 719_163;

/// Since 1970.
pub fn days(date: &Bound<'_, PyAny>) -> PyResult<i64> {
    Ok(date.call_method0("toordinal")?.extract::<i64>()? - EPOCH)
}

/// In microseconds.
pub fn time_of_day(of: &Bound<'_, PyAny>) -> PyResult<i64> {
    let part = |name| of.getattr(name)?.extract::<i64>();
    let seconds = (part("hour")? * 60 + part("minute")?) * 60 + part("second")?;
    Ok(seconds * 1_000_000 + part("microsecond")?)
}

/// In microseconds since 1970, in UTC if it is to have a timezone.
pub fn moment(value: &Bound<'_, PyAny>, zoned: bool) -> PyResult<i64> {
    let local = days(value)? * DAY_US + time_of_day(value)?;
    let offset = value.call_method0("utcoffset")?;
    match (zoned, offset.is_none()) {
        (false, true) => Ok(local),
        (false, false) => wrong("a value has a timezone, and a TIMESTAMP has none"),
        (true, true) => wrong("a value has no timezone, and a TIMESTAMP WITH TIME ZONE needs one"),
        (true, false) => {
            let part = |name| offset.getattr(name)?.extract::<i64>();
            let seconds = part("days")? * 86_400 + part("seconds")?;
            Ok(local - seconds * 1_000_000 - part("microseconds")?)
        }
    }
}

/// Of microseconds since 1970.
pub fn datetimes<'py>(py: Python<'py>, values: &ArrayRef, zoned: bool) -> PyResult<Values<'py>> {
    let values = values.as_primitive::<TimestampMicrosecondType>();
    let datetime = py.import("datetime")?;
    let epoch = datetime.getattr("datetime")?.call1((1970, 1, 1))?;
    let epoch = if zoned {
        let kwargs = PyDict::new(py);
        kwargs.set_item("tzinfo", datetime.getattr("UTC")?)?;
        epoch.call_method("replace", (), Some(&kwargs))?
    } else {
        epoch
    };
    let delta = datetime.getattr("timedelta")?;
    rows::each(py, values, |at| epoch.call_method1("__add__", (delta.call1((0, 0, values.value(at)))?,)))
}
