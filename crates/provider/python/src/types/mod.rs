//! What each type is in Python. Each has a file of its own, as in `n6k_fusion_core::types`.

mod bignum;
mod binary;
mod bit;
mod boolean;
mod date;
mod date64;
mod decimal;
mod duration;
mod enumeration;
mod float;
mod geometry;
mod int;
mod interval;
mod json;
mod list;
mod map;
mod moments;
mod null;
mod structure;
mod text;
mod time;
mod timestamp;
mod timestamp_tz;
mod timetz;
mod union;
mod uuid;

pub use float::FLOAT;
pub use int::INT;

use datafusion::arrow::array::{Array, ArrayRef};
use n6k_fusion_core::types::Type;
use pyo3::prelude::*;

use crate::column::Cell;
use crate::kind::Kind;
use crate::rows::{Values, in_place};

pub trait InPython {
    /// Arrow values that fit it, if they are what Python has for one.
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef>;

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>>;

    /// Whether it is made of a numpy array whose `dtype.kind` is `kind`: of a bool, number or time.
    fn takes_numpy(&self, _kind: char) -> bool {
        false
    }

    /// The values of `array`, whose `dtype.kind` is `kind`, where this reads them otherwise than as numbers and moments.
    fn of_numpy(&self, _array: &Bound<'_, PyAny>, _kind: char) -> PyResult<Option<ArrayRef>> {
        Ok(None)
    }

    /// The numpy type that reads an array's memory as it is.
    fn numpy_type(&self) -> Option<&'static str> {
        None
    }

    /// `None` where it is an array of what `to_python` gives.
    fn to_numpy<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Option<Bound<'py, PyAny>>> {
        let (Some(dtype), Some(width)) = (self.numpy_type(), values.data_type().primitive_width()) else {
            return Ok(None);
        };
        let data = values.to_data();
        let memory = data.buffers()[0].slice_with_length(data.offset() * width, data.len() * width);
        in_place(py, memory, dtype).map(Some)
    }
}

/// The first that a value is: a bool is an int too, and a datetime a date.
pub static KINDS: &[&Kind] = &[
    &boolean::BOOL,
    &int::INT,
    &float::FLOAT,
    &text::STR,
    &binary::BYTES,
    &list::LIST,
    &structure::DICT,
    &timestamp::DATETIME,
    &date::DATE,
    &time::TIME,
    &duration::TIMEDELTA,
    &decimal::DECIMAL,
    &uuid::UUID,
];

pub fn in_python(of: &Type) -> &dyn InPython {
    match of {
        Type::Null => &null::Null,
        Type::Boolean => &boolean::Boolean,
        Type::Int(int) => int,
        Type::BigNum => &bignum::BigNum,
        Type::Float(float) => float,
        Type::Decimal(size) => size,
        Type::Text => &text::Text,
        Type::Binary => &binary::Binary,
        Type::Bit => &bit::Bit,
        Type::Date => &date::Date,
        Type::Date64 => &date64::Date64,
        Type::Time => &time::Time,
        Type::TimeTz => &timetz::TimeTz,
        Type::Timestamp(unit) => unit,
        Type::TimestampTz => &timestamp_tz::TimestampTz,
        Type::Duration(duration) => duration,
        Type::Interval => &interval::Interval,
        Type::Uuid => &uuid::Uuid,
        Type::Json => &json::Json,
        Type::Enum(labels) => labels,
        Type::Geometry => &geometry::Geometry,
        Type::List(item) => item,
        Type::Map(map) => map,
        Type::Struct(fields) => fields,
        Type::Union(members) => members,
    }
}
