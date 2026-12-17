//! Rows given to the host.

use std::ffi::c_int;
use std::sync::Arc;

use arrow::ffi_stream::FFI_ArrowArrayStream;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::buffer::{Buffer, NullBuffer};
use datafusion::arrow::compute::{cast, concat};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float64Type, Int64Type, SchemaRef, Time64MicrosecondType, TimeUnit,
    TimestampMicrosecondType, UInt64Type,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchIterator};
use n6k_fusion_core::functions::sql_type;
use pyo3::exceptions::PyValueError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyCapsule, PyDict, PyList, PyString};

use crate::column::fitted;
use crate::schema::TIME;

fn arrow_error(error: ArrowError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

#[pyclass(name = "Rows", frozen)]
pub struct PyRows {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

#[pymethods]
impl PyRows {
    fn __len__(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    fn __repr__(&self) -> String {
        let columns = self.schema.fields().iter().map(|f| format!("{}: {}", f.name(), sql_type(f.data_type())));
        format!("<Rows: {} of {}>", self.__len__(), columns.collect::<Vec<_>>().join(", "))
    }

    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let batches = self.batches.clone().into_iter().map(Ok);
        let reader = RecordBatchIterator::new(batches, Arc::clone(&self.schema));
        PyCapsule::new_with_value(py, FFI_ArrowArrayStream::new(Box::new(reader)), c"arrow_array_stream")
    }

    fn to_pydict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let columns = PyDict::new(py);
        for (at, field) in self.schema.fields().iter().enumerate() {
            let values = PyList::empty(py);
            for batch in &self.batches {
                for value in to_python(py, batch.column(at))? {
                    values.append(value)?;
                }
            }
            columns.set_item(field.name(), values)?;
        }
        Ok(columns)
    }

    fn to_pylist<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let names: Vec<_> = self.schema.fields().iter().map(|f| PyString::new(py, f.name())).collect();
        let rows = PyList::empty(py);
        for batch in &self.batches {
            let columns = batch.columns().iter().map(|c| to_python(py, c)).collect::<PyResult<Vec<_>>>()?;
            for at in 0..batch.num_rows() {
                let row = PyDict::new(py);
                for (name, column) in names.iter().zip(&columns) {
                    row.set_item(name, &column[at])?;
                }
                rows.append(row)?;
            }
        }
        Ok(rows)
    }

    /// A dict of read-only arrays. One with nulls is a masked array. Numbers, dates and times without nulls are not
    /// copied where they came in one batch. A timestamp with a timezone is in UTC.
    fn to_numpy<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let columns = PyDict::new(py);
        for (at, field) in self.schema.fields().iter().enumerate() {
            let parts: Vec<&dyn Array> = self.batches.iter().map(|b| b.column(at).as_ref()).collect();
            let whole = match self.batches.as_slice() {
                [] => datafusion::arrow::array::new_empty_array(field.data_type()),
                [one] => Arc::clone(one.column(at)),
                _ => concat(&parts).map_err(arrow_error)?,
            };
            columns.set_item(field.name(), to_numpy(py, &whole)?)?;
        }
        Ok(columns)
    }
}

type Values<'py> = Vec<Bound<'py, PyAny>>;

/// Each of `values`, or `None`.
fn each<'py>(
    py: Python<'py>,
    values: &dyn Array,
    one: impl Fn(usize) -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<Values<'py>> {
    (0..values.len()).map(|at| if values.is_null(at) { Ok(py.None().into_bound(py)) } else { one(at) }).collect()
}

fn to_python<'py>(py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
    let as_type = |to: &DataType| cast(values, to).map_err(arrow_error);
    match values.data_type() {
        DataType::Null => each(py, values, |_| Ok(py.None().into_bound(py))),
        DataType::Boolean => {
            let values = values.as_boolean();
            each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.to_owned().into_any()))
        }
        DataType::UInt64 => {
            let values = values.as_primitive::<UInt64Type>();
            each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.into_any()))
        }
        of if of.is_integer() => {
            let values = as_type(&DataType::Int64)?;
            let values = values.as_primitive::<Int64Type>();
            each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.into_any()))
        }
        of if of.is_floating() => {
            let values = as_type(&DataType::Float64)?;
            let values = values.as_primitive::<Float64Type>();
            each(py, values, |at| Ok(values.value(at).into_pyobject(py)?.into_any()))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let values = as_type(&DataType::Utf8)?;
            let values = values.as_string::<i32>();
            each(py, values, |at| Ok(PyString::new(py, values.value(at)).into_any()))
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            let values = as_type(&DataType::Binary)?;
            let values = values.as_binary::<i32>();
            each(py, values, |at| Ok(PyBytes::new(py, values.value(at)).into_any()))
        }
        DataType::Date32 | DataType::Date64 => {
            let values = as_type(&DataType::Date32)?;
            let values = values.as_primitive::<Date32Type>();
            let date = py.import("datetime")?.getattr("date")?;
            each(py, values, |at| date.call_method1("fromordinal", (i64::from(values.value(at)) + 719_163,)))
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            let values = fitted(values, &TIME)?;
            let values = values.as_primitive::<Time64MicrosecondType>();
            let time = py.import("datetime")?.getattr("time")?;
            each(py, values, |at| {
                let micros = values.value(at);
                let seconds = micros / 1_000_000;
                time.call1((seconds / 3600, seconds / 60 % 60, seconds % 60, micros % 1_000_000))
            })
        }
        DataType::Timestamp(_, zone) => {
            let values = fitted(values, &DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))?;
            let values = values.as_primitive::<TimestampMicrosecondType>();
            let datetime = py.import("datetime")?;
            let utc = datetime.getattr("UTC")?;
            let epoch = datetime.getattr("datetime")?.call1((1970, 1, 1))?;
            let epoch = if zone.is_some() {
                let kwargs = PyDict::new(py);
                kwargs.set_item("tzinfo", utc)?;
                epoch.call_method("replace", (), Some(&kwargs))?
            } else {
                epoch
            };
            let delta = datetime.getattr("timedelta")?;
            each(py, values, |at| epoch.call_method1("__add__", (delta.call1((0, 0, values.value(at)))?,)))
        }
        DataType::Decimal128(..) => {
            let values = values.as_primitive::<Decimal128Type>();
            let decimal = py.import("decimal")?.getattr("Decimal")?;
            each(py, values, |at| decimal.call1((values.value_as_string(at),)))
        }
        DataType::List(_) => {
            let lists = values.as_list::<i32>();
            each(py, lists, |at| Ok(PyList::new(py, to_python(py, &lists.value(at))?)?.into_any()))
        }
        DataType::Struct(fields) => {
            let rows = values.as_struct();
            let columns = rows.columns().iter().map(|c| to_python(py, c)).collect::<PyResult<Vec<_>>>()?;
            each(py, rows, |at| {
                let row = PyDict::new(py);
                for (field, column) in fields.iter().zip(&columns) {
                    row.set_item(field.name(), &column[at])?;
                }
                Ok(row.into_any())
            })
        }
        other => Err(PyValueError::new_err(format!("a {} has no Python form", sql_type(other)))),
    }
}

/// Memory that numpy reads in place.
#[pyclass(name = "_Memory", frozen)]
struct Memory(Buffer);

#[pymethods]
impl Memory {
    unsafe fn __getbuffer__(slf: Bound<'_, Self>, view: *mut ffi::Py_buffer, flags: c_int) -> PyResult<()> {
        let bytes = &slf.get().0;
        let start = bytes.as_ptr().cast_mut().cast();
        // SAFETY: the view holds `slf`, which holds the memory; it is read only.
        let filled =
            unsafe { ffi::PyBuffer_FillInfo(view, slf.as_ptr(), start, bytes.len() as ffi::Py_ssize_t, 1, flags) };
        if filled == -1 { Err(PyErr::fetch(slf.py())) } else { Ok(()) }
    }
}

/// The numpy type that reads an array's memory as it is.
fn numpy_type(data_type: &DataType) -> Option<&'static str> {
    Some(match data_type {
        DataType::Int8 => "i1",
        DataType::Int16 => "i2",
        DataType::Int32 => "i4",
        DataType::Int64 => "i8",
        DataType::UInt8 => "u1",
        DataType::UInt16 => "u2",
        DataType::UInt32 => "u4",
        DataType::UInt64 => "u8",
        DataType::Float16 => "f2",
        DataType::Float32 => "f4",
        DataType::Float64 => "f8",
        DataType::Time64(TimeUnit::Microsecond) => "m8[us]",
        DataType::Timestamp(TimeUnit::Second, _) => "M8[s]",
        DataType::Timestamp(TimeUnit::Millisecond, _) => "M8[ms]",
        DataType::Timestamp(TimeUnit::Microsecond, _) => "M8[us]",
        DataType::Timestamp(TimeUnit::Nanosecond, _) => "M8[ns]",
        _ => return None,
    })
}

fn in_place<'py>(py: Python<'py>, memory: Buffer, dtype: &str) -> PyResult<Bound<'py, PyAny>> {
    let numpy = py.import("numpy")?;
    if memory.is_empty() {
        return numpy.call_method1("empty", (0, dtype));
    }
    numpy.call_method1("frombuffer", (Py::new(py, Memory(memory))?, dtype))
}

fn flags<'py>(py: Python<'py>, set: &BooleanArray) -> PyResult<Bound<'py, PyAny>> {
    in_place(py, Buffer::from_vec(set.values().iter().map(u8::from).collect::<Vec<_>>()), "?")
}

fn to_numpy<'py>(py: Python<'py>, values: &ArrayRef) -> PyResult<Bound<'py, PyAny>> {
    let array = match values.data_type() {
        DataType::Boolean => flags(py, values.as_boolean())?,
        // numpy counts days in 64 bits.
        DataType::Date32 => {
            let days = values.as_primitive::<Date32Type>().values().iter().map(|day| i64::from(*day));
            in_place(py, Buffer::from_vec(days.collect::<Vec<_>>()), "M8[D]")?
        }
        DataType::Time32(_) | DataType::Time64(TimeUnit::Nanosecond) => return to_numpy(py, &fitted(values, &TIME)?),
        of => match (numpy_type(of), of.primitive_width()) {
            (Some(dtype), Some(width)) => {
                let data = values.to_data();
                let memory = data.buffers()[0].slice_with_length(data.offset() * width, data.len() * width);
                in_place(py, memory, dtype)?
            }
            _ => {
                let array = py.import("numpy")?.call_method1("empty", (values.len(), "O"))?;
                for (at, value) in to_python(py, values)?.into_iter().enumerate() {
                    array.set_item(at, value)?;
                }
                array
            }
        },
    };
    let array = match values.logical_nulls().filter(|nulls| nulls.null_count() > 0) {
        Some(nulls) => {
            let mask = BooleanArray::new(!NullBuffer::inner(&nulls), None);
            py.import("numpy.ma")?.call_method1("masked_array", (array, flags(py, &mask)?))?
        }
        None => array,
    };
    let kwargs = PyDict::new(py);
    kwargs.set_item("write", false)?;
    array.call_method("setflags", (), Some(&kwargs))?;
    Ok(array)
}
