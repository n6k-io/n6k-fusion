//! Rows given to the host.

use std::ffi::c_int;
use std::sync::Arc;

use arrow::ffi_stream::FFI_ArrowArrayStream;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray};
use datafusion::arrow::buffer::{Buffer, NullBuffer};
use datafusion::arrow::compute::concat;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchIterator};
use n6k_fusion_core::types::{Columns, Type};
use pyo3::exceptions::PyValueError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict, PyList, PyString};

use crate::types::in_python;

fn arrow_error(error: ArrowError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

#[pyclass(name = "Rows", frozen)]
pub struct PyRows {
    pub columns: Columns,
    pub batches: Vec<RecordBatch>,
}

#[pymethods]
impl PyRows {
    fn __len__(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    fn __repr__(&self) -> String {
        let columns = self.columns.iter().map(|c| format!("{}: {}", c.name, c.data_type));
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
        let reader = RecordBatchIterator::new(batches, Arc::clone(self.columns.arrow()));
        PyCapsule::new_with_value(py, FFI_ArrowArrayStream::new(Box::new(reader)), c"arrow_array_stream")
    }

    fn to_pydict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let columns = PyDict::new(py);
        for (at, column) in self.columns.iter().enumerate() {
            let values = PyList::empty(py);
            for batch in &self.batches {
                for value in in_python(&column.data_type).to_python(py, batch.column(at))? {
                    values.append(value)?;
                }
            }
            columns.set_item(&column.name, values)?;
        }
        Ok(columns)
    }

    fn to_pylist<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let names: Vec<_> = self.columns.iter().map(|c| PyString::new(py, &c.name)).collect();
        let rows = PyList::empty(py);
        for batch in &self.batches {
            let columns = self.columns.iter().zip(batch.columns());
            let columns = columns.map(|(c, values)| in_python(&c.data_type).to_python(py, values));
            let columns = columns.collect::<PyResult<Vec<_>>>()?;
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
        for (at, column) in self.columns.iter().enumerate() {
            let parts: Vec<&dyn Array> = self.batches.iter().map(|b| b.column(at).as_ref()).collect();
            let whole = match self.batches.as_slice() {
                [] => datafusion::arrow::array::new_empty_array(&column.data_type.storage()),
                [one] => Arc::clone(one.column(at)),
                _ => concat(&parts).map_err(arrow_error)?,
            };
            columns.set_item(&column.name, to_numpy(py, &column.data_type, &whole)?)?;
        }
        Ok(columns)
    }
}

pub type Values<'py> = Vec<Bound<'py, PyAny>>;

/// Each of `values`, or `None`.
pub fn each<'py>(
    py: Python<'py>,
    values: &dyn Array,
    one: impl Fn(usize) -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<Values<'py>> {
    (0..values.len()).map(|at| if values.is_null(at) { Ok(py.None().into_bound(py)) } else { one(at) }).collect()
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

pub fn in_place<'py>(py: Python<'py>, memory: Buffer, dtype: &str) -> PyResult<Bound<'py, PyAny>> {
    let numpy = py.import("numpy")?;
    if memory.is_empty() {
        return numpy.call_method1("empty", (0, dtype));
    }
    numpy.call_method1("frombuffer", (Py::new(py, Memory(memory))?, dtype))
}

pub fn flags<'py>(py: Python<'py>, set: &BooleanArray) -> PyResult<Bound<'py, PyAny>> {
    in_place(py, Buffer::from_vec(set.values().iter().map(u8::from).collect::<Vec<_>>()), "?")
}

fn to_numpy<'py>(py: Python<'py>, of: &Type, values: &ArrayRef) -> PyResult<Bound<'py, PyAny>> {
    let array = match in_python(of).to_numpy(py, values)? {
        Some(array) => array,
        None => {
            let array = py.import("numpy")?.call_method1("empty", (values.len(), "O"))?;
            for (at, value) in in_python(of).to_python(py, values)?.into_iter().enumerate() {
                array.set_item(at, value)?;
            }
            array
        }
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
