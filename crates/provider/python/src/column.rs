//! Columns of Python values. What is wrong with one is told without the value: a client may read it that cannot see
//! the row.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, ArrowPrimitiveType, BooleanArray, Date32Array, PrimitiveArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::datatypes::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use n6k_fusion_core::types::{Type, TypeError};
use pyo3::buffer::{Element, PyBuffer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyFloat, PyInt, PyList, PyString, PyTuple};

use crate::kind::Kind;
use crate::types::{FLOAT, INT, KINDS, in_python};

pub const DECLARE: &str = "declare the columns with returns=";
pub const DAY_US: i64 = 86_400_000_000;

pub fn wrong<T>(why: impl Into<String>) -> PyResult<T> {
    Err(PyValueError::new_err(why.into()))
}

pub fn does_not_fit<T>(to: &Type) -> PyResult<T> {
    wrong(TypeError::DoesNotFit(to.clone()).to_string())
}

pub fn fitted(values: &ArrayRef, to: &Type) -> PyResult<ArrayRef> {
    to.fit(values).map_err(wrong_value)
}

pub fn wrong_value(error: TypeError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn kind(value: &Bound<'_, PyAny>) -> PyResult<&'static Kind> {
    for kind in KINDS {
        if (kind.is)(value)? {
            return Ok(kind);
        }
    }
    wrong(format!("a value is of type {}, which no column holds", value.get_type().name()?))
}

pub type Cell<'py> = Option<(&'static Kind, Bound<'py, PyAny>)>;

fn is_numpy(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    value.hasattr("__array_interface__")
}

pub fn cells<'py>(items: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>) -> PyResult<Vec<Cell<'py>>> {
    items.map(|item| cell(item?)).collect()
}

pub fn cell(mut item: Bound<'_, PyAny>) -> PyResult<Cell<'_>> {
    if item.is_none() {
        return Ok(None);
    }
    let plain = item.is_exact_instance_of::<PyInt>()
        || item.is_exact_instance_of::<PyFloat>()
        || item.is_exact_instance_of::<PyString>();
    if !plain && is_numpy(&item)? {
        item = item.call_method0("tolist")?;
        if item.is_none() {
            return Ok(None);
        }
    }
    Ok(Some((kind(&item)?, item)))
}

/// A column, of the type `to` or else the one its values tell.
pub fn column(given: &Bound<'_, PyAny>, to: Option<&Type>) -> PyResult<ArrayRef> {
    let listed;
    let items = if is_numpy(given)? {
        if let Some(values) = of_numpy(given, to)? {
            return to.map_or(Ok(Arc::clone(&values)), |to| fitted(&values, to));
        }
        listed = given.call_method0("tolist")?;
        &listed
    } else {
        given
    };
    if !items.is_instance_of::<PyList>() && !items.is_instance_of::<PyTuple>() {
        return wrong(format!("a column is a list or a numpy array, not {}", given.get_type().name()?));
    }
    let cells = cells(items.try_iter()?)?;
    match to {
        Some(to) => of_cells(&cells, to),
        None => of_cells(&cells, &told_by(&cells)?),
    }
}

pub fn told_by(cells: &[Cell<'_>]) -> PyResult<Type> {
    let mut found: Option<&Kind> = None;
    for (kind, _) in cells.iter().flatten() {
        found = Some(match found {
            None => kind,
            Some(before) if before == *kind => before,
            Some(before) if [before, kind].iter().all(|kind| [&INT, &FLOAT].contains(kind)) => &FLOAT,
            Some(before) => {
                return wrong(format!("it has both {} and {} values: {DECLARE}", before.name, kind.name));
            }
        });
    }
    match found {
        None => wrong(format!("it has no values to tell its type: {DECLARE}")),
        Some(kind) => (kind.told_by)(cells),
    }
}

pub fn each<'py, T>(
    cells: &[Cell<'py>],
    to: &Type,
    takes: &[&Kind],
    value: impl Fn(&'static Kind, &Bound<'py, PyAny>) -> PyResult<T>,
) -> PyResult<Vec<Option<T>>> {
    let one = |cell: &Cell<'py>| match cell {
        None => Ok(None),
        Some((kind, given)) if takes.contains(kind) => value(kind, given).map(Some),
        Some((kind, _)) => wrong(format!("a value is of type {}, not a {to}", kind.name)),
    };
    cells.iter().map(one).collect()
}

pub fn of_cells(cells: &[Cell<'_>], to: &Type) -> PyResult<ArrayRef> {
    fitted(&in_python(to).of_cells(cells)?, to)
}

/// `None` where its `tolist` is to be read instead.
fn of_numpy(array: &Bound<'_, PyAny>, to: Option<&Type>) -> PyResult<Option<ArrayRef>> {
    if array.getattr("ndim")?.extract::<usize>()? != 1 {
        return Ok(None);
    }
    let dtype = array.getattr("dtype")?;
    let kind: char = dtype.getattr("kind")?.extract()?;
    let size: usize = dtype.getattr("itemsize")?.extract()?;
    let times = matches!(kind, 'M' | 'm');
    let mut array = array.clone();
    if array.hasattr("mask")? {
        if !times {
            return Ok(None);
        }
        array = array.call_method1("filled", (dtype.getattr("type")?.call1(("NaT", "us"))?,))?;
    }
    let fits = |to: &Type| !matches!(kind, 'b' | 'i' | 'u' | 'f' | 'M' | 'm') || in_python(to).takes_numpy(kind);
    if let Some(to) = to.filter(|to| !fits(to)) {
        return wrong(format!("its values are of type {}, not a {to}", dtype.str()?));
    }
    let told = || KINDS.iter().find(|of| of.numpy == Some(kind)).and_then(|of| Some(&of.declared.as_ref()?.1));
    if let Some(values) = to.or_else(told).map_or(Ok(None), |of| in_python(of).of_numpy(&array, kind))? {
        return Ok(Some(values));
    }
    Ok(Some(match (kind, size) {
        ('b', _) => Arc::new(BooleanArray::from_iter(copied::<u8>(&array, "u1")?.iter().map(|v| Some(*v != 0)))),
        ('i', 1) => numbers::<Int8Type>(&array, "i1")?,
        ('i', 2) => numbers::<Int16Type>(&array, "i2")?,
        ('i', 4) => numbers::<Int32Type>(&array, "i4")?,
        ('i', _) => numbers::<Int64Type>(&array, "i8")?,
        ('u', 1) => numbers::<UInt8Type>(&array, "u1")?,
        ('u', 2) => numbers::<UInt16Type>(&array, "u2")?,
        ('u', 4) => numbers::<UInt32Type>(&array, "u4")?,
        ('u', _) => numbers::<UInt64Type>(&array, "u8")?,
        ('f', 4) => numbers::<Float32Type>(&array, "f4")?,
        ('f', _) => numbers::<Float64Type>(&array, "f8")?,
        ('M', _) => moments(&array, &dtype)?,
        ('m', _) => return wrong("its values are lengths of time, which no column holds"),
        _ => return Ok(None),
    }))
}

fn numbers<T: ArrowPrimitiveType>(array: &Bound<'_, PyAny>, dtype: &str) -> PyResult<ArrayRef>
where
    T::Native: Element,
{
    Ok(Arc::new(PrimitiveArray::<T>::from_iter_values(copied::<T::Native>(array, dtype)?)))
}

/// The items as `dtype`, in this machine's byte order.
fn copied<T: Element>(array: &Bound<'_, PyAny>, dtype: &str) -> PyResult<Vec<T>> {
    PyBuffer::<T>::get(&array.call_method1("astype", (dtype,))?)?.to_vec(array.py())
}

pub fn unit_of(dtype: &Bound<'_, PyAny>) -> PyResult<String> {
    let (unit, count): (String, i64) =
        dtype.py().import("numpy")?.call_method1("datetime_data", (dtype,))?.extract()?;
    Ok(if count == 1 { unit } else { format!("{count}{unit}") })
}

pub fn counted(array: &Bound<'_, PyAny>, dtype: &str) -> PyResult<Vec<Option<i64>>> {
    let counts = copied::<i64>(&array.call_method1("astype", (dtype,))?, "i8")?;
    // `NaT`
    Ok(counts.into_iter().map(|count| (count != i64::MIN).then_some(count)).collect())
}

fn moments(array: &Bound<'_, PyAny>, dtype: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    Ok(match unit_of(dtype)?.as_str() {
        "Y" | "M" | "W" | "D" => {
            let day = |day: i64| i32::try_from(day).or_else(|_| does_not_fit(&Type::Date));
            let days = counted(array, "M8[D]")?.into_iter().map(|days| days.map(day).transpose());
            Arc::new(Date32Array::from(days.collect::<PyResult<Vec<_>>>()?))
        }
        "h" | "m" | "s" => Arc::new(TimestampSecondArray::from(counted(array, "M8[s]")?)),
        "ms" => Arc::new(TimestampMillisecondArray::from(counted(array, "M8[ms]")?)),
        "us" => Arc::new(TimestampMicrosecondArray::from(counted(array, "M8[us]")?)),
        "ns" => Arc::new(TimestampNanosecondArray::from(counted(array, "M8[ns]")?)),
        unit => return wrong(format!("its values are in a unit that no column holds: {unit}")),
    })
}
