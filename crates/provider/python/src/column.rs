//! Columns of Python values. What is wrong with one is told without the value: a client may read it that cannot see
//! the row.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, ArrowPrimitiveType, BooleanArray, Date32Array, PrimitiveArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use datafusion::arrow::datatypes::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use n6k_fusion_core::types::{Decimal, Float, Int, Type, TypeError};
use pyo3::buffer::{Element, PyBuffer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple, PyType};

use crate::types::in_python;

pub const DAY_US: i64 = 86_400_000_000;

pub fn wrong<T>(why: impl Into<String>) -> PyResult<T> {
    Err(PyValueError::new_err(why.into()))
}

pub fn does_not_fit<T>(to: &Type) -> PyResult<T> {
    wrong(TypeError::DoesNotFit(to.clone()).to_string())
}

pub fn fitted(values: &ArrayRef, to: &Type) -> PyResult<ArrayRef> {
    to.fit(values).map_err(|e| PyValueError::new_err(e.to_string()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int,
    Float,
    Str,
    Bytes,
    Date,
    Time,
    DateTime,
    Decimal,
    List,
    Dict,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Bool => "bool",
            Kind::Int => "int",
            Kind::Float => "float",
            Kind::Str => "str",
            Kind::Bytes => "bytes",
            Kind::Date => "date",
            Kind::Time => "time",
            Kind::DateTime => "datetime",
            Kind::Decimal => "Decimal",
            Kind::List => "list",
            Kind::Dict => "dict",
        }
    }
}

fn is_a(value: &Bound<'_, PyAny>, class: &PyOnceLock<Py<PyType>>, module: &str, name: &str) -> PyResult<bool> {
    value.is_instance(class.import(value.py(), module, name)?)
}

fn kind(value: &Bound<'_, PyAny>) -> PyResult<Kind> {
    static DATETIME: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static DATE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static TIME: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static DECIMAL: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    Ok(if value.is_instance_of::<PyBool>() {
        Kind::Bool
    } else if value.is_instance_of::<PyInt>() {
        Kind::Int
    } else if value.is_instance_of::<PyFloat>() {
        Kind::Float
    } else if value.is_instance_of::<PyString>() {
        Kind::Str
    } else if value.is_instance_of::<PyBytes>() || value.is_instance_of::<PyByteArray>() {
        Kind::Bytes
    } else if value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>() {
        Kind::List
    } else if value.is_instance_of::<PyDict>() {
        Kind::Dict
    } else if is_a(value, &DATETIME, "datetime", "datetime")? {
        Kind::DateTime
    } else if is_a(value, &DATE, "datetime", "date")? {
        Kind::Date
    } else if is_a(value, &TIME, "datetime", "time")? {
        Kind::Time
    } else if is_a(value, &DECIMAL, "decimal", "Decimal")? {
        Kind::Decimal
    } else {
        return wrong(format!("a value is of type {}, which no column holds", value.get_type().name()?));
    })
}

pub type Cell<'py> = Option<(Kind, Bound<'py, PyAny>)>;

fn is_numpy(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    value.hasattr("__array_interface__")
}

fn cells<'py>(items: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>) -> PyResult<Vec<Cell<'py>>> {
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

fn told_by(cells: &[Cell<'_>]) -> PyResult<Type> {
    const DECLARE: &str = "declare the columns with returns=";
    let mut found: Option<Kind> = None;
    for (kind, _) in cells.iter().flatten() {
        found = Some(match found {
            None => *kind,
            Some(before) if before == *kind => before,
            Some(Kind::Int | Kind::Float) if matches!(kind, Kind::Int | Kind::Float) => Kind::Float,
            Some(before) => {
                return wrong(format!("it has both {} and {} values: {DECLARE}", before.name(), kind.name()));
            }
        });
    }
    Ok(match found {
        None => return wrong(format!("it has no values to tell its type: {DECLARE}")),
        Some(Kind::Bool) => Type::Boolean,
        Some(Kind::Int) => Type::Int(Int::I64),
        Some(Kind::Float) => Type::Float(Float::F64),
        Some(Kind::Str) => Type::Text,
        Some(Kind::Bytes) => Type::Binary,
        Some(Kind::Date) => Type::Date,
        Some(Kind::Time) => Type::Time,
        Some(Kind::Decimal) => Type::Decimal(Decimal::DEFAULT),
        Some(Kind::List) => Type::List(Box::new(told_by(&items_of(cells)?.1)?)),
        Some(Kind::Dict) => return wrong(format!("its dicts do not tell the types of their fields: {DECLARE}")),
        Some(Kind::DateTime) => {
            let mut zoned =
                cells.iter().flatten().map(|(_, value)| Ok::<_, PyErr>(!value.call_method0("utcoffset")?.is_none()));
            let first = zoned.next().unwrap_or(Ok(false))?;
            for other in zoned {
                if other? != first {
                    return wrong(format!("only some of its values have a timezone: {DECLARE}"));
                }
            }
            if first { Type::TimestampTz } else { Type::Timestamp(TimeUnit::Microsecond) }
        }
    })
}

/// How many items each list has, and all of them.
pub fn items_of<'py>(cells: &[Cell<'py>]) -> PyResult<(Vec<usize>, Vec<Cell<'py>>)> {
    let mut lengths = Vec::with_capacity(cells.len());
    let mut items = Vec::new();
    for cell in cells {
        let before = items.len();
        if let Some((_, list)) = cell {
            items.extend(self::cells(list.try_iter()?)?);
        }
        lengths.push(items.len() - before);
    }
    Ok((lengths, items))
}

pub fn each<'py, T>(
    cells: &[Cell<'py>],
    to: &Type,
    takes: &[Kind],
    value: impl Fn(Kind, &Bound<'py, PyAny>) -> PyResult<T>,
) -> PyResult<Vec<Option<T>>> {
    let one = |cell: &Cell<'py>| match cell {
        None => Ok(None),
        Some((kind, given)) if takes.contains(kind) => value(*kind, given).map(Some),
        Some((kind, _)) => wrong(format!("a value is of type {}, not a {to}", kind.name())),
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
        ('m', _) if to.is_some() => times_of_day(&array, &dtype)?,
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

fn unit_of(dtype: &Bound<'_, PyAny>) -> PyResult<String> {
    let (unit, count): (String, i64) =
        dtype.py().import("numpy")?.call_method1("datetime_data", (dtype,))?.extract()?;
    Ok(if count == 1 { unit } else { format!("{count}{unit}") })
}

fn counted(array: &Bound<'_, PyAny>, dtype: &str) -> PyResult<Vec<Option<i64>>> {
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

fn times_of_day(array: &Bound<'_, PyAny>, dtype: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let (unit, per_day) = match unit_of(dtype)?.as_str() {
        "h" | "m" | "s" | "ms" | "us" => (TimeUnit::Microsecond, DAY_US),
        "ns" => (TimeUnit::Nanosecond, DAY_US * 1000),
        unit => return wrong(format!("its values are in a unit that no TIME is in: {unit}")),
    };
    let nanos = unit == TimeUnit::Nanosecond;
    let counts = counted(array, if nanos { "m8[ns]" } else { "m8[us]" })?;
    if counts.iter().flatten().any(|count| !(0..per_day).contains(count)) {
        return does_not_fit(&Type::Time);
    }
    Ok(if nanos {
        Arc::new(Time64NanosecondArray::from(counts))
    } else {
        Arc::new(Time64MicrosecondArray::from(counts))
    })
}
