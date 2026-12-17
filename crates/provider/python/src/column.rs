//! Columns of Python values. What is wrong with one is told without the value: a client may read it that cannot see
//! the row.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array,
    Int64Array, ListArray, PrimitiveArray, StringArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use n6k_fusion_core::functions::sql_type;
use pyo3::buffer::{Element, PyBuffer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyByteArray, PyBytes, PyFloat, PyInt, PyList, PyString, PyTuple, PyType};

use crate::schema::{DECIMAL, TIME, TIMESTAMP, list_of, timestamp_tz};

/// Of all that a `DECIMAL(38, s)` holds, whatever `s` is.
const FINEST_DECIMAL: DataType = DataType::Decimal256(76, 38);
const DAY_US: i64 = 86_400_000_000;
/// `date(1970, 1, 1).toordinal()`
const EPOCH: i64 = 719_163;

fn wrong<T>(why: impl Into<String>) -> PyResult<T> {
    Err(PyValueError::new_err(why.into()))
}

fn does_not_fit<T>(to: &DataType) -> PyResult<T> {
    wrong(format!("a value does not fit exactly in a {}", sql_type(to)))
}

/// `values` as `to`, or an error if that would change one.
pub fn fitted(values: &ArrayRef, to: &DataType) -> PyResult<ArrayRef> {
    let from = values.data_type();
    if from == to {
        return Ok(Arc::clone(values));
    }
    if let DataType::Dictionary(_, held) = from {
        let held = cast(values, held).map_err(|e| PyValueError::new_err(e.to_string()))?;
        return fitted(&held, to);
    }
    if matches!((from, to), (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None))) {
        return wrong(format!("a {} is not a {}: it has a timezone", sql_type(from), sql_type(to)));
    }
    if !can_cast_types(from, to) {
        return wrong(format!("a {} is not a {}", sql_type(from), sql_type(to)));
    }
    let strict = CastOptions { safe: false, ..CastOptions::default() };
    let Ok(cast) = cast_with_options(values, to, &strict) else {
        return does_not_fit(to);
    };
    let same_as = |as_type: &DataType| {
        let (given, made) = (cast_with_options(values, as_type, &strict), cast_with_options(&cast, as_type, &strict));
        given.is_ok_and(|given| made.is_ok_and(|made| made == given))
    };
    let is_text = matches!(from, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let fits = match to {
        DataType::Utf8 => true,
        _ if from.is_floating() && to.is_floating() => true,
        // As text, 1.5 and 1.50 are not the same.
        DataType::Decimal128(..) if is_text => same_as(&FINEST_DECIMAL),
        _ => is_text || same_as(from),
    };
    if fits { Ok(cast) } else { does_not_fit(to) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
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

type Cell<'py> = Option<(Kind, Bound<'py, PyAny>)>;

fn is_numpy(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    value.hasattr("__array_interface__")
}

fn cells<'py>(items: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>) -> PyResult<Vec<Cell<'py>>> {
    items
        .map(|item| {
            let mut item = item?;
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
        })
        .collect()
}

/// A column, of the type `to` or else the one its values tell.
pub fn column(given: &Bound<'_, PyAny>, to: Option<&DataType>) -> PyResult<ArrayRef> {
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

fn told_by(cells: &[Cell<'_>]) -> PyResult<DataType> {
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
        Some(Kind::Bool) => DataType::Boolean,
        Some(Kind::Int) => DataType::Int64,
        Some(Kind::Float) => DataType::Float64,
        Some(Kind::Str) => DataType::Utf8,
        Some(Kind::Bytes) => DataType::Binary,
        Some(Kind::Date) => DataType::Date32,
        Some(Kind::Time) => TIME,
        Some(Kind::Decimal) => DECIMAL,
        Some(Kind::List) => list_of(told_by(&items_of(cells)?.1)?),
        Some(Kind::DateTime) => {
            let mut zoned =
                cells.iter().flatten().map(|(_, value)| Ok::<_, PyErr>(!value.call_method0("utcoffset")?.is_none()));
            let first = zoned.next().unwrap_or(Ok(false))?;
            for other in zoned {
                if other? != first {
                    return wrong(format!("only some of its values have a timezone: {DECLARE}"));
                }
            }
            if first { timestamp_tz() } else { TIMESTAMP }
        }
    })
}

/// How many items each list has, and all of them.
fn items_of<'py>(cells: &[Cell<'py>]) -> PyResult<(Vec<usize>, Vec<Cell<'py>>)> {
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

fn each<'py, T>(
    cells: &[Cell<'py>],
    to: &DataType,
    takes: &[Kind],
    value: impl Fn(Kind, &Bound<'py, PyAny>) -> PyResult<T>,
) -> PyResult<Vec<Option<T>>> {
    let one = |cell: &Cell<'py>| match cell {
        None => Ok(None),
        Some((kind, given)) if takes.contains(kind) => value(*kind, given).map(Some),
        Some((kind, _)) => wrong(format!("a value is of type {}, not a {}", kind.name(), sql_type(to))),
    };
    cells.iter().map(one).collect()
}

fn of_cells(cells: &[Cell<'_>], to: &DataType) -> PyResult<ArrayRef> {
    let values: ArrayRef = match to {
        DataType::Boolean => Arc::new(BooleanArray::from(each(cells, to, &[Kind::Bool], |_, v| v.extract::<bool>())?)),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let float = |kind, v: &Bound<'_, PyAny>| match v.extract::<f64>() {
                Ok(float) if kind != Kind::Int || v.eq(float)? => Ok(float),
                _ => does_not_fit(to),
            };
            Arc::new(Float64Array::from(each(cells, to, &[Kind::Float, Kind::Int], float)?))
        }
        to if to.is_integer() => {
            let int = |_, v: &Bound<'_, PyAny>| v.extract::<i64>().or_else(|_| does_not_fit(to));
            Arc::new(Int64Array::from(each(cells, to, &[Kind::Int], int)?))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            Arc::new(StringArray::from(each(cells, to, &[Kind::Str], |_, v| v.extract::<String>())?))
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            let bytes = each(cells, to, &[Kind::Bytes], |_, v| Ok(v.extract::<PyBackedBytes>()?))?;
            Arc::new(bytes.iter().map(Option::as_deref).collect::<BinaryArray>())
        }
        DataType::Date32 | DataType::Date64 => {
            Arc::new(Date32Array::from(each(cells, to, &[Kind::Date], |_, v| Ok(days(v)? as i32))?))
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            let time = |_, v: &Bound<'_, PyAny>| {
                if !v.getattr("tzinfo")?.is_none() {
                    return wrong("a value has a timezone, and a TIME has none");
                }
                time_of_day(v)
            };
            Arc::new(Time64MicrosecondArray::from(each(cells, to, &[Kind::Time], time)?))
        }
        DataType::Timestamp(_, zone) => {
            let moment = |_, v: &Bound<'_, PyAny>| moment(v, zone.is_some());
            let values = TimestampMicrosecondArray::from(each(cells, to, &[Kind::DateTime], moment)?);
            Arc::new(values.with_timezone_opt(zone.clone()))
        }
        DataType::Decimal128(precision, scale) => {
            let digits = |_, v: &Bound<'_, PyAny>| unscaled(v, *precision, *scale);
            let values = Decimal128Array::from(each(cells, to, &[Kind::Decimal, Kind::Int], digits)?);
            let sized = values.with_precision_and_scale(*precision, *scale);
            Arc::new(sized.map_err(|e| PyValueError::new_err(e.to_string()))?)
        }
        DataType::List(item) => {
            each(cells, to, &[Kind::List], |_, _| Ok(()))?;
            let (lengths, items) = items_of(cells)?;
            let items = of_cells(&items, item.data_type())?;
            let there = NullBuffer::from_iter(cells.iter().map(Option::is_some));
            let lists = ListArray::try_new(Arc::clone(item), OffsetBuffer::from_lengths(lengths), items, Some(there));
            Arc::new(lists.map_err(|e| PyValueError::new_err(e.to_string()))?)
        }
        _ => return wrong(format!("a {} column cannot be made of Python values", sql_type(to))),
    };
    fitted(&values, to)
}

/// Since 1970.
fn days(date: &Bound<'_, PyAny>) -> PyResult<i64> {
    Ok(date.call_method0("toordinal")?.extract::<i64>()? - EPOCH)
}

/// In microseconds.
fn time_of_day(of: &Bound<'_, PyAny>) -> PyResult<i64> {
    let part = |name| of.getattr(name)?.extract::<i64>();
    let seconds = (part("hour")? * 60 + part("minute")?) * 60 + part("second")?;
    Ok(seconds * 1_000_000 + part("microsecond")?)
}

/// In microseconds since 1970, in UTC if it is to have a timezone.
fn moment(value: &Bound<'_, PyAny>, zoned: bool) -> PyResult<i64> {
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

fn unscaled(value: &Bound<'_, PyAny>, precision: u8, scale: i8) -> PyResult<i128> {
    let shown: String =
        value.call_method1("__format__", (if value.is_instance_of::<PyInt>() { "d" } else { "f" },))?.extract()?;
    let (negative, digits) = shown.strip_prefix('-').map_or((false, shown.as_str()), |digits| (true, digits));
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    if !whole.bytes().all(|b| b.is_ascii_digit()) {
        return wrong("a value is NaN or infinite, and no DECIMAL is");
    }
    let (part, scale) = (part.trim_end_matches('0'), scale.max(0) as usize);
    if part.len() > scale {
        return wrong(format!("a value has more than {scale} decimal places"));
    }
    let digits = format!("{whole}{part:0<scale$}");
    let digits = digits.trim_start_matches('0');
    if digits.len() > precision as usize {
        return wrong(format!("a value has too many digits for a DECIMAL({precision},{scale})"));
    }
    let value: i128 = if digits.is_empty() { 0 } else { digits.parse().expect("at most 38 digits") };
    Ok(if negative { -value } else { value })
}

/// `None` where its `tolist` is to be read instead.
fn of_numpy(array: &Bound<'_, PyAny>, to: Option<&DataType>) -> PyResult<Option<ArrayRef>> {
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
    let fits = |to: &DataType| match kind {
        'b' => matches!(to, DataType::Boolean),
        'i' | 'u' => to.is_numeric(),
        'f' => to.is_floating(),
        'M' => matches!(to, DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None)),
        'm' => matches!(to, DataType::Time32(_) | DataType::Time64(_)),
        _ => true,
    };
    if let Some(to) = to.filter(|to| !fits(to)) {
        return wrong(format!("its values are of type {}, not a {}", dtype.str()?, sql_type(to)));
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
            let day = |day: i64| i32::try_from(day).or_else(|_| does_not_fit(&DataType::Date32));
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
        return does_not_fit(&TIME);
    }
    Ok(if nanos {
        Arc::new(Time64NanosecondArray::from(counts))
    } else {
        Arc::new(Time64MicrosecondArray::from(counts))
    })
}
