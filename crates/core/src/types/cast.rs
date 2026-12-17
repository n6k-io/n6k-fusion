use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, UInt64Array};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options, take};
use datafusion::arrow::datatypes::{DataType, Field, Float32Type, Float64Type, TimeUnit};

use super::{Type, TypeError};

/// Of all that a `DECIMAL(38, s)` holds, whatever `s` is.
const FINEST_DECIMAL: DataType = DataType::Decimal256(76, 38);

/// Changes no value, but that a `DOUBLE` as a `FLOAT`, and a text as either, is the nearest there is.
#[derive(Clone, Debug)]
pub struct Cast {
    from: Type,
    to: Type,
}

impl Cast {
    pub fn new(from: &Type, to: &Type) -> Result<Self, TypeError> {
        if castable(from, to) {
            Ok(Self { from: from.clone(), to: to.clone() })
        } else {
            Err(TypeError::NoCast { from: from.clone(), to: to.clone() })
        }
    }

    /// `values` are of the type it is from, in any layout `Type::try_from` takes for it.
    pub fn apply(&self, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        converted(&self.from, &self.to, values).ok_or_else(|| TypeError::DoesNotFit(self.to.clone()))
    }
}

impl Type {
    /// `values` as this, or an error if that would change one.
    pub fn fit(&self, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        self.fit_of(&Field::new("", values.data_type().clone(), true), values)
    }

    /// `fit`, of values whose field may say more than how they are held.
    pub(super) fn fit_of(&self, field: &Field, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        if holds_no_value(values.data_type()) {
            return strict(values, &self.into()).ok_or_else(|| TypeError::DoesNotFit(self.clone()));
        }
        Cast::new(&Type::try_from(field)?, self)?.apply(values)
    }
}

/// Only NULLs, or lists of them: those are of any type.
fn holds_no_value(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null => true,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            holds_no_value(item.data_type())
        }
        _ => false,
    }
}

fn castable(from: &Type, to: &Type) -> bool {
    match (from, to) {
        _ if from == to => true,
        (Type::List(from), Type::List(to)) => castable(from, to),
        // Arrow would make a list of the one value.
        (_, Type::List(_)) | (Type::TimestampTz, Type::Timestamp(_)) => false,
        _ => can_cast_types(&from.into(), &to.into()),
    }
}

fn strict(values: &dyn Array, to: &DataType) -> Option<ArrayRef> {
    cast_with_options(values, to, &CastOptions { safe: false, ..CastOptions::default() }).ok()
}

/// `None` if a value does not fit.
fn converted(from: &Type, to: &Type, values: &ArrayRef) -> Option<ArrayRef> {
    let wanted = DataType::from(to);
    if *values.data_type() == wanted {
        return Some(Arc::clone(values));
    }
    let values = &plain(from, values)?;
    if let (Type::List(from), Type::List(to)) = (from, to) {
        return converted_list(from, to, values);
    }
    let made = strict(values, &wanted)?;
    let same_as = |as_type: &DataType| Some(*strict(values, as_type)? == *strict(&made, as_type)?);
    let fits = match (from, to) {
        (_, Type::Text) => true,
        (Type::Text, Type::Float(_)) => infinite(&made)? == says_infinity(values)?,
        (Type::Float(_), Type::Float(_)) => infinite(&made)? == infinite(values)?,
        // As text, 1.5 and 1.50 are not the same.
        (Type::Text, Type::Decimal(_)) => same_as(&FINEST_DECIMAL)?,
        (Type::Text, Type::Date | Type::Time | Type::Timestamp(_) | Type::TimestampTz) => {
            strict(values, &DataType::Utf8)?.as_string::<i32>().iter().flatten().all(|text| moment_fits(text, to))
        }
        (Type::Text, _) => true,
        _ => same_as(values.data_type())?,
    };
    fits.then_some(made)
}

/// `values` in a layout Arrow casts as what they are.
fn plain(of: &Type, values: &ArrayRef) -> Option<ArrayRef> {
    match (of, values.data_type()) {
        (_, DataType::Dictionary(_, held)) => plain(of, &strict(values, held)?),
        // `arrow.bool8`: any number but 0 is true.
        (Type::Boolean, DataType::Int8) => strict(values, &DataType::Boolean),
        (Type::Binary, DataType::FixedSizeBinary(_)) => strict(values, &DataType::Binary),
        // Arrow takes a date from the zone's own clock.
        (_, DataType::Timestamp(unit, Some(_))) => strict(values, &DataType::Timestamp(*unit, Some("UTC".into()))),
        _ => Some(Arc::clone(values)),
    }
}

fn converted_list(from: &Type, to: &Type, values: &ArrayRef) -> Option<ArrayRef> {
    let lists = match values.data_type() {
        DataType::List(_) => Arc::clone(values),
        DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            strict(values, &DataType::List(Arc::clone(item)))?
        }
        _ => return None,
    };
    // Leaves out what is under a NULL or outside a slice: it is of no row, and need not fit.
    let lists = take(&lists, &UInt64Array::from_iter_values(0..lists.len() as u64), None).ok()?;
    let lists = lists.as_list::<i32>();
    let items = converted(from, to, lists.values())?;
    let item = Arc::new(Field::new("item", items.data_type().clone(), true));
    Some(Arc::new(ListArray::try_new(item, lists.offsets().clone(), items, lists.nulls().cloned()).ok()?))
}

/// Which values are.
fn infinite(floats: &ArrayRef) -> Option<Vec<bool>> {
    Some(match floats.data_type() {
        DataType::Float32 => {
            floats.as_primitive::<Float32Type>().iter().map(|v| v.is_some_and(f32::is_infinite)).collect()
        }
        DataType::Float64 => {
            floats.as_primitive::<Float64Type>().iter().map(|v| v.is_some_and(f64::is_infinite)).collect()
        }
        _ => return None,
    })
}

fn says_infinity(texts: &ArrayRef) -> Option<Vec<bool>> {
    let says = |text: Option<&str>| text.is_some_and(|text| text.to_ascii_lowercase().contains("inf"));
    Some(strict(texts, &DataType::Utf8)?.as_string::<i32>().iter().map(says).collect())
}

/// Whether `to` holds all that a text Arrow has read as one says: it drops the rest.
fn moment_fits(text: &str, to: &Type) -> bool {
    let text = text.trim();
    let clock = text.split_once(['T', 't', ' ']).map_or("", |(_, clock)| clock);
    let digits = match to {
        Type::Date => return clock.chars().all(|c| matches!(c, '0' | ':' | '.')),
        // One with an offset would be moved to UTC.
        Type::Timestamp(_) if !clock.chars().all(|c| matches!(c, '0'..='9' | ':' | '.')) => return false,
        Type::Timestamp(TimeUnit::Second) => 0,
        Type::Timestamp(TimeUnit::Millisecond) => 3,
        Type::Timestamp(TimeUnit::Nanosecond) => 9,
        _ => 6,
    };
    let fraction = text.split_once('.').map_or("", |(_, fraction)| fraction);
    let end = fraction.find(|c: char| !c.is_ascii_digit()).unwrap_or(fraction.len());
    fraction[..end].trim_end_matches('0').len() <= digits
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray, FixedSizeBinaryArray, Float32Array,
        Float64Array, Int8Array, Int32Array, Int64Array, LargeListArray, StringArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{Int8Type, Int64Type};

    use super::*;

    fn cast(values: impl Array + 'static, to: &str) -> Result<ArrayRef, TypeError> {
        let values: ArrayRef = Arc::new(values);
        let from = Type::try_from(&Field::new("c", values.data_type().clone(), true))?;
        Cast::new(&from, &to.parse()?)?.apply(&values)
    }

    #[track_caller]
    fn fits(values: impl Array + 'static, to: &str, expected: impl Array + 'static) {
        assert_eq!(cast(values, to).unwrap().as_ref(), &expected as &dyn Array);
    }

    #[track_caller]
    fn does_not_fit(values: impl Array + 'static, to: &str) {
        assert_eq!(cast(values, to).unwrap_err(), TypeError::DoesNotFit(to.parse().unwrap()));
    }

    fn text(value: &str) -> StringArray {
        StringArray::from(vec![Some(value), None])
    }

    fn decimals(values: Vec<Option<i128>>, precision: u8, scale: i8) -> Decimal128Array {
        Decimal128Array::from(values).with_precision_and_scale(precision, scale).unwrap()
    }

    #[test]
    fn numbers() {
        fits(Int64Array::from(vec![Some(127), None]), "TINYINT", Int8Array::from(vec![Some(127), None]));
        does_not_fit(Int64Array::from(vec![128]), "TINYINT");
        does_not_fit(Int64Array::from(vec![-1]), "UBIGINT");
        fits(Float64Array::from(vec![2.0]), "BIGINT", Int64Array::from(vec![2]));
        does_not_fit(Float64Array::from(vec![1.5]), "BIGINT");
        fits(Int64Array::from(vec![1 << 53]), "DOUBLE", Float64Array::from(vec![9007199254740992.0]));
        does_not_fit(Int64Array::from(vec![(1 << 53) + 1]), "DOUBLE");
        does_not_fit(Int64Array::from(vec![i64::MAX]), "DOUBLE");
        fits(decimals(vec![Some(150), None], 5, 2), "DECIMAL(5,1)", decimals(vec![Some(15), None], 5, 1));
        does_not_fit(decimals(vec![Some(125)], 5, 2), "DECIMAL(5,1)");
        does_not_fit(decimals(vec![Some(12345)], 5, 0), "DECIMAL(4,0)");
    }

    #[test]
    fn floats_are_the_nearest_but_stay_finite() {
        fits(Float64Array::from(vec![Some(0.1), None]), "FLOAT", Float32Array::from(vec![Some(0.1), None]));
        fits(Float64Array::from(vec![f64::INFINITY]), "FLOAT", Float32Array::from(vec![f32::INFINITY]));
        does_not_fit(Float64Array::from(vec![1e300]), "FLOAT");
        fits(text("0.1"), "DOUBLE", Float64Array::from(vec![Some(0.1), None]));
        fits(text("-inf"), "DOUBLE", Float64Array::from(vec![Some(f64::NEG_INFINITY), None]));
        does_not_fit(text("1e999"), "DOUBLE");
    }

    #[test]
    fn moments() {
        let micros = |value| TimestampMicrosecondArray::from(vec![Some(value), None]);
        fits(TimestampNanosecondArray::from(vec![Some(1000), None]), "TIMESTAMP", micros(1));
        does_not_fit(TimestampNanosecondArray::from(vec![1]), "TIMESTAMP");
        does_not_fit(micros(1), "TIMESTAMP_S");
        // The year 3000.
        does_not_fit(TimestampSecondArray::from(vec![32_503_680_000]), "TIMESTAMP_NS");
        does_not_fit(Date32Array::from(vec![376_200]), "TIMESTAMP_NS");
        does_not_fit(Time64NanosecondArray::from(vec![1]), "TIME");
        fits(micros(86_400_000_000), "DATE", Date32Array::from(vec![Some(1), None]));
        does_not_fit(micros(1), "DATE");
        let zoned = TimestampNanosecondArray::from(vec![1000]).with_timezone("America/New_York");
        fits(zoned, "TIMESTAMPTZ", TimestampMicrosecondArray::from(vec![1]).with_timezone("UTC"));
        does_not_fit(TimestampNanosecondArray::from(vec![1]).with_timezone("UTC"), "TIMESTAMPTZ");
        let midnight_there = TimestampMicrosecondArray::from(vec![5 * 3_600_000_000]).with_timezone("America/New_York");
        does_not_fit(midnight_there, "DATE");
    }

    #[test]
    fn texts() {
        fits(text("12"), "BIGINT", Int64Array::from(vec![Some(12), None]));
        does_not_fit(text("1.5"), "BIGINT");
        does_not_fit(text("x"), "BIGINT");
        fits(text("1.500"), "DECIMAL(5,2)", decimals(vec![Some(150), None], 5, 2));
        does_not_fit(text("1.005"), "DECIMAL(5,2)");
        let micros = |value| TimestampMicrosecondArray::from(vec![Some(value), None]);
        fits(text("1970-01-01 00:00:00.000001000"), "TIMESTAMP", micros(1));
        does_not_fit(text("1970-01-01 00:00:00.000001001"), "TIMESTAMP");
        fits(text("3000-01-01"), "TIMESTAMP", micros(32_503_680_000_000_000));
        does_not_fit(text("1970-01-01T00:00:00+02:00"), "TIMESTAMP");
        fits(text("1970-01-01T02:00:00+02:00"), "TIMESTAMPTZ", micros(0).with_timezone("UTC"));
        does_not_fit(text("1970-01-01T00:00:00.0000001Z"), "TIMESTAMPTZ");
        does_not_fit(text("00:00:00.0000001"), "TIME");
        fits(text("1970-01-02"), "DATE", Date32Array::from(vec![Some(1), None]));
        does_not_fit(text("1970-01-02 03:04:05"), "DATE");
    }

    #[test]
    fn layouts() {
        let dictionary: DictionaryArray<Int8Type> = vec![Some("a"), None, Some("a")].into_iter().collect();
        fits(dictionary, "VARCHAR", StringArray::from(vec![Some("a"), None, Some("a")]));
        let fixed = FixedSizeBinaryArray::try_from_iter([b"ab", b"cd"].into_iter()).unwrap();
        fits(fixed, "BLOB", BinaryArray::from(vec![&b"ab"[..], b"cd"]));
        let bool8: ArrayRef = Arc::new(Int8Array::from(vec![Some(0), Some(2), None]));
        let made = Cast::new(&Type::Boolean, &Type::Boolean).unwrap().apply(&bool8).unwrap();
        assert_eq!(made.as_ref(), &BooleanArray::from(vec![Some(false), Some(true), None]) as &dyn Array);
    }

    #[test]
    fn lists() {
        let list = |items: Vec<Option<Vec<Option<i64>>>>| ListArray::from_iter_primitive::<Int64Type, _, _>(items);
        let made = cast(list(vec![Some(vec![Some(1), None]), None, Some(vec![])]), "INTEGER[]").unwrap();
        assert_eq!(*made.data_type(), DataType::from(&"INTEGER[]".parse::<Type>().unwrap()));
        let made = made.as_list::<i32>();
        assert_eq!(made.value(0).as_ref(), &Int32Array::from(vec![Some(1), None]) as &dyn Array);
        assert!(made.is_null(1) && made.value(2).is_empty());
        does_not_fit(list(vec![Some(vec![Some(1 << 40)])]), "INTEGER[]");
        let floats = ListArray::from_iter_primitive::<Float64Type, _, _>(vec![Some(vec![Some(0.1)])]);
        assert!(cast(floats, "FLOAT[]").is_ok());
        let large = LargeListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)])]);
        assert_eq!(cast(large, "BIGINT[]").unwrap().as_ref(), &list(vec![Some(vec![Some(1)])]) as &dyn Array);
    }

    #[test]
    fn items_of_no_row_need_not_fit() {
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let items = Arc::new(Int64Array::from(vec![1 << 40, 1, 1 << 40]));
        let nulls = NullBuffer::from(vec![false, true, true]);
        let lists = ListArray::new(item, OffsetBuffer::from_lengths([1, 1, 1]), items, Some(nulls));
        let made = cast(lists.slice(0, 2), "INTEGER[]").unwrap();
        assert_eq!(made.as_list::<i32>().value(1).as_ref(), &Int32Array::from(vec![1]) as &dyn Array);
    }

    #[test]
    fn types_that_do_not_cast() {
        for (from, to) in [
            ("TIMESTAMPTZ", "TIMESTAMP"),
            ("BIGINT", "BIGINT[]"),
            ("VARCHAR", "VARCHAR[]"),
            ("TIMESTAMPTZ[]", "TIMESTAMP[]"),
            ("DATE", "BOOLEAN"),
        ] {
            let (from, to): (Type, Type) = (from.parse().unwrap(), to.parse().unwrap());
            assert_eq!(Cast::new(&from, &to).unwrap_err(), TypeError::NoCast { from, to });
        }
    }
}
