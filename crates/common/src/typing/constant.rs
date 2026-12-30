//! A constant of a plan, as an array of one.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray, StringArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{Field, IntervalMonthDayNano};
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_protocol::substrait::proto::expression::Literal;
use n6k_fusion_protocol::substrait::proto::expression::literal::interval_day_to_second::PrecisionMode;
use n6k_fusion_protocol::substrait::proto::expression::literal::{
    IntervalDayToSecond, IntervalYearToMonth, LiteralType,
};

use super::{Expr, Is};
use crate::types::{Type, list_of, of_substrait};

/// The variation of an integer without a sign, as `in_plan` has it.
const UNSIGNED: u32 = 1;

/// `values`, whose Arrow type may be another layout of the type they are of.
fn held(values: ArrayRef) -> Result<Expr, Error> {
    let field = Field::new("", values.data_type().clone(), true);
    let of = Type::try_from(&field)?;
    let value = of.fit_of(&field, &values)?;
    Ok(Expr::new(of, Is::Constant(value)))
}

fn nanoseconds(of: &IntervalDayToSecond) -> Result<i64, Error> {
    #[expect(deprecated)]
    let places = match of.precision_mode {
        Some(PrecisionMode::Precision(places)) => u32::try_from(places).ok().filter(|places| *places <= 9),
        Some(PrecisionMode::Microseconds(micros)) => {
            let nanos = i64::from(of.seconds) * 1_000_000_000 + i64::from(micros) * 1000;
            return Ok(nanos);
        }
        None => Some(0),
    };
    let places = places.ok_or_else(|| Error::invalid("an interval of no precision there is"))?;
    let part = of.subseconds.checked_mul(10i64.pow(9 - places));
    let whole = i64::from(of.seconds) * 1_000_000_000;
    part.and_then(|part| whole.checked_add(part)).ok_or_else(|| Error::invalid("an interval out of range"))
}

fn interval(months: Option<&IntervalYearToMonth>, rest: Option<&IntervalDayToSecond>) -> Result<ArrayRef, Error> {
    let months = months.map_or(Some(0), |of| of.years.checked_mul(12)?.checked_add(of.months));
    let months = months.ok_or_else(|| Error::invalid("an interval out of range"))?;
    let nanos = rest.map(nanoseconds).transpose()?.unwrap_or_default();
    let of = IntervalMonthDayNano::new(months, rest.map_or(0, |of| of.days), nanos);
    Ok(Arc::new(IntervalMonthDayNanoArray::from(vec![of])))
}

#[expect(deprecated)]
pub(super) fn constant(literal: &Literal) -> Result<Expr, Error> {
    let kind = literal.literal_type.as_ref().ok_or_else(|| Error::invalid("a constant that is none"))?;
    let unsigned = literal.type_variation_reference == UNSIGNED;
    let precision = |of: i32| Error::invalid(format!("a constant of a precision of {of}"));
    held(match kind {
        LiteralType::Null(of) => return Ok(Expr::new(of_substrait(of)?, Is::Null)),
        LiteralType::Boolean(is) => Arc::new(BooleanArray::from(vec![*is])),
        // An integer's variation says how its bits are read.
        LiteralType::I8(of) if unsigned => Arc::new(UInt8Array::from(vec![*of as u8])),
        LiteralType::I8(of) => Arc::new(Int8Array::from(vec![*of as i8])),
        LiteralType::I16(of) if unsigned => Arc::new(UInt16Array::from(vec![*of as u16])),
        LiteralType::I16(of) => Arc::new(Int16Array::from(vec![*of as i16])),
        LiteralType::I32(of) if unsigned => Arc::new(UInt32Array::from(vec![*of as u32])),
        LiteralType::I32(of) => Arc::new(Int32Array::from(vec![*of])),
        LiteralType::I64(of) if unsigned => Arc::new(UInt64Array::from(vec![*of as u64])),
        LiteralType::I64(of) => Arc::new(Int64Array::from(vec![*of])),
        LiteralType::Fp32(of) => Arc::new(Float32Array::from(vec![*of])),
        LiteralType::Fp64(of) => Arc::new(Float64Array::from(vec![*of])),
        LiteralType::String(of) | LiteralType::FixedChar(of) => Arc::new(StringArray::from(vec![of.as_str()])),
        LiteralType::VarChar(of) => Arc::new(StringArray::from(vec![of.value.as_str()])),
        LiteralType::Binary(of) | LiteralType::FixedBinary(of) => Arc::new(BinaryArray::from(vec![&of[..]])),
        LiteralType::Date(of) => Arc::new(Date32Array::from(vec![*of])),
        LiteralType::Time(of) => Arc::new(Time64MicrosecondArray::from(vec![*of])),
        LiteralType::Timestamp(of) => Arc::new(TimestampMicrosecondArray::from(vec![*of])),
        LiteralType::TimestampTz(of) => Arc::new(TimestampMicrosecondArray::from(vec![*of]).with_timezone("UTC")),
        LiteralType::PrecisionTime(of) => {
            let short = || i32::try_from(of.value).map_err(|_| Error::invalid("a time out of range"));
            match of.precision {
                0 => Arc::new(Time32SecondArray::from(vec![short()?])),
                3 => Arc::new(Time32MillisecondArray::from(vec![short()?])),
                6 => Arc::new(Time64MicrosecondArray::from(vec![of.value])),
                9 => Arc::new(Time64NanosecondArray::from(vec![of.value])),
                other => return Err(precision(other)),
            }
        }
        LiteralType::PrecisionTimestamp(of) => match of.precision {
            0 => Arc::new(TimestampSecondArray::from(vec![of.value])),
            3 => Arc::new(TimestampMillisecondArray::from(vec![of.value])),
            6 => Arc::new(TimestampMicrosecondArray::from(vec![of.value])),
            9 => Arc::new(TimestampNanosecondArray::from(vec![of.value])),
            other => return Err(precision(other)),
        },
        LiteralType::PrecisionTimestampTz(of) => match of.precision {
            0 => Arc::new(TimestampSecondArray::from(vec![of.value]).with_timezone("UTC")),
            3 => Arc::new(TimestampMillisecondArray::from(vec![of.value]).with_timezone("UTC")),
            6 => Arc::new(TimestampMicrosecondArray::from(vec![of.value]).with_timezone("UTC")),
            9 => Arc::new(TimestampNanosecondArray::from(vec![of.value]).with_timezone("UTC")),
            other => return Err(precision(other)),
        },
        LiteralType::Decimal(of) => {
            let size = u8::try_from(of.precision).ok().zip(i8::try_from(of.scale).ok());
            let bytes = <[u8; 16]>::try_from(&of.value[..]).ok();
            let wrong = || Error::invalid("a decimal constant that is none");
            let ((precision, scale), bytes) = size.zip(bytes).ok_or_else(wrong)?;
            let value = Decimal128Array::from(vec![i128::from_le_bytes(bytes)]);
            let value = value.with_precision_and_scale(precision, scale).map_err(|_| wrong())?;
            value.validate_decimal_precision(precision).map_err(|_| wrong())?;
            Arc::new(value)
        }
        LiteralType::IntervalYearToMonth(of) => interval(Some(of), None)?,
        LiteralType::IntervalDayToSecond(of) => interval(None, Some(of))?,
        LiteralType::IntervalCompound(of) => {
            interval(of.interval_year_to_month.as_ref(), of.interval_day_to_second.as_ref())?
        }
        LiteralType::Uuid(of) => {
            let value = FixedSizeBinaryArray::try_from_iter(std::iter::once(&of[..]));
            let value: ArrayRef = Arc::new(value.map_err(|_| Error::invalid("a uuid constant that is none"))?);
            if of.len() != 16 {
                return Err(Error::invalid("a uuid constant that is none"));
            }
            return Ok(Expr::new(Type::Uuid, Is::Constant(value)));
        }
        LiteralType::List(of) => return list(&of.values),
        LiteralType::EmptyList(of) => {
            let item = of.r#type.as_ref().ok_or_else(|| Error::invalid("a list of no type"))?;
            return listed(of_substrait(item)?, Vec::new());
        }
        LiteralType::Map(_) | LiteralType::EmptyMap(_) => return Err(none_of("map")),
        LiteralType::Struct(_) => return Err(none_of("struct")),
        LiteralType::UserDefined(_) => return Err(none_of("user-defined")),
    })
}

fn list(values: &[Literal]) -> Result<Expr, Error> {
    let items = values.iter().map(constant).collect::<Result<Vec<_>, _>>()?;
    let first = items.iter().find(|item| !matches!(item.is, Is::Null)).or(items.first());
    let of = first.ok_or_else(|| Error::invalid("a list of no type"))?.of.clone();
    let mut held = Vec::with_capacity(items.len());
    for item in items {
        held.push(match item.is {
            Is::Null => None,
            Is::Constant(value) if item.of == of => Some(value),
            _ => return Err(Error::invalid("a list of more than one type")),
        });
    }
    listed(of, held)
}

fn listed(item: Type, held: Vec<Option<ArrayRef>>) -> Result<Expr, Error> {
    let (of, value) = list_of(&item, held).ok_or_else(|| Error::invalid("a list constant that is none"))?;
    Ok(Expr::new(of, Is::Constant(value)))
}

fn none_of(what: &str) -> Error {
    Error::not_implemented(format!("n6k-fusion does not serve {what} constants yet"))
}

/// `value` cast to `to`. A client says most constants as a cast of their text.
pub(super) fn cast(value: Expr, to: Type) -> Result<Expr, Error> {
    if value.of == to {
        return Ok(value);
    }
    match &value.is {
        Is::Null => return Ok(Expr::new(to, Is::Null)),
        Is::Constant(held) if value.of == Type::Text => {
            use arrow::array::AsArray;
            let made = to.read_constant(held.as_string::<i32>().value(0))?;
            return Ok(Expr::new(to, Is::Constant(made)));
        }
        Is::Constant(held) => {
            if let Ok(made) = to.fit_from(&value.of, held) {
                return Ok(Expr::new(to, Is::Constant(made)));
            }
        }
        _ => {}
    }
    crate::types::Cast::new(&value.of, &to)?;
    Ok(Expr::new(to, Is::Cast(Box::new(value))))
}
