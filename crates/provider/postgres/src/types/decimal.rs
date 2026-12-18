use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Float64Array};
use datafusion::arrow::datatypes::{DataType, Decimal128Type};
use n6k_fusion_core::types::{Decimal, Float, Type};
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

impl InPostgres for Decimal {
    /// One too large, or of no size, is served as a double.
    fn from_base(base: &str, modifier: i32) -> Option<Base> {
        let served = || match decimal(modifier) {
            Some(size) => Base::plain(Type::Decimal(size), "numeric"),
            None => Base { of: Type::Float(Float::F64), cast: Some("double precision"), name: Some("numeric") },
        };
        (base == "numeric").then(served)
    }

    fn decode(sent: &PgType, wanted: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        (*sent == PgType::NUMERIC).then(|| decode_numerics(wanted, values))
    }

    /// Held in 128 bits.
    fn sendable(&self) -> Option<Type> {
        (self.precision() <= Decimal::DUCKDB).then_some(Type::Decimal(*self))
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let scale = u32::from(self.scale());
        let values = values.as_primitive::<Decimal128Type>().iter();
        Ok(Items::new((PgType::NUMERIC_ARRAY, PgType::NUMERIC), values, move |v| Ok(postgres_numeric(v, scale))))
    }
}

/// `numeric(p, s)`'s modifier is `((p << 16) | s) + 4`, with `s` in 11 bits, signed.
fn decimal(modifier: i32) -> Option<Decimal> {
    let packed = modifier.checked_sub(4).filter(|m| *m >= 0)?;
    let precision = (packed >> 16) & 0xffff;
    let scale = ((packed & 0x7ff) ^ 1024) - 1024;
    Decimal::new(precision.try_into().ok()?, scale.try_into().ok()?).filter(|size| size.precision() <= Decimal::DUCKDB)
}

fn decode_numerics(wanted: &DataType, values: &[Option<&[u8]>]) -> CodecResult<ArrayRef> {
    let (precision, scale) = match wanted {
        DataType::Decimal128(precision, scale) => (*precision, *scale),
        wanted if wanted.is_integer() => (38, 0),
        _ => return Ok(Arc::new(Float64Array::from(each(values, numeric_to_f64)?))),
    };
    let places = u32::try_from(scale).map_err(|_| format!("a numeric of scale {scale}"))?;
    let array = Decimal128Array::from(each(values, |v| numeric(v, places))?)
        .with_precision_and_scale(precision, scale)
        .map_err(|e| e.to_string())?;
    array.validate_decimal_precision(precision).map_err(|e| e.to_string())?;
    Ok(Arc::new(array))
}

struct Numeric {
    negative: bool,
    /// Base 10000, the first worth `10000^weight`.
    digits: Vec<i16>,
    weight: i32,
}

fn numeric_parts(raw: &[u8]) -> CodecResult<Numeric> {
    let word = |i: usize| -> CodecResult<[u8; 2]> { fixed(raw.get(2 * i..2 * i + 2).ok_or("a truncated numeric")?) };
    let negative = match u16::from_be_bytes(word(2)?) {
        0x0000 => false,
        0x4000 => true,
        0xC000 => return Err("NaN, which a DECIMAL cannot hold".to_owned()),
        _ => return Err("an infinite numeric, which a DECIMAL cannot hold".to_owned()),
    };
    let count = u16::from_be_bytes(word(0)?) as usize;
    Ok(Numeric {
        negative,
        digits: (0..count).map(|i| word(4 + i).map(i16::from_be_bytes)).collect::<CodecResult<_>>()?,
        weight: i32::from(i16::from_be_bytes(word(1)?)),
    })
}

fn numeric(raw: &[u8], scale: u32) -> CodecResult<i128> {
    let too_big = || "a numeric of more than 38 digits".to_owned();
    let parts = numeric_parts(raw)?;
    let mut total: i128 = 0;
    for (i, digit) in parts.digits.iter().enumerate() {
        let exponent = 4 * (parts.weight - i as i32) + scale as i32;
        let digit = i128::from(*digit);
        let term = if exponent >= 0 {
            10i128.checked_pow(exponent as u32).and_then(|p| p.checked_mul(digit)).ok_or_else(too_big)?
        } else {
            let divisor = 10i128.checked_pow(exponent.unsigned_abs()).ok_or_else(too_big)?;
            if digit % divisor != 0 {
                return Err(format!("a numeric with more than {scale} decimal places"));
            }
            digit / divisor
        };
        total = total.checked_add(term).ok_or_else(too_big)?;
    }
    Ok(if parts.negative { -total } else { total })
}

fn numeric_to_f64(raw: &[u8]) -> CodecResult<f64> {
    let parts = numeric_parts(raw)?;
    let digits: String = parts.digits.iter().map(|d| format!("{d:04}")).collect();
    let exponent = 4 * (parts.weight + 1 - parts.digits.len() as i32);
    let sign = if parts.negative { "-" } else { "" };
    format!("{sign}0{digits}e{exponent}").parse().map_err(|e| format!("{e}"))
}

/// `value / 10^scale`, in base 10000 around the decimal point.
fn postgres_numeric(value: i128, scale: u32) -> Vec<u8> {
    let digits = value.unsigned_abs().to_string();
    let places = scale as usize;
    let digits = format!("{digits:0>width$}", width = places + 1);
    let (whole, fraction) = digits.split_at(digits.len() - places);
    let whole = format!("{}{whole}", "0".repeat((4 - whole.len() % 4) % 4));
    let fraction = format!("{fraction}{}", "0".repeat((4 - fraction.len() % 4) % 4));
    let groups: Vec<i16> = format!("{whole}{fraction}")
        .as_bytes()
        .chunks(4)
        .map(|g| g.iter().fold(0, |n, d| n * 10 + i16::from(d - b'0')))
        .collect();
    let leading = groups.iter().take_while(|g| **g == 0).count();
    let trailing = groups[leading..].iter().rev().take_while(|g| **g == 0).count();
    let kept = &groups[leading..groups.len() - trailing];
    let weight = (whole.len() / 4) as i16 - 1 - leading as i16;
    let mut raw = Vec::new();
    raw.extend((kept.len() as i16).to_be_bytes());
    raw.extend(if kept.is_empty() { 0 } else { weight }.to_be_bytes());
    raw.extend(if value < 0 { 0x4000u16 } else { 0 }.to_be_bytes());
    raw.extend((scale as i16).to_be_bytes());
    kept.iter().for_each(|g| raw.extend(g.to_be_bytes()));
    raw
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(negative: bool, weight: i16, digits: &[i16]) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend((digits.len() as u16).to_be_bytes());
        raw.extend(weight.to_be_bytes());
        raw.extend(if negative { 0x4000u16 } else { 0 }.to_be_bytes());
        raw.extend(0u16.to_be_bytes());
        digits.iter().for_each(|d| raw.extend(d.to_be_bytes()));
        raw
    }

    #[test]
    fn numerics() {
        assert_eq!(numeric(&wire(false, 0, &[]), 2), Ok(0));
        assert_eq!(numeric(&wire(true, 1, &[1, 2345, 6700]), 2), Ok(-1_234_567));
        assert_eq!(numeric(&wire(false, -1, &[5]), 4), Ok(5));
        assert_eq!(numeric(&wire(false, 2, &[3]), 0), Ok(300_000_000));
        assert!(numeric(&wire(false, -1, &[5]), 2).is_err());
        assert!(numeric(&wire(false, 10, &[1]), 0).is_err());
        assert_eq!(numeric_to_f64(&wire(true, 1, &[1, 2345, 6700])), Ok(-12345.67));
        assert_eq!(numeric_to_f64(&wire(false, 0, &[])), Ok(0.0));
    }

    #[test]
    fn numerics_round_trip() {
        let max = 10i128.pow(38) - 1;
        for scale in [0, 1, 3, 4, 5, 8, 37] {
            for value in [0, 1, -1, 9999, 10_000, 10_001, 123_456_789, -100_000_000, max, -max] {
                assert_eq!(numeric(&postgres_numeric(value, scale), scale), Ok(value), "{value} at {scale}");
            }
        }
    }

    #[test]
    fn decimals_by_modifier() {
        let modifier = |p: i32, s: i32| ((p << 16) | (s & 0x7ff)) + 4;
        assert_eq!(decimal(modifier(12, 4)), Decimal::new(12, 4));
        assert_eq!(decimal(modifier(38, 0)), Decimal::new(38, 0));
        assert_eq!(decimal(modifier(39, 0)), None);
        assert_eq!(decimal(modifier(3, -2)), None);
        assert_eq!(decimal(modifier(2, 5)), None);
        assert_eq!(decimal(-1), None);
    }
}
