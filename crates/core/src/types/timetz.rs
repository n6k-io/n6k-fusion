use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, FixedSizeBinaryArray, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, UInt64Type};

use super::definition::{Definition, strict};
use super::duckdb::{opaque, opaque_field};
use super::{Type, TypeError};

/// A time of day and its offset from UTC. Held as DuckDB's sort key of it, which Arrow orders as DuckDB does: by the
/// moment in UTC, then by the offset.
pub(super) struct TimeTz;

const EXTENSION: &str = "n6k.timetz";
const HELD: DataType = DataType::UInt64;
const DUCKDB_HELD: DataType = DataType::FixedSizeBinary(8);

const OFFSET_BITS: u32 = 24;
const OFFSET_MASK: u64 = (1 << OFFSET_BITS) - 1;
/// ±15:59:59.
const MOST_OFFSET: i64 = 16 * 60 * 60 - 1;
const SECOND: u64 = 1_000_000;
const DAY: u64 = 86_400 * SECOND;

impl Definition for TimeTz {
    fn from_arrow(_held: &DataType) -> Option<Result<Type, TypeError>> {
        None
    }

    fn from_extension(name: &str, metadata: Option<&str>, held: &DataType) -> Option<Type> {
        let own = name == EXTENSION && *held == HELD;
        let duckdb = opaque(name, metadata).as_deref() == Some("time_tz") && *held == DUCKDB_HELD;
        (own || duckdb).then_some(Type::TimeTz)
    }

    fn from_name(name: &str) -> Option<Type> {
        let is = matches!(name.to_ascii_uppercase().as_str(), "TIMETZ" | "TIME WITH TIME ZONE");
        is.then_some(Type::TimeTz)
    }

    fn arrow(&self) -> DataType {
        HELD
    }

    fn name(&self) -> String {
        "TIME WITH TIME ZONE".to_owned()
    }

    fn extension(&self) -> Option<&'static str> {
        Some(EXTENSION)
    }

    fn is_comparable(&self) -> bool {
        true
    }

    fn takes(&self, from: &Type) -> bool {
        *from == Type::Text
    }

    /// DuckDB's own bits.
    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        if *values.data_type() != DUCKDB_HELD {
            return Some(Arc::clone(values));
        }
        let bits = values.as_fixed_size_binary().iter();
        let keys = bits.map(|bits| bits.map(|bits| Some(key(u64::from_le_bytes(bits.try_into().ok()?)))));
        Some(Arc::new(keys.map(Option::flatten).collect::<UInt64Array>()))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let Type::Text = from else { return None };
        let texts = strict(values, &DataType::Utf8)?;
        let keys = texts.as_string::<i32>().iter().map(|text| text.map_or(Some(None), |text| read(text).map(Some)));
        Some(Arc::new(keys.collect::<Option<UInt64Array>>()?))
    }

    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        let keys = values.as_primitive_opt::<UInt64Type>()?;
        Some(Arc::new(keys.iter().map(|key| key.map(written)).collect::<StringArray>()))
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        Some(written(value.as_primitive_opt::<UInt64Type>()?.value(0)))
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        Some(opaque_field(name, nullable, DUCKDB_HELD, "time_tz"))
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        let Some(keys) = values.as_primitive_opt::<UInt64Type>() else {
            return Some(Err(TypeError::DoesNotFit(Type::TimeTz)));
        };
        let bits = keys.iter().map(|key| key.map(|key| bits(key).to_le_bytes()));
        let made = FixedSizeBinaryArray::try_from_sparse_iter_with_size(bits, 8).expect("8 bytes each");
        debug_assert_eq!(made.len(), keys.len());
        Some(Ok(Arc::new(made)))
    }
}

/// DuckDB's `dtime_tz_t::sort_key`, which is no wider: its micros are of a day, and its offset under 16 hours.
fn key(bits: u64) -> u64 {
    bits + (((bits & OFFSET_MASK) * SECOND) << OFFSET_BITS)
}

fn bits(key: u64) -> u64 {
    key - (((key & OFFSET_MASK) * SECOND) << OFFSET_BITS)
}

fn of(micros: u64, offset: i64) -> u64 {
    key((micros << OFFSET_BITS) | (MOST_OFFSET - offset) as u64)
}

/// As DuckDB writes one: `01:02:03.5+05:30`.
fn written(key: u64) -> String {
    let bits = bits(key);
    let (micros, offset) = (bits >> OFFSET_BITS, MOST_OFFSET - (bits & OFFSET_MASK) as i64);
    let seconds = micros / SECOND;
    let mut text = format!("{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if micros % SECOND != 0 {
        text.push_str(format!(".{:06}", micros % SECOND).trim_end_matches('0'));
    }
    let (sign, offset) = if offset < 0 { ('-', -offset) } else { ('+', offset) };
    text.push_str(&format!("{sign}{:02}", offset / 3600));
    if offset % 3600 != 0 {
        text.push_str(&format!(":{:02}", offset / 60 % 60));
    }
    if offset % 60 != 0 {
        text.push_str(&format!(":{:02}", offset % 60));
    }
    text
}

/// `hh:mm[:ss[.f]]`, then an offset of `±hh[:mm[:ss]]` or `Z`; without one, it is of UTC.
fn read(text: &str) -> Option<u64> {
    let text = text.trim();
    let at = text.find(['+', '-', 'Z', 'z']).unwrap_or(text.len());
    let (clock, offset) = text.split_at(at);
    let micros = clock_micros(clock.trim())?;
    let offset = match offset.trim() {
        "" | "Z" | "z" => 0,
        offset => {
            let (sign, rest) = offset.split_at(1);
            let parts: Vec<i64> = rest.split(':').map(|part| part.trim().parse().ok()).collect::<Option<_>>()?;
            let seconds = match parts[..] {
                [h] if rest.len() == 4 && !rest.contains(':') => h / 100 * 3600 + h % 100 * 60,
                [h] => h * 3600,
                [h, m] => h * 3600 + m * 60,
                [h, m, s] => h * 3600 + m * 60 + s,
                _ => return None,
            };
            if sign == "-" { -seconds } else { seconds }
        }
    };
    (micros <= DAY && offset.abs() <= MOST_OFFSET).then(|| of(micros, offset))
}

fn clock_micros(clock: &str) -> Option<u64> {
    let (whole, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    let parts: Vec<u64> = whole.split(':').map(|part| part.parse().ok()).collect::<Option<_>>()?;
    let [h, m, s] = match parts[..] {
        [h, m] => [h, m, 0],
        [h, m, s] => [h, m, s],
        _ => return None,
    };
    if m > 59 || s > 59 || fraction.len() > 6 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let fraction = if fraction.is_empty() { 0 } else { format!("{fraction:0<6}").parse::<u64>().ok()? };
    Some((h * 3600 + m * 60 + s) * SECOND + fraction)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn to_text_and_back() {
        for text in ["01:02:03.456789+05:30", "00:00:00+00", "23:59:59.5-15:59:59", "24:00:00+00", "12:00:00-08"] {
            assert_eq!(written(read(text).unwrap()), text);
        }
        assert_eq!(written(read("01:02Z").unwrap()), "01:02:00+00");
        for wrong in ["", "1", "01:60:00+00", "01:00:00+16", "01:00:00.1234567+00", "x"] {
            assert_eq!(read(wrong), None, "{wrong}");
        }
    }

    #[test]
    fn sorts_by_the_moment_in_utc_then_by_offset() {
        let keys: Vec<u64> = ["13:00:00+01", "12:00:00+00", "11:00:00-01", "12:00:01+00"]
            .iter()
            .map(|text| read(text).unwrap())
            .collect();
        assert!(keys[0] < keys[1] && keys[1] < keys[2] && keys[2] < keys[3]);
        for key in keys {
            assert_eq!(super::key(bits(key)), key);
        }
    }
}
