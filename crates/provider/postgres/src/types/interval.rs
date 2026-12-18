use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{DataType, IntervalMonthDayNano, IntervalMonthDayNanoType};
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

pub(super) struct Interval;

impl InPostgres for Interval {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "interval").then(|| Base::plain(Type::Interval, "interval"))
    }

    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || Ok(Arc::new(IntervalMonthDayNanoArray::from(each(values, interval)?)) as ArrayRef);
        (*sent == PgType::INTERVAL).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::Interval)
    }

    /// DataFusion writes nanoseconds, which Postgres rounds.
    fn constant(&self, value: &dyn Array) -> CodecResult<Option<String>> {
        let text = Type::Interval.write_constant(&datafusion::arrow::array::make_array(value.to_data()));
        text.map(Some).ok_or_else(|| "an interval finer than a microsecond".to_owned())
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let intervals = values.as_primitive::<IntervalMonthDayNanoType>().iter();
        Ok(Items::new((PgType::INTERVAL_ARRAY, PgType::INTERVAL), intervals, postgres_interval))
    }
}

/// Microseconds, days and months.
fn interval(raw: &[u8]) -> CodecResult<IntervalMonthDayNano> {
    let raw: [u8; 16] = fixed(raw)?;
    let micros = i64::from_be_bytes(fixed(&raw[..8])?);
    let nanos = micros.checked_mul(1000).ok_or("an interval out of range")?;
    Ok(IntervalMonthDayNano::new(
        i32::from_be_bytes(fixed(&raw[12..])?),
        i32::from_be_bytes(fixed(&raw[8..12])?),
        nanos,
    ))
}

fn postgres_interval(of: IntervalMonthDayNano) -> CodecResult<Vec<u8>> {
    if of.nanoseconds % 1000 != 0 {
        return Err("an interval finer than a microsecond".to_owned());
    }
    let micros = of.nanoseconds / 1000;
    Ok([&micros.to_be_bytes()[..], &of.days.to_be_bytes(), &of.months.to_be_bytes()].concat())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intervals_round_trip() {
        for of in [IntervalMonthDayNano::new(1, -2, 3000), IntervalMonthDayNano::new(i32::MIN, i32::MAX, 0)] {
            assert_eq!(postgres_interval(of).and_then(|raw| interval(&raw)), Ok(of));
        }
        assert!(postgres_interval(IntervalMonthDayNano::new(0, 0, 1)).is_err());
        assert!(interval(&[[127; 8], [0; 8]].concat()).is_err());
    }
}
