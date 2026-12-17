use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, IntervalMonthDayNanoArray};
use datafusion::arrow::datatypes::{DataType, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit};

use super::definition::{Definition, exact, strict};
use super::{Type, TypeError};

pub(super) struct Interval;

const HELD: DataType = DataType::Interval(IntervalUnit::MonthDayNano);
const SECOND: i64 = 1_000_000_000;

impl Definition for Interval {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        matches!(held, DataType::Interval(_)).then_some(Ok(Type::Interval))
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("INTERVAL").then_some(Type::Interval)
    }

    fn arrow(&self) -> DataType {
        HELD
    }

    fn name(&self) -> String {
        "INTERVAL".to_owned()
    }

    /// Arrow tells a day from 24 hours, and a month from 30 days, which databases do not.
    fn is_comparable(&self) -> bool {
        false
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        let of = value.as_primitive_opt::<IntervalMonthDayNanoType>()?.value(0);
        let micros = (of.nanoseconds % 1000 == 0).then_some(of.nanoseconds / 1000)?;
        Some(format!("{} months {} days {}", of.months, of.days, clock_of(i128::from(micros))))
    }

    fn takes(&self, from: &Type) -> bool {
        matches!(from, Type::Text | Type::Duration(_))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match from {
            Type::Text => from_text(values),
            Type::Duration(_) => exact(values, &HELD, values.data_type()),
            _ => strict(values, &HELD),
        }
    }
}

/// `[-]hours:minutes:seconds.micros`, which databases read whatever the hours. A count of microseconds they may not.
pub(super) fn clock_of(micros: i128) -> String {
    let (sign, micros) = if micros < 0 { ("-", -micros) } else { ("", micros) };
    let seconds = micros / 1_000_000;
    format!("{sign}{}:{:02}:{:02}.{:06}", seconds / 3600, seconds / 60 % 60, seconds % 60, micros % 1_000_000)
}

/// Arrow's own reader takes no `04:05:06`, as databases write it.
pub(super) fn from_text(texts: &ArrayRef) -> Option<ArrayRef> {
    let texts = strict(texts, &DataType::Utf8)?;
    let read = texts.as_string::<i32>().iter().map(|text| text.map_or(Some(None), |text| parsed(text).map(Some)));
    Some(Arc::new(IntervalMonthDayNanoArray::from(read.collect::<Option<Vec<_>>>()?)))
}

/// `1 year 2 months 3 days -04:05:06.5`, each part as often as it is there.
fn parsed(text: &str) -> Option<IntervalMonthDayNano> {
    let (mut months, mut days, mut nanos) = (0_i32, 0_i32, 0_i64);
    let mut words = text.split_whitespace().peekable();
    words.peek()?;
    while let Some(word) = words.next() {
        if word.contains(':') {
            nanos = nanos.checked_add(clock(word)?)?;
            continue;
        }
        let unit = words.next()?.to_ascii_lowercase();
        let whole = || word.parse::<i32>().ok();
        let times = |nanos: i64| word.parse::<i64>().ok()?.checked_mul(nanos);
        match unit.strip_suffix('s').unwrap_or(&unit) {
            "year" => months = months.checked_add(whole()?.checked_mul(12)?)?,
            "mon" | "month" => months = months.checked_add(whole()?)?,
            "day" => days = days.checked_add(whole()?)?,
            "hour" => nanos = nanos.checked_add(times(3600 * SECOND)?)?,
            "min" | "minute" => nanos = nanos.checked_add(times(60 * SECOND)?)?,
            "sec" | "second" => nanos = nanos.checked_add(seconds(word)?)?,
            "microsecond" => nanos = nanos.checked_add(times(1000)?)?,
            _ => return None,
        }
    }
    Some(IntervalMonthDayNano::new(months, days, nanos))
}

/// `[-]hours:minutes[:seconds]`
fn clock(text: &str) -> Option<i64> {
    let (sign, text) = signed(text);
    let (hours, rest) = text.split_once(':')?;
    let (minutes, rest) = rest.split_once(':').unwrap_or((rest, "0"));
    let (minutes, rest) =
        (digits(minutes)?, seconds(rest).filter(|nanos| !rest.starts_with(['-', '+']) && *nanos < 60 * SECOND)?);
    let minutes = digits(hours)?.checked_mul(60)?.checked_add(Some(minutes).filter(|minutes| *minutes < 60)?)?;
    Some(sign * minutes.checked_mul(60 * SECOND)?.checked_add(rest)?)
}

/// In nanoseconds.
fn seconds(text: &str) -> Option<i64> {
    let (sign, text) = signed(text);
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let fraction = fraction.trim_end_matches('0');
    if fraction.len() > 9 {
        return None;
    }
    let nanos = if fraction.is_empty() { 0 } else { digits(&format!("{fraction:0<9}"))? };
    Some(sign * digits(whole)?.checked_mul(SECOND)?.checked_add(nanos)?)
}

fn signed(text: &str) -> (i64, &str) {
    match text.strip_prefix('-') {
        Some(text) => (-1, text),
        None => (1, text.strip_prefix('+').unwrap_or(text)),
    }
}

fn digits(text: &str) -> Option<i64> {
    text.bytes().all(|b| b.is_ascii_digit()).then(|| text.parse().ok()).flatten()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{DurationSecondArray, IntervalDayTimeArray};
    use datafusion::arrow::datatypes::IntervalDayTime;

    use super::*;

    fn interval(months: i32, days: i32, nanos: i64) -> ArrayRef {
        Arc::new(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(months, days, nanos)]))
    }

    #[test]
    fn constants() {
        for (text, expected) in [
            ("1 year 2 months 3 days 04:05:06.5", interval(14, 3, 14_706_500_000_000)),
            ("-1 month -1 day -00:00:01", interval(-1, -1, -SECOND)),
            ("1000:00:00", interval(0, 0, 3_600_000 * SECOND)),
            ("2 hours 1 min -0.5 secs 3 microseconds", interval(0, 0, 7260 * SECOND - 499_997_000)),
            ("00:00:00", interval(0, 0, 0)),
        ] {
            assert_eq!(&Type::Interval.read_constant(text).unwrap(), &expected, "{text}");
            let written = Type::Interval.write_constant(&expected).unwrap();
            assert_eq!(&Type::Interval.read_constant(&written).unwrap(), &expected, "{written}");
        }
        let wrong = ["", "1", "day", "1 moon", "1.5 days", "00:60:00", "00:00:60", "00:00:-1", "1:", "999999999 years"];
        for wrong in wrong.into_iter().chain(["00:00:00.0000000001"]) {
            assert!(Type::Interval.read_constant(wrong).is_err(), "{wrong}");
        }
        assert_eq!(Type::Interval.write_constant(&interval(0, 0, 1)), None);
    }

    #[test]
    fn of_others() {
        let day_time: ArrayRef = Arc::new(IntervalDayTimeArray::from(vec![IntervalDayTime::new(2, 5)]));
        assert_eq!(&Type::Interval.fit(&day_time).unwrap(), &interval(0, 2, 5_000_000));
        let seconds = |count| Arc::new(DurationSecondArray::from(vec![count])) as ArrayRef;
        assert_eq!(&Type::Interval.fit(&seconds(90)).unwrap(), &interval(0, 0, 90 * SECOND));
        assert_eq!(Type::Interval.fit(&seconds(i64::MAX)).unwrap_err(), TypeError::DoesNotFit(Type::Interval));
    }

    #[test]
    fn are_not_compared() {
        for name in ["INTERVAL", "INTERVAL[]", "STRUCT(a DATE, b INTERVAL)"] {
            let of: Type = name.parse().unwrap();
            assert_eq!(of.comparable(), Err(TypeError::NotComparable(of.clone())));
        }
    }
}
