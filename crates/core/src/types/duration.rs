use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array};
use datafusion::arrow::datatypes::{DataType, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, TimeUnit};

use super::definition::{Definition, exact, strict};
use super::{Type, TypeError, interval};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Duration(pub TimeUnit);

const DAY: i128 = 86_400_000_000_000;

impl Definition for Duration {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        match held {
            DataType::Duration(unit) => Some(Ok(Type::Duration(Self(*unit)))),
            _ => None,
        }
    }

    fn from_name(name: &str) -> Option<Type> {
        Some(Type::Duration(Self(match name.to_ascii_uppercase().as_str() {
            "DURATION_S" => TimeUnit::Second,
            "DURATION_MS" => TimeUnit::Millisecond,
            "DURATION" => TimeUnit::Microsecond,
            "DURATION_NS" => TimeUnit::Nanosecond,
            _ => return None,
        })))
    }

    fn arrow(&self) -> DataType {
        DataType::Duration(self.0)
    }

    fn name(&self) -> String {
        let name = match self.0 {
            TimeUnit::Second => "DURATION_S",
            TimeUnit::Millisecond => "DURATION_MS",
            TimeUnit::Microsecond => "DURATION",
            TimeUnit::Nanosecond => "DURATION_NS",
        };
        name.to_owned()
    }

    fn takes(&self, from: &Type) -> bool {
        matches!(from, Type::Text | Type::Duration(_) | Type::Interval)
    }

    fn takes_constant(&self, of: &Type) -> bool {
        self.takes(of)
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match from {
            Type::Text => self.of_intervals(&interval::from_text(values)?),
            Type::Interval => self.of_intervals(&strict(values, &Type::Interval.definition().arrow())?),
            _ => exact(values, &self.arrow(), values.data_type()),
        }
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        let counts = strict(value, &DataType::Int64)?;
        let nanos = i128::from(counts.as_primitive::<Int64Type>().value(0)) * self.nanos();
        let micros = (nanos % 1000 == 0).then_some(nanos % DAY / 1000)?;
        Some(format!("{} days {}", nanos / DAY, interval::clock_of(micros)))
    }

    fn common(&self, other: &Type) -> Option<Type> {
        match other {
            Type::Duration(other) => Some(Type::Duration(Self(self.0.max(other.0)))),
            _ => None,
        }
    }

    /// One may be out of a finer one's range.
    fn widens_to(&self, _wider: &Type) -> bool {
        false
    }
}

impl Duration {
    fn nanos(self) -> i128 {
        match self.0 {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1000,
            TimeUnit::Nanosecond => 1,
        }
    }

    /// A day is 24 hours. A month is of no one length.
    fn of_intervals(self, intervals: &ArrayRef) -> Option<ArrayRef> {
        let unit = self.nanos();
        let count = |of: IntervalMonthDayNano| {
            let nanos = i128::from(of.days) * DAY + i128::from(of.nanoseconds);
            (of.months == 0 && nanos % unit == 0).then(|| i64::try_from(nanos / unit).ok()).flatten()
        };
        let intervals = intervals.as_primitive::<IntervalMonthDayNanoType>().iter();
        let counts = intervals.map(|of| of.map_or(Some(None), |of| count(of).map(Some)));
        let counts: ArrayRef = Arc::new(Int64Array::from(counts.collect::<Option<Vec<_>>>()?));
        strict(&counts, &self.arrow())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{DurationNanosecondArray, DurationSecondArray, IntervalMonthDayNanoArray};

    use super::*;

    const SECONDS: Type = Type::Duration(Duration(TimeUnit::Second));
    const NANOS: Type = Type::Duration(Duration(TimeUnit::Nanosecond));

    fn seconds(count: i64) -> ArrayRef {
        Arc::new(DurationSecondArray::from(vec![count]))
    }

    #[test]
    fn constants() {
        assert_eq!(&SECONDS.read_constant("1 day 00:00:01").unwrap(), &seconds(86_401));
        for count in [86_401, -86_401, 0, 100_000_000_000] {
            let written = SECONDS.write_constant(&seconds(count)).unwrap();
            assert_eq!(&SECONDS.read_constant(&written).unwrap(), &seconds(count), "{written}");
        }
        let nano: ArrayRef = Arc::new(DurationNanosecondArray::from(vec![1]));
        assert_eq!(NANOS.write_constant(&nano), None);
        assert!(SECONDS.fit(&nano).is_err());
    }

    #[test]
    fn of_intervals() {
        let interval = |months, days, nanos| -> ArrayRef {
            Arc::new(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(months, days, nanos)]))
        };
        assert_eq!(&SECONDS.fit(&interval(0, 1, 1_000_000_000)).unwrap(), &seconds(86_401));
        for (to, wrong) in
            [(SECONDS, interval(1, 0, 0)), (SECONDS, interval(0, 0, 1)), (NANOS, interval(0, i32::MAX, 0))]
        {
            assert_eq!(to.fit(&wrong).unwrap_err(), TypeError::DoesNotFit(to));
        }
    }

    #[test]
    fn beside_others() {
        assert_eq!(SECONDS.common(&NANOS), Ok(NANOS));
        assert!(SECONDS.common(&Type::Interval).is_err() && SECONDS.comparable().is_ok());
    }
}
