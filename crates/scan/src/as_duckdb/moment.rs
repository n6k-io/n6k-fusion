//! The parts of a date or a timestamp, in the proleptic Gregorian calendar. One with a timezone is in UTC.

use std::fmt::Write;
use std::str::FromStr;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Date32Type, Int64Type, TimeUnit};
use datafusion::common::exec_err;
use datafusion::error::Result;

const DAY: i64 = 86_400;
const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const WEEKDAYS: [&str; 7] = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

#[derive(Clone, Copy)]
enum At {
    Infinity,
    BeforeAll,
    /// Since 1970.
    Days(i64),
}

pub struct Moment {
    at: At,
    /// Of its day.
    seconds: i64,
    nanos: i64,
    is_zoned: bool,
}

/// Each of `of`, which are dates or timestamps.
pub fn moments(of: &ArrayRef) -> Result<Box<dyn Iterator<Item = Option<Moment>> + '_>> {
    let (each_second, is_zoned) = match of.data_type() {
        DataType::Date32 => {
            let days = of.as_primitive::<Date32Type>().iter();
            return Ok(Box::new(days.map(|days| {
                days.map(|days| {
                    let at = match days {
                        i32::MAX => At::Infinity,
                        days if days == -i32::MAX => At::BeforeAll,
                        days => At::Days(days.into()),
                    };
                    Moment { at, seconds: 0, nanos: 0, is_zoned: false }
                })
            })));
        }
        DataType::Timestamp(unit, zone) => {
            let each_second: i64 = match unit {
                TimeUnit::Second => 1,
                TimeUnit::Millisecond => 1_000,
                TimeUnit::Microsecond => 1_000_000,
                TimeUnit::Nanosecond => 1_000_000_000,
            };
            (each_second, zone.is_some())
        }
        other => return exec_err!("a {other} is no date or timestamp"),
    };
    let ticks = cast(of, &DataType::Int64)?.as_primitive::<Int64Type>().clone();
    Ok(Box::new((0..ticks.len()).map(move |row| {
        ticks.is_valid(row).then(|| {
            let ticks = ticks.value(row);
            let seconds = ticks.div_euclid(each_second);
            let at = match ticks {
                i64::MAX => At::Infinity,
                ticks if ticks == -i64::MAX => At::BeforeAll,
                _ => At::Days(seconds.div_euclid(DAY)),
            };
            let nanos = ticks.rem_euclid(each_second) * (1_000_000_000 / each_second);
            Moment { at, seconds: seconds.rem_euclid(DAY), nanos, is_zoned }
        })
    })))
}

/// The year, month and day that is `days` after 1970 began.
fn date_of(days: i64) -> (i64, i64, i64) {
    // Years are taken to begin in March, so that a leap day is their last.
    let days = days + 719_468;
    let (era, day) = (days.div_euclid(146_097), days.rem_euclid(146_097));
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    (year + era * 400 + i64::from(month <= 2), month, day)
}

fn first_day_of(year: i64) -> i64 {
    let before = year - 1;
    365 * (year - 1970) + (before.div_euclid(4) - before.div_euclid(100) + before.div_euclid(400)) - 477
}

impl Moment {
    fn days(&self) -> i64 {
        match self.at {
            At::Days(days) => days,
            At::Infinity | At::BeforeAll => 0,
        }
    }

    pub fn is_infinite(&self) -> bool {
        !matches!(self.at, At::Days(_))
    }

    pub fn year(&self) -> i64 {
        date_of(self.days()).0
    }

    pub fn month(&self) -> i64 {
        date_of(self.days()).1
    }

    pub fn day(&self) -> i64 {
        date_of(self.days()).2
    }

    pub fn hour(&self) -> i64 {
        self.seconds / 3_600
    }

    pub fn minute(&self) -> i64 {
        self.seconds / 60 % 60
    }

    pub fn second(&self) -> i64 {
        self.seconds % 60
    }

    pub fn quarter(&self) -> i64 {
        (self.month() - 1) / 3 + 1
    }

    /// From Sunday, 0.
    pub fn day_of_week(&self) -> i64 {
        (self.days() + 4).rem_euclid(7)
    }

    pub fn day_of_year(&self) -> i64 {
        self.days() - first_day_of(self.year()) + 1
    }

    /// From Monday, 1.
    fn iso_day(&self) -> i64 {
        (self.day_of_week() + 6) % 7 + 1
    }

    /// The year and week, of ISO 8601, which are those of the Thursday of its week.
    fn iso_week(&self) -> (i64, i64) {
        let thursday = self.days() - self.iso_day() + 4;
        let year = date_of(thursday).0;
        (year, (thursday - first_day_of(year)) / 7 + 1)
    }

    pub fn week(&self) -> i64 {
        self.iso_week().1
    }

    pub fn said(&self, format: &Format) -> String {
        match self.at {
            At::Infinity => return "infinity".to_owned(),
            At::BeforeAll => return "-infinity".to_owned(),
            At::Days(_) => {}
        }
        let mut said = String::new();
        for piece in &format.0 {
            match piece {
                Piece::Text(text) => said.push_str(text),
                Piece::Code { code, is_padded } => self.say(*code, *is_padded, &mut said),
            }
        }
        said
    }

    fn say(&self, code: char, is_padded: bool, said: &mut String) {
        let hour = (self.hour() + 11) % 12 + 1;
        let (number, width) = match code {
            'a' => return said.push_str(&self.weekday()[..3]),
            'A' => return said.push_str(self.weekday()),
            'b' | 'h' => return said.push_str(&self.month_name()[..3]),
            'B' => return said.push_str(self.month_name()),
            'p' => return said.push_str(if self.hour() < 12 { "AM" } else { "PM" }),
            'z' => return said.push_str("+00"),
            'Z' => return said.push_str(if self.is_zoned { "UTC" } else { "" }),
            'Y' => (self.year(), 4),
            'G' => (self.iso_week().0, 4),
            'y' => (self.year().abs() % 100, 2),
            'm' => (self.month(), 2),
            'd' => (self.day(), 2),
            'H' => (self.hour(), 2),
            'I' => (hour, 2),
            'M' => (self.minute(), 2),
            'S' => (self.second(), 2),
            'n' => (self.nanos, 9),
            'f' => (self.nanos / 1_000, 6),
            'g' => (self.nanos / 1_000_000, 3),
            'j' => (self.day_of_year(), 3),
            'w' => (self.day_of_week(), 1),
            'u' => (self.iso_day(), 1),
            'U' => ((self.day_of_year() + 6 - self.day_of_week()) / 7, 2),
            'W' => ((self.day_of_year() + 7 - self.iso_day()) / 7, 2),
            'V' => (self.week(), 2),
            _ => unreachable!("read as a code"),
        };
        let width = if is_padded && number >= 0 { width } else { 0 };
        write!(said, "{number:0width$}").expect("text takes any");
    }

    fn weekday(&self) -> &'static str {
        WEEKDAYS[self.day_of_week() as usize]
    }

    fn month_name(&self) -> &'static str {
        MONTHS[self.month() as usize - 1]
    }
}

enum Piece {
    Text(String),
    Code { code: char, is_padded: bool },
}

/// What `strftime` is told.
pub struct Format(Vec<Piece>);

impl FromStr for Format {
    type Err = String;

    fn from_str(given: &str) -> Result<Self, String> {
        if given.is_empty() {
            return Err("strftime is given an empty format".to_owned());
        }
        let mut pieces = Vec::new();
        let mut text = String::new();
        let given = given.replace("%%", "%\0").replace("%c", "%x %X").replace("%x", "%Y-%m-%d");
        let given = given.replace("%X", "%H:%M:%S").replace("%T", "%H:%M:%S");
        let mut given = given.chars();
        while let Some(next) = given.next() {
            if next != '%' {
                text.push(next);
                continue;
            }
            let (code, is_padded) = match given.next() {
                Some('-') => (given.next(), false),
                code => (code, true),
            };
            let codes = if is_padded { "aAbhBpzZYGymdHIMSnfgjwuUWV" } else { "ymdHIMSj" };
            match code {
                Some('\0') if is_padded => text.push('%'),
                Some(code) if codes.contains(code) => {
                    pieces.push(Piece::Text(std::mem::take(&mut text)));
                    pieces.push(Piece::Code { code, is_padded });
                }
                Some(code) => {
                    let code = if code == '\0' { '%' } else { code };
                    let dash = if is_padded { "" } else { "-" };
                    return Err(format!("strftime does not take %{dash}{code}"));
                }
                None => return Err("strftime is given a format that ends in %".to_owned()),
            }
        }
        pieces.push(Piece::Text(text));
        Ok(Self(pieces))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Date32Array, TimestampMicrosecondArray};

    use super::*;

    fn said(days: i32, format: &str) -> String {
        let of: ArrayRef = Arc::new(Date32Array::from(vec![days]));
        moments(&of).unwrap().next().unwrap().unwrap().said(&format.parse().unwrap())
    }

    /// Those that no constant of fusion's SQL is, as DuckDB answers.
    #[test]
    fn days_far_away() {
        assert_eq!(said(-735_564, "%Y %y %m-%d"), "-44 44 02-05");
        assert_eq!(said(3_672_333, "%Y %y %m-%d"), "12024 24 07-04");
        assert_eq!(said(i32::MAX, "%Y"), "infinity");
        assert_eq!(said(-i32::MAX, "%Y"), "-infinity");
    }

    #[test]
    fn one_with_a_timezone_is_in_utc() {
        let given = TimestampMicrosecondArray::from(vec![Some(1_704_070_800_000_001), None]);
        let given: ArrayRef = Arc::new(given.with_timezone("America/Vancouver"));
        let format = "%Y-%m-%d %H:%M:%S.%f %z %Z".parse().unwrap();
        let said: Vec<_> = moments(&given).unwrap().map(|of| of.map(|of| of.said(&format))).collect();
        assert_eq!(said, [Some("2024-01-01 01:00:00.000001 +00 UTC".to_owned()), None]);
    }

    #[test]
    fn each_day_follows_the_last() {
        let mut before = date_of(-800_000);
        for days in -799_999..800_000 {
            let now = date_of(days);
            let (year, month, day) = before;
            let next = [(year, month, day + 1), (year, month + 1, 1), (year + 1, 1, 1)];
            assert!(next.contains(&now), "{before:?}, then {now:?}");
            assert_eq!(first_day_of(now.0) == days, (now.1, now.2) == (1, 1), "{now:?}");
            before = now;
        }
    }
}
