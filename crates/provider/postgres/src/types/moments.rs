//! Days and microseconds, which Postgres counts from 2000.

use super::codec::CodecResult;

/// 2000-01-01, Postgres's epoch, from 1970-01-01.
const EPOCH_DAYS: i32 = 10_957;
const EPOCH_MICROS: i64 = 946_684_800_000_000;

/// DuckDB's infinities are the largest value and its negation.
pub fn date(days: i32) -> CodecResult<i32> {
    match days {
        i32::MAX => Ok(i32::MAX),
        i32::MIN => Ok(-i32::MAX),
        _ => days.checked_add(EPOCH_DAYS).ok_or_else(|| "a date out of range".to_owned()),
    }
}

pub fn timestamp(micros: i64) -> CodecResult<i64> {
    match micros {
        i64::MAX => Ok(i64::MAX),
        i64::MIN => Ok(-i64::MAX),
        _ => micros.checked_add(EPOCH_MICROS).ok_or_else(|| "a timestamp out of range".to_owned()),
    }
}

pub fn postgres_date(days: i32) -> CodecResult<i32> {
    match days {
        i32::MAX => Ok(i32::MAX),
        days if days == -i32::MAX => Ok(i32::MIN),
        _ => days.checked_sub(EPOCH_DAYS).ok_or_else(|| "a date out of range".to_owned()),
    }
}

pub fn postgres_timestamp(micros: i64) -> CodecResult<i64> {
    match micros {
        i64::MAX => Ok(i64::MAX),
        micros if micros == -i64::MAX => Ok(i64::MIN),
        _ => micros.checked_sub(EPOCH_MICROS).ok_or_else(|| "a timestamp out of range".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moments_round_trip() {
        for days in [0, -1, 10_957, i32::MAX, -i32::MAX] {
            assert_eq!(postgres_date(days).and_then(date), Ok(days));
        }
        for micros in [0, -1, EPOCH_MICROS, i64::MAX, -i64::MAX] {
            assert_eq!(postgres_timestamp(micros).and_then(timestamp), Ok(micros));
        }
    }
}
