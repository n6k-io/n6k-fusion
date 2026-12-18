use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, make_array};
use datafusion::arrow::datatypes::DataType;
use n6k_fusion_core::types::Type;
use tokio_postgres::types::Type as PgType;

use super::codec::{CodecResult, Items, each, fixed};
use super::{Base, Decoded, InPostgres};

pub(super) struct TimeTz;

const SECOND: i64 = 1_000_000;

impl InPostgres for TimeTz {
    fn from_base(base: &str, _: i32) -> Option<Base> {
        (base == "timetz").then(|| Base::plain(Type::TimeTz, "timetz"))
    }

    /// Microseconds of the day, then the zone's seconds west of UTC.
    fn decode(sent: &PgType, _: &DataType, values: &[Option<&[u8]>]) -> Option<Decoded> {
        let decoded = || {
            let texts = each(values, |v| {
                let (micros, zone) = v.split_at_checked(8).ok_or("a truncated timetz")?;
                Ok(written(i64::from_be_bytes(fixed(micros)?), -i64::from(i32::from_be_bytes(fixed(zone)?))))
            })?;
            let texts: ArrayRef = Arc::new(StringArray::from(texts));
            Type::TimeTz.fit_from(&Type::Text, &texts).map_err(|e| e.to_string())
        };
        (*sent == PgType::TIMETZ).then(decoded)
    }

    fn sendable(&self) -> Option<Type> {
        Some(Type::TimeTz)
    }

    /// DataFusion writes no cast to it in SQL.
    fn constant_as_text(&self, value: &dyn Array) -> CodecResult<Option<String>> {
        Ok(Type::TimeTz.write_constant(&make_array(value.to_data())))
    }

    fn encode<'a>(&self, values: &'a dyn Array) -> CodecResult<Items<'a>> {
        let texts = Type::Text.fit_from(&Type::TimeTz, &make_array(values.to_data())).map_err(|e| e.to_string())?;
        let sent =
            texts.as_string::<i32>().iter().map(|text| text.map(read).transpose()).collect::<CodecResult<Vec<_>>>()?;
        Ok(Items::new((PgType::TIMETZ_ARRAY, PgType::TIMETZ), sent.into_iter(), Ok))
    }
}

fn written(micros: i64, offset: i64) -> String {
    let (sign, offset) = if offset < 0 { ('-', -offset) } else { ('+', offset) };
    let seconds = micros / SECOND;
    format!(
        "{:02}:{:02}:{:02}.{:06}{sign}{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        micros % SECOND,
        offset / 3600,
        offset / 60 % 60,
        offset % 60
    )
}

/// Of the text `TIME WITH TIME ZONE` writes: `hh:mm:ss[.f]±hh[:mm[:ss]]`.
fn read(text: &str) -> CodecResult<Vec<u8>> {
    let wrong = || format!("{text:?} is no time with a time zone");
    let at = text.rfind(['+', '-']).ok_or_else(wrong)?;
    let (clock, offset) = text.split_at(at);
    let (whole, fraction) = clock.split_once('.').unwrap_or((clock, ""));
    let parts =
        |text: &str| text.split(':').map(|p| p.parse::<i64>().map_err(|_| wrong())).collect::<CodecResult<Vec<_>>>();
    let seconds = parts(whole)?.iter().zip([3600, 60, 1]).map(|(n, unit)| n * unit).sum::<i64>();
    let fraction =
        if fraction.is_empty() { 0 } else { format!("{fraction:0<6}").parse::<i64>().map_err(|_| wrong())? };
    let (sign, offset) = offset.split_at(1);
    let offset = parts(offset)?.iter().zip([3600, 60, 1]).map(|(n, unit)| n * unit).sum::<i64>();
    let offset = if sign == "-" { -offset } else { offset };
    let mut raw = (seconds * SECOND + fraction).to_be_bytes().to_vec();
    raw.extend(i32::try_from(-offset).map_err(|_| wrong())?.to_be_bytes());
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn as_postgres_holds_it() {
        let raw = read("01:02:03.5+05:30").unwrap();
        assert_eq!(raw[..8], 3_723_500_000i64.to_be_bytes());
        assert_eq!(raw[8..], (-19_800i32).to_be_bytes());
        assert_eq!(written(3_723_500_000, 19_800), "01:02:03.500000+05:30:00");
        assert_eq!(read("00:00:00-15:59:59").unwrap()[8..], 57_599i32.to_be_bytes());
    }
}
