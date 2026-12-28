//! Functions of DuckDB's that DataFusion lacks, which answer as DuckDB's do.

mod moment;
mod regex;

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
use datafusion::arrow::compute::{cast, regexp_is_match};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::plan_err;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};

use self::moment::{Format, Moment, moments};

#[derive(Clone, Copy, Debug)]
enum Does {
    Part(fn(&Moment) -> i64),
    Format,
    Matches,
}

const FUNCTIONS: [(&str, Does); 12] = [
    ("year", Does::Part(Moment::year)),
    ("month", Does::Part(Moment::month)),
    ("day", Does::Part(Moment::day)),
    ("hour", Does::Part(Moment::hour)),
    ("minute", Does::Part(Moment::minute)),
    ("second", Does::Part(Moment::second)),
    ("quarter", Does::Part(Moment::quarter)),
    ("week", Does::Part(Moment::week)),
    ("dayofweek", Does::Part(Moment::day_of_week)),
    ("dayofyear", Does::Part(Moment::day_of_year)),
    ("strftime", Does::Format),
    ("regexp_matches", Does::Matches),
];

pub fn has(name: &str) -> bool {
    FUNCTIONS.iter().any(|(own, _)| *own == name)
}

pub fn functions() -> impl Iterator<Item = ScalarUDF> {
    FUNCTIONS.into_iter().map(|(name, does)| {
        ScalarUDF::new_from_impl(Function { name, does, signature: Signature::user_defined(Volatility::Immutable) })
    })
}

#[derive(Debug)]
struct Function {
    name: &'static str,
    does: Does,
    signature: Signature,
}

impl PartialEq for Function {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for Function {}

impl Hash for Function {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for Function {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.does {
            Does::Part(_) => DataType::Int64,
            Does::Format => DataType::Utf8,
            Does::Matches => DataType::Boolean,
        })
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let moment = |of: &DataType| match of {
            DataType::Date32 | DataType::Timestamp(..) => Some(of.clone()),
            DataType::Null => Some(DataType::Date32),
            _ => None,
        };
        let text = |of: &DataType| (of.is_string() || of.is_null()).then_some(DataType::Utf8);
        let coerced = match (self.does, types) {
            (Does::Part(_), [of]) => moment(of).map(|of| vec![of]),
            (Does::Format, [of, format]) => moment(of).zip(text(format)).map(|(of, format)| vec![of, format]),
            (Does::Matches, [of, regex]) => text(of).zip(text(regex)).map(|(of, regex)| vec![of, regex]),
            _ => None,
        };
        match coerced {
            Some(coerced) => Ok(coerced),
            None => plan_err!("there is no function {}({types:?})", self.name),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        Ok(ColumnarValue::Array(match (self.does, &arrays[..]) {
            (Does::Part(part), [of]) => {
                let parts = moments(of)?.map(|of| of.filter(|of| !of.is_infinite()).map(|of| part(&of)));
                Arc::new(parts.collect::<Int64Array>())
            }
            (Does::Format, [of, formats]) => formatted(of, formats)?,
            (Does::Matches, [of, regexes]) => matched(of, regexes)?,
            _ => return plan_err!("{} is given {} arguments", self.name, arrays.len()),
        }))
    }
}

fn formatted(of: &ArrayRef, formats: &ArrayRef) -> Result<ArrayRef> {
    let mut read: Option<(&str, Format)> = None;
    let texts = moments(of)?.zip(formats.as_string::<i32>()).map(|(of, format)| {
        let (Some(of), Some(format)) = (of, format) else { return Ok(None) };
        if read.as_ref().is_none_or(|(before, _)| *before != format) {
            read = Some((format, format.parse().map_err(DataFusionError::Execution)?));
        }
        Ok(read.as_ref().map(|(_, read)| of.said(read)))
    });
    Ok(Arc::new(texts.collect::<Result<StringArray>>()?))
}

fn matched(of: &ArrayRef, regexes: &ArrayRef) -> Result<ArrayRef> {
    let mut read: Option<(&str, String)> = None;
    let regexes = regexes.as_string::<i32>().iter().map(|given| {
        let Some(given) = given else { return Ok(None) };
        if read.as_ref().is_none_or(|(before, _)| *before != given) {
            read = Some((given, regex::translated(given).map_err(DataFusionError::Execution)?));
        }
        Ok(read.as_ref().map(|(_, read)| read.clone()))
    });
    let regexes = regexes.collect::<Result<StringArray>>()?;
    let of = cast(of, &DataType::Utf8)?;
    Ok(Arc::new(regexp_is_match(of.as_string::<i32>(), &regexes, None::<&StringArray>)?))
}
