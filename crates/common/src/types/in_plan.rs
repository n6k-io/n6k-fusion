//! A `Type` in a plan in process, as Substrait has it. One Substrait has none for is given by its name.

use arrow::datatypes::TimeUnit;
use n6k_fusion_protocol::substrait::proto;
use n6k_fusion_protocol::substrait::proto::r#type::{self, Kind, Nullability, parameter::Parameter};

use super::{Decimal, Duration, Float, Int, Map, Type, TypeError};

const NULLABLE: i32 = Nullability::Nullable as i32;
/// Those DataFusion's Substrait gives an integer without a sign, a time of 64 bits, and a duration.
const VARIED: u32 = 1;

fn precision(unit: TimeUnit) -> i32 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

fn unit(precision: i32) -> Option<TimeUnit> {
    [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond]
        .into_iter()
        .find(|unit| self::precision(*unit) == precision)
}

/// `of`, nullable.
#[expect(clippy::needless_update)]
pub fn to_substrait(of: &Type) -> proto::Type {
    macro_rules! kind {
        ($kind:ident $(, $field:ident: $value:expr)*) => {
            Some(Kind::$kind(r#type::$kind { nullability: NULLABLE, $($field: $value,)* ..Default::default() }))
        };
    }
    let kind = match of {
        Type::Boolean => Some(Kind::Bool(r#type::Boolean { nullability: NULLABLE, ..Default::default() })),
        Type::Int(Int::I8) => kind!(I8),
        Type::Int(Int::I16) => kind!(I16),
        Type::Int(Int::I32) => kind!(I32),
        Type::Int(Int::I64) => kind!(I64),
        Type::Int(Int::U8) => kind!(I8, type_variation_reference: VARIED),
        Type::Int(Int::U16) => kind!(I16, type_variation_reference: VARIED),
        Type::Int(Int::U32) => kind!(I32, type_variation_reference: VARIED),
        Type::Int(Int::U64) => kind!(I64, type_variation_reference: VARIED),
        Type::Float(Float::F32) => kind!(Fp32),
        Type::Float(Float::F64) => kind!(Fp64),
        Type::Decimal(size) if size.precision() <= Decimal::DUCKDB => {
            kind!(Decimal, precision: size.precision().into(), scale: size.scale().into())
        }
        Type::Text => kind!(String),
        Type::Binary => kind!(Binary),
        Type::Date => kind!(Date),
        Type::Time => kind!(PrecisionTime, precision: 6, type_variation_reference: VARIED),
        Type::Timestamp(unit) => kind!(PrecisionTimestamp, precision: precision(*unit)),
        Type::TimestampTz => kind!(PrecisionTimestampTz, precision: 6),
        Type::Duration(Duration(unit)) => {
            kind!(IntervalDay, precision: Some(precision(*unit)), type_variation_reference: VARIED)
        }
        Type::Interval => kind!(IntervalCompound),
        Type::List(item) => Some(Kind::List(Box::new(r#type::List {
            r#type: Some(Box::new(to_substrait(item))),
            nullability: NULLABLE,
            ..Default::default()
        }))),
        Type::Null
        | Type::Int(Int::I128 | Int::U128)
        | Type::BigNum
        | Type::Float(Float::F16)
        | Type::Decimal(_)
        | Type::Bit
        | Type::Date64
        | Type::TimeTz
        | Type::Uuid
        | Type::Json
        | Type::Enum(_)
        | Type::Geometry
        | Type::Map(_)
        | Type::Struct(_)
        | Type::Union(_) => {
            let name = r#type::Parameter { parameter: Some(Parameter::String(of.to_string())) };
            kind!(UserDefined, type_parameters: vec![name])
        }
    };
    proto::Type { kind }
}

/// The type `of` is; the inverse of `to_substrait`, which also takes the other forms Substrait has of the same types.
#[expect(deprecated)]
pub fn of_substrait(of: &proto::Type) -> Result<Type, TypeError> {
    let unsupported = |what: &str| Err(TypeError::Unsupported(what.to_owned()));
    let kind = of.kind.as_ref().ok_or_else(|| TypeError::Unsupported("a type that is none".to_owned()))?;
    let varied = |reference: u32, plain: Int, unsigned: Int| match reference {
        0 => Ok(Type::Int(plain)),
        VARIED => Ok(Type::Int(unsigned)),
        _ => Err(TypeError::Unsupported("a variation of an integer".to_owned())),
    };
    let time =
        |precision: i32| unit(precision).ok_or_else(|| TypeError::Unsupported(format!("a precision of {precision}")));
    let inner = |of: Option<&proto::Type>| {
        of.map(of_substrait).unwrap_or_else(|| Err(TypeError::Unsupported("a type without its own".to_owned())))
    };
    Ok(match kind {
        Kind::Bool(_) => Type::Boolean,
        Kind::I8(of) => varied(of.type_variation_reference, Int::I8, Int::U8)?,
        Kind::I16(of) => varied(of.type_variation_reference, Int::I16, Int::U16)?,
        Kind::I32(of) => varied(of.type_variation_reference, Int::I32, Int::U32)?,
        Kind::I64(of) => varied(of.type_variation_reference, Int::I64, Int::U64)?,
        Kind::Fp32(_) => Type::Float(Float::F32),
        Kind::Fp64(_) => Type::Float(Float::F64),
        Kind::String(_) | Kind::Varchar(_) | Kind::FixedChar(_) => Type::Text,
        Kind::Binary(_) | Kind::FixedBinary(_) => Type::Binary,
        Kind::Date(_) => Type::Date,
        Kind::Time(_) | Kind::PrecisionTime(_) => Type::Time,
        Kind::Timestamp(_) => Type::Timestamp(TimeUnit::Microsecond),
        Kind::PrecisionTimestamp(of) => Type::Timestamp(time(of.precision)?),
        Kind::TimestampTz(_) | Kind::PrecisionTimestampTz(_) => Type::TimestampTz,
        Kind::IntervalDay(r#type::IntervalDay { type_variation_reference: VARIED, precision, .. }) => {
            Type::Duration(Duration(time(precision.unwrap_or_default())?))
        }
        Kind::IntervalYear(_) | Kind::IntervalDay(_) | Kind::IntervalCompound(_) => Type::Interval,
        Kind::Uuid(_) => Type::Uuid,
        Kind::Decimal(of) => {
            let size = u8::try_from(of.precision).ok().zip(u8::try_from(of.scale).ok());
            let size = size.and_then(|(precision, scale)| Decimal::new(precision, scale));
            Type::Decimal(
                size.ok_or_else(|| TypeError::Unsupported(format!("DECIMAL({},{})", of.precision, of.scale)))?,
            )
        }
        Kind::List(of) => Type::List(Box::new(inner(of.r#type.as_deref())?)),
        Kind::Map(of) => Type::Map(Map::new(inner(of.key.as_deref())?, inner(of.value.as_deref())?)),
        Kind::UserDefined(named) => match named.type_parameters.first().and_then(|of| of.parameter.as_ref()) {
            Some(Parameter::String(name)) => name.parse()?,
            _ => return unsupported("a type of its own without a name"),
        },
        Kind::Struct(_) => return unsupported("a STRUCT without names"),
        Kind::Func(_) => return unsupported("a function"),
        Kind::UserDefinedTypeReference(_) | Kind::Alias(_) => return unsupported("a type by reference"),
    })
}

#[cfg(test)]
mod tests {
    use super::super::tests::every;
    use super::*;

    #[test]
    fn to_a_plan_and_back() {
        for each in every() {
            assert_eq!(of_substrait(&to_substrait(&each)), Ok(each));
        }
    }
}
