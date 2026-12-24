//! What `Int`, `Float`, `Decimal` and `BigNum` are to each other.

use super::{Decimal, Float, Int, Type};

pub(super) fn takes_constant(of: &Type) -> bool {
    matches!(of, Type::Text | Type::Int(_) | Type::Float(_) | Type::Decimal(_) | Type::BigNum)
}

pub(super) fn common(one: &Type, other: &Type) -> Option<Type> {
    Some(match (one, other) {
        (Type::Int(one), Type::Int(other)) => of_ints(*one, *other)?,
        (Type::Int(int), Type::Float(float)) | (Type::Float(float), Type::Int(int)) => Type::Float(match int {
            Int::I8 | Int::I16 | Int::U8 | Int::U16 => (*float).max(Float::F32),
            Int::I32 | Int::U32 => Float::F64,
            Int::I64 | Int::U64 | Int::I128 | Int::U128 => return None,
        }),
        (Type::Int(int), Type::Decimal(decimal)) | (Type::Decimal(decimal), Type::Int(int)) => {
            Type::Decimal(of_decimals(whole(*int), *decimal)?)
        }
        (Type::Decimal(one), Type::Decimal(other)) => Type::Decimal(of_decimals(*one, *other)?),
        (Type::Float(one), Type::Float(other)) => Type::Float((*one).max(*other)),
        (Type::Int(_), Type::BigNum) | (Type::BigNum, Type::Int(_)) => Type::BigNum,
        _ => return None,
    })
}

/// Whether it has a sign, and its bits.
fn shape(int: Int) -> (bool, u8) {
    match int {
        Int::I8 => (true, 8),
        Int::I16 => (true, 16),
        Int::I32 => (true, 32),
        Int::I64 => (true, 64),
        Int::I128 => (true, 128),
        Int::U8 => (false, 8),
        Int::U16 => (false, 16),
        Int::U32 => (false, 32),
        Int::U64 => (false, 64),
        Int::U128 => (false, 128),
    }
}

fn of_ints(one: Int, other: Int) -> Option<Type> {
    let ((one_signed, one_bits), (other_signed, other_bits)) = (shape(one), shape(other));
    if one_signed == other_signed {
        return Some(Type::Int(if one_bits >= other_bits { one } else { other }));
    }
    let (signed, unsigned) = if one_signed { (one_bits, other_bits) } else { (other_bits, one_bits) };
    Some(match (signed, unsigned) {
        (128, 128) => return None,
        (128, _) => Type::Int(Int::I128),
        (_, 128) => return None,
        _ => match signed.max(2 * unsigned) {
            16 => Type::Int(Int::I16),
            32 => Type::Int(Int::I32),
            64 => Type::Int(Int::I64),
            _ => Type::Decimal(whole(Int::U64)),
        },
    })
}

/// One that holds every value of it.
fn whole(int: Int) -> Decimal {
    let precision = match int {
        Int::I8 | Int::U8 => 3,
        Int::I16 | Int::U16 => 5,
        Int::I32 | Int::U32 => 10,
        Int::I64 => 19,
        Int::U64 => 20,
        Int::I128 | Int::U128 => 39,
    };
    Decimal::new(precision, 0).expect("a size there is")
}

/// Of no more digits than DuckDB's own.
fn of_decimals(one: Decimal, other: Decimal) -> Option<Decimal> {
    let scale = one.scale().max(other.scale());
    let before = (one.precision() - one.scale()).max(other.precision() - other.scale());
    Decimal::new(before + scale, scale).filter(|made| made.precision() <= Decimal::DUCKDB)
}
