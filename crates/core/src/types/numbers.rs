//! What `Int`, `Float` and `Decimal` are to each other.

use super::{Decimal, Float, Int, Type};

pub(super) fn takes_constant(of: &Type) -> bool {
    matches!(of, Type::Text | Type::Int(_) | Type::Float(_) | Type::Decimal(_))
}

pub(super) fn common(one: &Type, other: &Type) -> Option<Type> {
    Some(match (one, other) {
        (Type::Int(one), Type::Int(other)) => of_ints(*one, *other),
        (Type::Int(int), Type::Float(float)) | (Type::Float(float), Type::Int(int)) => Type::Float(match int {
            Int::I8 | Int::I16 | Int::U8 | Int::U16 => *float,
            Int::I32 | Int::U32 => Float::F64,
            Int::I64 | Int::U64 => return None,
        }),
        (Type::Int(int), Type::Decimal(decimal)) | (Type::Decimal(decimal), Type::Int(int)) => {
            Type::Decimal(of_decimals(whole(*int), *decimal)?)
        }
        (Type::Decimal(one), Type::Decimal(other)) => Type::Decimal(of_decimals(*one, *other)?),
        (Type::Float(one), Type::Float(other)) => Type::Float(if one == other { *one } else { Float::F64 }),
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
        Int::U8 => (false, 8),
        Int::U16 => (false, 16),
        Int::U32 => (false, 32),
        Int::U64 => (false, 64),
    }
}

fn of_ints(one: Int, other: Int) -> Type {
    let ((one_signed, one_bits), (other_signed, other_bits)) = (shape(one), shape(other));
    if one_signed == other_signed {
        return Type::Int(if one_bits >= other_bits { one } else { other });
    }
    let (signed, unsigned) = if one_signed { (one_bits, other_bits) } else { (other_bits, one_bits) };
    match signed.max(2 * unsigned) {
        16 => Type::Int(Int::I16),
        32 => Type::Int(Int::I32),
        64 => Type::Int(Int::I64),
        _ => Type::Decimal(whole(Int::U64)),
    }
}

/// One that holds every value of it.
fn whole(int: Int) -> Decimal {
    let precision = match int {
        Int::I8 | Int::U8 => 3,
        Int::I16 | Int::U16 => 5,
        Int::I32 | Int::U32 => 10,
        Int::I64 => 19,
        Int::U64 => 20,
    };
    Decimal::new(precision, 0).expect("a size there is")
}

fn of_decimals(one: Decimal, other: Decimal) -> Option<Decimal> {
    let scale = one.scale().max(other.scale());
    let before = (one.precision() - one.scale()).max(other.precision() - other.scale());
    Decimal::new(before + scale, scale)
}
