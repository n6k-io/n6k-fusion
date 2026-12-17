use super::{Decimal, Float, Int, Type, TypeError};

impl Type {
    /// The smallest that holds every value of both. A moment may still be out of the range of a finer one.
    pub fn common(&self, other: &Self) -> Result<Self, TypeError> {
        common(self, other).ok_or_else(|| TypeError::NoCommon(self.clone(), other.clone()))
    }

    /// Whether `wider` holds every value of this.
    pub fn widens_to(&self, wider: &Self) -> bool {
        match (self, wider) {
            (Self::List(item), Self::List(wider)) => item.widens_to(wider),
            (Self::Date | Self::Timestamp(_), Self::Timestamp(_)) => self == wider,
            _ => common(self, wider).is_some_and(|common| common == *wider),
        }
    }
}

fn common(one: &Type, other: &Type) -> Option<Type> {
    Some(match (one, other) {
        _ if one == other => one.clone(),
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
        (Type::Float(_), Type::Float(_)) => Type::Float(Float::F64),
        (Type::Date, Type::Timestamp(unit)) | (Type::Timestamp(unit), Type::Date) => Type::Timestamp(*unit),
        (Type::Timestamp(one), Type::Timestamp(other)) => Type::Timestamp(*one.max(other)),
        (Type::List(one), Type::List(other)) => Type::List(Box::new(common(one, other)?)),
        (
            Type::Boolean
            | Type::Int(_)
            | Type::Float(_)
            | Type::Decimal(_)
            | Type::Text
            | Type::Binary
            | Type::Date
            | Type::Time
            | Type::Timestamp(_)
            | Type::TimestampTz
            | Type::List(_),
            _,
        ) => return None,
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
    Decimal { precision, scale: 0 }
}

fn of_decimals(one: Decimal, other: Decimal) -> Option<Decimal> {
    let scale = one.scale.max(other.scale);
    let before = (one.precision - one.scale).max(other.precision - other.scale);
    Decimal::new(before + scale, scale)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, ArrayRef, StringArray};

    use super::*;

    fn of(name: &str) -> Type {
        name.parse().unwrap()
    }

    #[test]
    fn of_two() {
        for (one, other, expected) in [
            ("TINYINT", "BIGINT", "BIGINT"),
            ("UTINYINT", "UINTEGER", "UINTEGER"),
            ("TINYINT", "UTINYINT", "SMALLINT"),
            ("SMALLINT", "UTINYINT", "SMALLINT"),
            ("TINYINT", "UINTEGER", "BIGINT"),
            ("BIGINT", "UBIGINT", "DECIMAL(20,0)"),
            ("SMALLINT", "FLOAT", "FLOAT"),
            ("INTEGER", "FLOAT", "DOUBLE"),
            ("INTEGER", "DOUBLE", "DOUBLE"),
            ("FLOAT", "DOUBLE", "DOUBLE"),
            ("BIGINT", "DECIMAL(10,2)", "DECIMAL(21,2)"),
            ("DECIMAL(10,2)", "DECIMAL(5,4)", "DECIMAL(12,4)"),
            ("DATE", "TIMESTAMP_S", "TIMESTAMP_S"),
            ("TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMP_NS"),
            ("TIMESTAMP", "TIMESTAMP_MS", "TIMESTAMP"),
            ("INTEGER[]", "BIGINT[]", "BIGINT[]"),
            ("VARCHAR", "VARCHAR", "VARCHAR"),
        ] {
            assert_eq!(of(one).common(&of(other)), Ok(of(expected)), "{one} {other}");
            assert_eq!(of(other).common(&of(one)), Ok(of(expected)), "{other} {one}");
        }
    }

    #[test]
    fn of_two_that_have_none() {
        for (one, other) in [
            ("BIGINT", "DOUBLE"),
            ("UBIGINT", "FLOAT"),
            ("DECIMAL(10,2)", "DOUBLE"),
            ("DECIMAL(38,0)", "DECIMAL(5,2)"),
            ("VARCHAR", "BIGINT"),
            ("VARCHAR", "BLOB"),
            ("VARCHAR", "DATE"),
            ("BOOLEAN", "INTEGER"),
            ("TIMESTAMP", "TIMESTAMPTZ"),
            ("DATE", "TIMESTAMPTZ"),
            ("TIME", "TIMESTAMP"),
            ("BIGINT[]", "DOUBLE[]"),
            ("BIGINT", "BIGINT[]"),
        ] {
            let (one, other) = (of(one), of(other));
            assert_eq!(one.common(&other), Err(TypeError::NoCommon(one.clone(), other.clone())));
            assert_eq!(other.common(&one), Err(TypeError::NoCommon(other, one)));
        }
    }

    /// The least and the most of each number goes to what it has in common with every other, and back.
    #[test]
    fn holds_both() {
        let numbers = [
            ("TINYINT", ["-128", "127"]),
            ("SMALLINT", ["-32768", "32767"]),
            ("INTEGER", ["-2147483648", "2147483647"]),
            ("BIGINT", ["-9223372036854775808", "9223372036854775807"]),
            ("UTINYINT", ["0", "255"]),
            ("USMALLINT", ["0", "65535"]),
            ("UINTEGER", ["0", "4294967295"]),
            ("UBIGINT", ["0", "18446744073709551615"]),
            ("FLOAT", ["0.1", "3.4e38"]),
            ("DOUBLE", ["0.1", "1.7e308"]),
            ("DECIMAL(5,2)", ["-999.99", "999.99"]),
            ("DECIMAL(4,4)", ["-0.9999", "0.9999"]),
        ];
        for (one, extremes) in numbers {
            let extremes: ArrayRef = Arc::new(StringArray::from(extremes.to_vec()));
            let held = of(one).fit(&extremes).unwrap();
            for (other, _) in numbers {
                let Ok(common) = of(one).common(&of(other)) else { continue };
                let there = common.fit(&held).unwrap_or_else(|e| panic!("{one} {other}: {e}"));
                assert_eq!(of(one).fit(&there).unwrap().as_ref(), held.as_ref() as &dyn Array, "{one} {other}");
                assert!(of(one).widens_to(&common), "{one} {common}");
            }
        }
    }

    #[test]
    fn finer_moments_may_be_out_of_range() {
        assert!(!of("TIMESTAMP").widens_to(&of("TIMESTAMP_NS")));
        assert!(!of("BIGINT").widens_to(&of("INTEGER")));
        assert!(!of("BIGINT").widens_to(&of("DOUBLE")));
    }
}
