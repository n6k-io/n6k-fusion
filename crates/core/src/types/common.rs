use super::{Type, TypeError};

impl Type {
    /// The smallest that holds every value of both. A moment may still be out of the range of a finer one.
    pub fn common(&self, other: &Self) -> Result<Self, TypeError> {
        if self == other || *other == Self::Null {
            return Ok(self.clone());
        }
        if *self == Self::Null {
            return Ok(other.clone());
        }
        self.definition().common(other).ok_or_else(|| TypeError::NoCommon(self.clone(), other.clone()))
    }

    /// An error for one whose values Arrow would compare, sort or group wrongly.
    pub fn comparable(&self) -> Result<(), TypeError> {
        if self.definition().is_comparable() { Ok(()) } else { Err(TypeError::NotComparable(self.clone())) }
    }

    /// Whether `fit` may give only the nearest there is to a value of it.
    pub fn rounds(&self) -> bool {
        self.definition().rounds()
    }

    /// Whether `wider` holds every value of this.
    pub fn widens_to(&self, wider: &Self) -> bool {
        self == wider || *self == Self::Null || self.definition().widens_to(wider)
    }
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
            ("STRUCT(a INTEGER, b DATE)", "STRUCT(a BIGINT, b DATE)", "STRUCT(a BIGINT, b DATE)"),
            ("VARCHAR", "VARCHAR", "VARCHAR"),
            ("NULL", "DATE", "DATE"),
            ("NULL[]", "BIGINT[]", "BIGINT[]"),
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
            ("STRUCT(a BIGINT)", "STRUCT(b BIGINT)"),
            ("STRUCT(a BIGINT)", "STRUCT(a BIGINT, b BIGINT)"),
            ("STRUCT(a BIGINT)", "BIGINT"),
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
        assert!(of("NULL").widens_to(&of("BIGINT")) && !of("BIGINT").widens_to(&of("NULL")));
        assert!(!of("BIGINT").widens_to(&of("DOUBLE")));
        assert!(of("STRUCT(a INTEGER)").widens_to(&of("STRUCT(a BIGINT)")));
        assert!(!of("STRUCT(a TIMESTAMP)").widens_to(&of("STRUCT(a TIMESTAMP_NS)")));
    }
}
