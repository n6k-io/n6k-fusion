use std::sync::Arc;

use arrow::array::{ArrayRef, StringArray};

use super::{Type, TypeError};

impl Type {
    /// The text a client says `value` by, an array of one that is of this type; `None` if there is none.
    pub fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        self.definition().write_constant(value)
    }

    fn has_constants(&self) -> bool {
        match self {
            Self::Text => true,
            Self::List(item) => item.has_constants(),
            of => of.definition().takes(&Self::Text),
        }
    }

    /// The value a client says by `text`, in an array of one.
    pub fn read_constant(&self, text: &str) -> Result<ArrayRef, TypeError> {
        if !self.has_constants() {
            return Err(TypeError::NoConstant(self.clone()));
        }
        let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
        self.definition().read_constant(&array).ok_or_else(|| TypeError::no_conversion(text, self.clone()))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, AsArray, BinaryArray};

    use super::*;

    #[test]
    fn to_text_and_back() {
        for (name, text) in [
            ("BIGINT", "-5"),
            ("UBIGINT", "18446744073709551615"),
            ("DOUBLE", "inf"),
            ("DECIMAL(10,2)", "-12.50"),
            ("BLOB", "\\x00\\xFF\\x5C"),
            ("TIMESTAMP_NS", "1970-01-01 00:00:00.000000001"),
            ("BOOLEAN", "true"),
            ("VARCHAR", "it's \\ $x"),
            ("DATE", "2026-01-02"),
            ("TIME", "12:34:56.000001"),
            ("TIMESTAMPTZ", "2026-01-03 10:00:00.000001Z"),
        ] {
            let of: Type = name.parse().unwrap();
            assert_eq!(of.write_constant(&of.read_constant(text).unwrap()).as_deref(), Some(text), "{name}");
        }
    }

    /// The texts are DuckDB 2.0.0's own of such lists.
    #[test]
    fn lists() {
        let read = |name: &str, text: &str| name.parse::<Type>().unwrap().read_constant(text);
        let items = |held: ArrayRef| held.as_list::<i32>().value(0);
        let text =
            r#"['a, b', NULL, 'NULL', 'null', '', 'it\'s', ' x ', '[y]', 'a"b', 'c\\d', 'e:f', '{', é, '(p)', x y]"#;
        let expected = [
            Some("a, b"),
            None,
            Some("NULL"),
            Some("null"),
            Some(""),
            Some("it's"),
            Some(" x "),
            Some("[y]"),
            Some("a\"b"),
            Some("c\\d"),
            Some("e:f"),
            Some("{"),
            Some("é"),
            Some("(p)"),
            Some("x y"),
        ];
        assert_eq!(items(read("VARCHAR[]", text).unwrap()).as_string::<i32>(), &StringArray::from(expected.to_vec()));
        for (name, text) in [
            ("VARCHAR[]", text),
            ("VARCHAR[]", "[]"),
            ("VARCHAR[]", " [ ] "),
            ("VARCHAR[]", "[a\\, b, ]"),
            ("VARCHAR[][]", "[['a, b', NULL], NULL, [], ['it\\'s']]"),
            ("BIGINT[]", "[1, NULL, -3]"),
            ("DOUBLE[]", "[1.5, inf]"),
            ("DECIMAL(4,2)[]", "[1.50]"),
            ("BLOB[]", "['\\\\x00a']"),
            ("DATE[]", "[2024-01-02]"),
            ("TIMESTAMP[]", "['2024-01-01 10:20:30']"),
            ("BOOLEAN[]", "[true, false]"),
        ] {
            let of: Type = name.parse().unwrap();
            let held = of.read_constant(text).unwrap();
            let written = of.write_constant(&held).unwrap();
            assert_eq!(&of.read_constant(&written).unwrap(), &held, "{name} {text} {written}");
        }
        assert_eq!(
            items(read("VARCHAR[]", "[a\\, b, ]").unwrap()).as_string::<i32>(),
            &StringArray::from(vec!["a\\", "b", ""])
        );
        assert_eq!(items(read("BIGINT[]", "[]").unwrap()).len(), 0);
        for (name, text) in [
            ("VARCHAR[]", "x"),
            ("VARCHAR[]", "[a"),
            ("VARCHAR[]", "[a]b"),
            ("VARCHAR[]", "['a]"),
            ("VARCHAR[]", "[a)]"),
            ("BIGINT[]", "[x]"),
            ("BIGINT[][]", "[1]"),
        ] {
            assert!(matches!(read(name, text), Err(TypeError::NoConversion { .. })), "{name} {text}");
        }
    }

    #[test]
    fn bytes() {
        let made = Type::Binary.read_constant("a\\x00\\xFf\\x5Cb").unwrap();
        assert_eq!(made.as_ref(), &BinaryArray::from(vec![&b"a\x00\xff\\b"[..]]) as &dyn Array);
        for bad in ["\\", "\\x", "\\x0", "\\n", "\\x+1", "\\x0é"] {
            assert_eq!(
                Type::Binary.read_constant(bad).unwrap_err(),
                TypeError::no_conversion(bad, Type::Binary),
                "{bad}"
            );
        }
    }

    #[test]
    fn says_what_it_could_not_convert() {
        let bigint: Type = "BIGINT".parse().unwrap();
        let error = bigint.read_constant("it's").unwrap_err();
        assert_eq!(error.to_string(), "could not convert 'it''s' to BIGINT");
        let error = bigint.read_constant(&"x".repeat(100)).unwrap_err();
        assert_eq!(error.to_string(), format!("could not convert '{}…' to BIGINT", "x".repeat(64)));
    }

    #[test]
    fn types_without_constants() {
        for name in ["STRUCT(a BIGINT)", "STRUCT(a BIGINT)[]", "NULL"] {
            let of: Type = name.parse().unwrap();
            assert_eq!(of.read_constant("x").unwrap_err(), TypeError::NoConstant(of));
        }
    }
}
