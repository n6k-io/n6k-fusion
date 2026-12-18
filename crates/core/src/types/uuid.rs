use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, FixedSizeBinaryArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};

use super::definition::{Definition, strict};
use super::{Type, TypeError};

pub(super) struct Uuid;

const HELD: DataType = DataType::FixedSizeBinary(16);
pub(super) const EXTENSION: &str = "arrow.uuid";

impl Definition for Uuid {
    fn from_arrow(_held: &DataType) -> Option<Result<Type, TypeError>> {
        None
    }

    /// Without the label, 16 bytes are any 16 bytes.
    fn from_extension(name: &str, held: &DataType) -> Option<Type> {
        (name == EXTENSION && *held == HELD).then_some(Type::Uuid)
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("UUID").then_some(Type::Uuid)
    }

    fn arrow(&self) -> DataType {
        HELD
    }

    fn name(&self) -> String {
        "UUID".to_owned()
    }

    fn extension(&self) -> Option<&'static str> {
        Some(EXTENSION)
    }

    /// Byte by byte, as Postgres and DuckDB order them.
    fn is_comparable(&self) -> bool {
        true
    }

    fn takes(&self, from: &Type) -> bool {
        *from == Type::Text
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match from {
            Type::Text => of_text(values),
            _ => None,
        }
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        Some(written(value.as_fixed_size_binary_opt()?.value(0)))
    }

    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        let uuids = values.as_fixed_size_binary_opt()?;
        Some(Arc::new(uuids.iter().map(|uuid| uuid.map(written)).collect::<StringArray>()))
    }

    fn cast_from(&self, from: &Type, expr: Expr) -> Option<Expr> {
        (*from == Type::Text).then(|| ScalarUDF::new_from_impl(Convert::of_text()).call(vec![expr]))
    }

    fn cast_to_text(&self, expr: Expr) -> Option<Expr> {
        Some(ScalarUDF::new_from_impl(Convert::to_text()).call(vec![expr]))
    }
}

/// As Postgres and DuckDB write one.
fn written(bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

/// Its 32 hex digits, with or without the hyphens where it is written with them, and in braces or not.
fn read(text: &str) -> Option<[u8; 16]> {
    let text = text.trim();
    let text = text.strip_prefix('{').and_then(|t| t.strip_suffix('}')).unwrap_or(text);
    let digits: String = match text.len() {
        32 => text.to_owned(),
        36 if [8, 13, 18, 23].iter().all(|at| text.as_bytes()[*at] == b'-') => text.replace('-', ""),
        _ => return None,
    };
    let mut bytes = [0; 16];
    for (at, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(digits.get(2 * at..2 * at + 2)?, 16).ok()?;
    }
    Some(bytes)
}

fn of_text(values: &ArrayRef) -> Option<ArrayRef> {
    let texts = strict(values, &DataType::Utf8)?;
    let uuids = texts.as_string::<i32>().iter().map(|text| text.map(read).map_or(Some(None), |read| read.map(Some)));
    let uuids = uuids.collect::<Option<Vec<_>>>()?;
    Some(Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(uuids.into_iter(), 16).ok()?))
}

/// A cast Arrow has none for: its bytes are not its text.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Convert {
    to_text: bool,
    signature: Signature,
}

impl Convert {
    fn of_text() -> Self {
        Self {
            to_text: false,
            signature: Signature::new(TypeSignature::Exact(vec![DataType::Utf8]), Volatility::Immutable),
        }
    }

    fn to_text() -> Self {
        Self { to_text: true, signature: Signature::new(TypeSignature::Exact(vec![HELD]), Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for Convert {
    fn name(&self) -> &str {
        if self.to_text { "uuid_text" } else { "text_uuid" }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(if self.to_text { DataType::Utf8 } else { HELD })
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let nullable = args.arg_fields[0].is_nullable();
        let of = if self.to_text { Type::Text } else { Type::Uuid };
        Ok(Arc::new(of.field(self.name(), nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let values = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let made = if self.to_text { Uuid.as_text(&values) } else { of_text(&values) };
        let of = if self.to_text { Type::Text } else { Type::Uuid };
        Ok(ColumnarValue::Array(made.ok_or(TypeError::DoesNotFit(of))?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;

    use super::*;
    use crate::types::Cast;

    #[test]
    fn to_text_and_back() {
        let text = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        let made = Type::Uuid.read_constant(text).unwrap();
        assert_eq!(Type::Uuid.write_constant(&made).as_deref(), Some(text));
        for same in [
            "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11",
        ] {
            assert_eq!(Type::Uuid.read_constant(same).unwrap().as_ref(), made.as_ref(), "{same}");
        }
        for wrong in [
            "",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
            "a0eebc99x9c0b-4ef8-bb6d-6bb9bd380a11",
            "g0eebc999c0b4ef8bb6d6bb9bd380a11",
        ] {
            assert!(Type::Uuid.read_constant(wrong).is_err(), "{wrong}");
        }
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some(text), None]));
        let uuids = Type::Uuid.fit(&texts).unwrap();
        assert_eq!(Cast::new(&Type::Uuid, &Type::Text).unwrap().apply(&uuids).unwrap().as_ref(), texts.as_ref());
        assert!(uuids.is_null(1));
    }

    #[test]
    fn bytes_held_as_one_are_taken_for_one() {
        let bytes: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter([[7u8; 16]].into_iter()).unwrap());
        assert_eq!(Type::Uuid.fit(&bytes).unwrap().as_ref(), bytes.as_ref());
        let other: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter([[7u8; 8]].into_iter()).unwrap());
        assert!(Type::Uuid.fit(&other).is_err());
    }

    #[test]
    fn are_told_from_other_bytes_by_their_label() {
        let plain = datafusion::arrow::datatypes::Field::new("u", HELD, true);
        assert_eq!(Type::try_from(&plain), Ok(Type::Binary));
        assert_eq!(Type::try_from(&Type::Uuid.field("u", true)), Ok(Type::Uuid));
        assert_eq!(
            Type::try_from(&Type::List(Box::new(Type::Uuid)).field("l", true)),
            Ok(Type::List(Box::new(Type::Uuid)))
        );
    }
}
