use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field};

use super::definition::{Definition, shown, strict};
use super::wide::Wide;
use super::{Type, TypeError, numbers};

pub(super) struct BigNum;

impl Definition for BigNum {
    fn from_arrow(_held: &DataType) -> Option<Result<Type, TypeError>> {
        None
    }

    fn from_extension(name: &str, metadata: Option<&str>, held: &DataType) -> Option<Type> {
        Wide::Big.is(name, metadata, held).then_some(Type::BigNum)
    }

    fn from_name(name: &str) -> Option<Type> {
        ["BIGNUM", "VARINT"].iter().any(|own| name.eq_ignore_ascii_case(own)).then_some(Type::BigNum)
    }

    fn arrow(&self) -> DataType {
        Wide::Big.held()
    }

    fn name(&self) -> String {
        "BIGNUM".to_owned()
    }

    fn extension(&self) -> Option<&'static str> {
        Some(Wide::Big.label())
    }

    fn is_comparable(&self) -> bool {
        true
    }

    fn holds_itself(&self) -> bool {
        true
    }

    fn takes(&self, from: &Type) -> bool {
        numbers::takes_constant(from)
    }

    fn takes_constant(&self, of: &Type) -> bool {
        numbers::takes_constant(of)
    }

    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        Wide::Big.plain(values)
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        Wide::Big.fitted(from, values)
    }

    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        strict(values, &DataType::Utf8)
    }

    fn common(&self, other: &Type) -> Option<Type> {
        numbers::common(&Type::BigNum, other)
    }

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        shown(value)
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        Some(Wide::Big.duckdb_field(name, nullable))
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        Some(Wide::Big.to_duckdb(values))
    }
}
