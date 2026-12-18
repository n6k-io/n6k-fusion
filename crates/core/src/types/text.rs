use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;

use datafusion::logical_expr::Expr;

use super::definition::Definition;
use super::{Type, TypeError};

pub(super) struct Text;

impl Definition for Text {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        matches!(held, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View).then_some(Ok(Type::Text))
    }

    /// It is held as text, though its own type is not supported (`unsupported`).
    fn from_extension(name: &str, held: &DataType) -> Option<Type> {
        (name == crate::unsupported::LABEL && *held == DataType::Utf8).then_some(Type::Text)
    }

    fn from_name(name: &str) -> Option<Type> {
        name.eq_ignore_ascii_case("VARCHAR").then_some(Type::Text)
    }

    fn arrow(&self) -> DataType {
        DataType::Utf8
    }

    fn name(&self) -> String {
        "VARCHAR".to_owned()
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        from.definition().as_text(values)
    }

    fn takes(&self, from: &Type) -> bool {
        from.definition().cast_to_text(Expr::Literal(datafusion::common::ScalarValue::Null, None)).is_some()
            || !from.is_labelled() && datafusion::arrow::compute::can_cast_types(&from.storage(), &DataType::Utf8)
    }

    fn cast_from(&self, from: &Type, expr: Expr) -> Option<Expr> {
        from.definition().cast_to_text(expr)
    }
}
