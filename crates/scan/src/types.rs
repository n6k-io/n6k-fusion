//! Types as DataFusion's expressions have them.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::ScalarValue;
use datafusion::common::metadata::FieldMetadata;
use datafusion::error::Result;
use datafusion::logical_expr::{
    self, ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
pub use n6k_fusion_common::types::*;

use crate::error::external;

pub trait InExpr {
    /// A constant of this, labelled as its fields are.
    fn literal(&self, value: ScalarValue) -> Expr;
    /// An expression that casts `expr`, of type `from`, to this by `Cast`.
    fn cast_exactly(&self, from: &Self, expr: Expr) -> Expr;
    /// An expression that casts `expr`, of type `from`, to this.
    fn cast(&self, from: &Self, expr: Expr) -> Expr;
}

impl InExpr for Type {
    fn literal(&self, value: ScalarValue) -> Expr {
        let labelled = self.field("", true);
        let metadata = (!labelled.metadata().is_empty()).then(|| FieldMetadata::from(labelled.metadata()));
        Expr::Literal(value, metadata)
    }

    fn cast_exactly(&self, from: &Self, expr: Expr) -> Expr {
        call(from, self, expr)
    }

    fn cast(&self, from: &Self, expr: Expr) -> Expr {
        if !self.arrow_casts(from) {
            return self.cast_exactly(from, expr);
        }
        let field = self.field("", true);
        let field = if field.metadata().is_empty() { field } else { field.with_name(self.to_string()) };
        Expr::Cast(logical_expr::Cast::new_from_field(Box::new(expr), Arc::new(field)))
    }
}

/// `Cast` in a plan, where Arrow's would cast the values that hold a labelled type as if they were it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Call {
    from: Type,
    to: Type,
    signature: Signature,
}

/// A call of `Cast` from `from` to `to` on `expr`.
fn call(from: &Type, to: &Type, expr: Expr) -> Expr {
    let made = Call { from: from.clone(), to: to.clone(), signature: Signature::any(1, Volatility::Immutable) };
    ScalarUDF::new_from_impl(made).call(vec![expr])
}

/// What `expr` casts, from and to which type, if it is a call of `Cast`.
pub fn cast_call(expr: &Expr) -> Option<(&Expr, &Type, &Type)> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    let made = function.func.inner().downcast_ref::<Call>()?;
    Some((function.args.first()?, &made.from, &made.to))
}

impl ScalarUDFImpl for Call {
    fn name(&self) -> &str {
        "n6k_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.to.storage())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(self.to.field(self.name(), args.arg_fields[0].is_nullable())))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let values = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        Ok(ColumnarValue::Array(self.to.fit_from(&self.from, &values).map_err(external)?))
    }
}
