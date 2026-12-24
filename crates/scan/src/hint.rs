//! Comparisons of a column with a value, which a source may use to read less.

use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};

pub struct FilterHint {
    pub column: String,
    pub op: &'static str,
    pub value: HintValue,
}

pub enum HintValue {
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
}

/// Those of `filters` that are hints.
pub fn hints(filters: &[Expr]) -> Vec<FilterHint> {
    filters.iter().filter_map(hint).collect()
}

fn hint(filter: &Expr) -> Option<FilterHint> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = filter else {
        return None;
    };
    let (column, value, op) = match (left.as_ref(), right.as_ref()) {
        (Expr::Column(c), Expr::Literal(v, _)) => (c, v, *op),
        (Expr::Literal(v, _), Expr::Column(c)) => (c, v, op.swap()?),
        _ => return None,
    };
    let op = match op {
        Operator::Eq => "=",
        Operator::NotEq => "!=",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        _ => return None,
    };
    let value = match value {
        ScalarValue::Int8(Some(v)) => HintValue::Int((*v).into()),
        ScalarValue::Int16(Some(v)) => HintValue::Int((*v).into()),
        ScalarValue::Int32(Some(v)) => HintValue::Int((*v).into()),
        ScalarValue::Int64(Some(v)) => HintValue::Int(*v),
        ScalarValue::Float32(Some(v)) => HintValue::Float((*v).into()),
        ScalarValue::Float64(Some(v)) => HintValue::Float(*v),
        ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) | ScalarValue::LargeUtf8(Some(v)) => {
            HintValue::Str(v.clone())
        }
        ScalarValue::Boolean(Some(v)) => HintValue::Bool(*v),
        _ => return None,
    };
    Some(FilterHint { column: column.name.clone(), op, value })
}
