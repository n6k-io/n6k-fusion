//! DuckDB's SQL.

mod functions;
mod spelling;

use datafusion::common::config::Dialect;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{BinaryOperator, Expr};
use n6k_fusion_common::wire::plan::Work;
use n6k_fusion_protocol::substrait::proto::plan_rel::RelType;
use n6k_fusion_serving::error::LinkError;
use n6k_fusion_serving::sql::Planned;

use crate::plan::{Rules, find};
use crate::tables::Tables;

pub const RULES: Rules = Rules { parser: Dialect::DuckDB, nulls_last: true, unserved };

pub async fn plan(mut statement: Statement, over: Tables<'_>) -> Result<Planned, LinkError> {
    functions::ensure_known(&statement)?;
    let found = find(&mut statement, over, &RULES)?;
    let labels = spelling::settle(&mut statement, found.columns());
    let mut planned = found.plan(statement).await?;
    if let Work::Read(plan) = &mut planned.work {
        for relation in &mut plan.relations {
            if let Some(RelType::Root(root)) = &mut relation.rel_type {
                root.names = labels.restore(std::mem::take(&mut root.names));
            }
        }
    }
    Ok(planned)
}

/// DuckDB's bitwise operators bind alike and to the left, the parser's do not.
fn unserved(expr: &Expr) -> Option<&'static str> {
    match expr {
        Expr::BinaryOp { op, right, .. }
            if is_bitwise(op) && matches!(&**right, Expr::BinaryOp { op, .. } if is_bitwise(op)) =>
        {
            Some("&, |, << and >> beside each other without parentheses")
        }
        _ => None,
    }
}

fn is_bitwise(op: &BinaryOperator) -> bool {
    use BinaryOperator::{BitwiseAnd, BitwiseOr, PGBitwiseShiftLeft, PGBitwiseShiftRight};
    matches!(op, BitwiseAnd | BitwiseOr | PGBitwiseShiftLeft | PGBitwiseShiftRight)
}
