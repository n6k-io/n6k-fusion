//! A client's LIKE has no escape character unless `compat_escape` names one (IMPLEMENTING.md, Function options).
//! Each is written again with `\` as its stated escape character, which DataFusion reads before any provider does.

use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::functions::string::expr_fn::replace;
use datafusion::logical_expr::{Expr, LogicalPlan, lit};
use n6k_fusion_common::typing::options;

use crate::error::{self, ErrorKind, external};

/// Each LIKE of `plan`, whose escape characters are the client's, as one where `\` escapes.
pub fn plan_backslashed(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| plan.map_expressions(expr_backslashed)).map(|done| done.data)
}

/// `pattern`, with no escape character but `escape`, as one where `\` is.
fn backslashed(pattern: &str, escape: Option<char>) -> Result<String> {
    options::backslashed(pattern, escape).map_err(external)
}

pub fn expr_backslashed(expr: Expr) -> Result<Transformed<Expr>> {
    expr.transform_up(|expr| {
        let Expr::Like(mut like) = expr else {
            return Ok(Transformed::no(expr));
        };
        let escape = like.escape_char.take();
        *like.pattern = match *like.pattern {
            Expr::Literal(ScalarValue::Utf8(Some(p)), meta) => {
                Expr::Literal(ScalarValue::Utf8(Some(backslashed(&p, escape)?)), meta)
            }
            Expr::Literal(ScalarValue::LargeUtf8(Some(p)), meta) => {
                Expr::Literal(ScalarValue::LargeUtf8(Some(backslashed(&p, escape)?)), meta)
            }
            Expr::Literal(ScalarValue::Utf8View(Some(p)), meta) => {
                Expr::Literal(ScalarValue::Utf8View(Some(backslashed(&p, escape)?)), meta)
            }
            pattern @ Expr::Literal(..) => pattern,
            pattern if escape == Some('\\') => pattern,
            pattern if escape.is_none() => replace(pattern, lit("\\"), lit("\\\\")),
            _ => {
                let said = "n6k-fusion serves a LIKE with an escape character other than \\ only on a constant pattern";
                return Err(error::of(ErrorKind::NotImplemented, said));
            }
        };
        like.escape_char = Some('\\');
        Ok(Transformed::yes(Expr::Like(like)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_like_states_its_escape() {
        use datafusion::logical_expr::{col, expr::Like};
        let like = |pattern: Expr, escape_char| {
            Expr::Like(Like::new(false, Box::new(col("s")), Box::new(pattern), escape_char, false))
        };
        for (given, escape, written) in [
            (lit("%\\%"), None, lit("%\\\\%")),
            (lit("a!%"), Some('!'), lit("a\\%")),
            (col("p"), None, replace(col("p"), lit("\\"), lit("\\\\"))),
            (col("p"), Some('\\'), col("p")),
        ] {
            let done = expr_backslashed(like(given.clone(), escape)).unwrap().data;
            assert_eq!(done, like(written, Some('\\')), "{given} {escape:?}");
        }
        assert!(expr_backslashed(like(col("p"), Some('!'))).is_err());
    }
}
