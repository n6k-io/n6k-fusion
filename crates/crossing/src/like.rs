//! A client's LIKE has no escape character unless `compat_escape` names one (IMPLEMENTING.md, Function options).
//! Each is written again with `\` as its stated escape character, which DataFusion reads before any provider does.

use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::string::expr_fn::replace;
use datafusion::logical_expr::{Expr, LogicalPlan, lit};
use datafusion_substrait::substrait::proto::expression::ScalarFunction;
use n6k_fusion_core::error::{ErrorKind, ProviderError};

const LIKES: [&str; 4] = ["like", "not_like", "ilike", "not_ilike"];

fn invalid(message: impl Into<String>) -> DataFusionError {
    ProviderError::of(ErrorKind::Other, message)
}

pub use crate::connection::COMPAT_ESCAPE as ESCAPE;

/// The escape character `call` states, of the function `name`.
pub fn escape_of(name: &str, call: &ScalarFunction) -> Result<Option<char>> {
    let name = name.split(':').next().unwrap_or(name);
    let mut escape = None;
    for option in call.options.iter().filter(|option| option.name == ESCAPE) {
        if !LIKES.contains(&name) {
            return Err(invalid(format!("{name} takes no option {:?}", option.name)));
        }
        let mut chars = match &option.preference[..] {
            [one] => one.chars(),
            _ => return Err(invalid("compat_escape holds one value")),
        };
        escape = match (chars.next(), chars.next()) {
            (Some(one), None) => Some(one),
            _ => return Err(invalid("compat_escape is one character")),
        };
    }
    Ok(escape)
}

/// `pattern`, with no escape character but `escape`, as one where `\` is.
fn backslashed(pattern: &str, escape: Option<char>) -> Result<String> {
    let mut written = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            let escaped = chars.next().ok_or_else(|| invalid("a LIKE pattern ends in its escape character"))?;
            written.push('\\');
            written.push(escaped);
        } else if c == '\\' {
            written.push_str("\\\\");
        } else {
            written.push(c);
        }
    }
    Ok(written)
}

/// Each LIKE of `plan`, whose escape characters are the client's, as one where `\` escapes.
pub fn plan_backslashed(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| plan.map_expressions(expr_backslashed)).map(|done| done.data)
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
                return Err(ProviderError::of(ErrorKind::NotImplemented, said));
            }
        };
        like.escape_char = Some('\\');
        Ok(Transformed::yes(Expr::Like(like)))
    })
}

#[cfg(test)]
mod tests {
    use datafusion_substrait::substrait::proto::FunctionOption;

    use super::*;

    fn with(options: &[(&str, &[&str])]) -> ScalarFunction {
        let options = options.iter().map(|(name, preference)| FunctionOption {
            name: (*name).to_owned(),
            preference: preference.iter().map(|p| (*p).to_owned()).collect(),
        });
        ScalarFunction { options: options.collect(), ..ScalarFunction::default() }
    }

    #[test]
    fn escape_is_stated_on_a_like_only() {
        assert_eq!(escape_of("like:str_str", &with(&[])).unwrap(), None);
        assert_eq!(escape_of("ilike", &with(&[("compat_escape", &["!"])])).unwrap(), Some('!'));
        assert_eq!(escape_of("like", &with(&[("case_sensitivity", &["CASE_SENSITIVE"])])).unwrap(), None);
        for (name, options) in [
            ("upper", &[("compat_escape", &["!"][..])][..]),
            ("like", &[("compat_escape", &["!!"])]),
            ("like", &[("compat_escape", &[])]),
            ("like", &[("compat_escape", &["!", "#"])]),
        ] {
            assert!(escape_of(name, &with(options)).is_err(), "{name} {options:?}");
        }
    }

    #[test]
    fn patterns_are_written_for_a_backslash() {
        for (pattern, escape, written) in [
            ("a%_", None, "a%_"),
            ("%\\%", None, "%\\\\%"),
            ("C:\\temp", None, "C:\\\\temp"),
            ("a!%b", Some('!'), "a\\%b"),
            ("a!!b\\", Some('!'), "a\\!b\\\\"),
            ("a\\%", Some('\\'), "a\\%"),
        ] {
            assert_eq!(backslashed(pattern, escape).unwrap(), written, "{pattern} {escape:?}");
        }
        assert!(backslashed("a!", Some('!')).is_err());
        assert!(backslashed("a\\", Some('\\')).is_err());
    }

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
