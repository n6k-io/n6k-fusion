//! Columns of one name, which SQL may give and DataFusion does not plan, and those it would give one name.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::exec_err;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result as Planning;
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    self as logical, ColumnarValue, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, Expr, FunctionArg, FunctionArgExpr, Ident, SelectItem, SetExpr, Visit, VisitMut, Visitor, VisitorMut,
};
use n6k_fusion_common::types::Type;

use crate::unnested::call;
use crate::using::{called, normal};

const TOLD: &str = "n6k cast";

/// A cast, while it is planned: DataFusion names one as what it casts, and so takes the two for one column.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CastNamed(Signature);

impl ScalarUDFImpl for CastNamed {
    fn name(&self) -> &'static str {
        TOLD
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, types: &[DataType]) -> Planning<DataType> {
        Ok(types[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Planning<FieldRef> {
        Ok(Arc::clone(&args.arg_fields[0]))
    }

    fn schema_name(&self, args: &[logical::Expr]) -> Planning<String> {
        let (how, of, to) = match &args[0] {
            logical::Expr::Cast(cast) => ("CAST", &cast.expr, &cast.field),
            logical::Expr::TryCast(cast) => ("TRY_CAST", &cast.expr, &cast.field),
            other => return Ok(other.schema_name().to_string()),
        };
        let to = Type::try_from(to.as_ref()).map_or_else(|_| to.data_type().to_string(), |to| to.to_string());
        Ok(format!("{how}({} AS {to})", of.schema_name()))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Planning<ColumnarValue> {
        exec_err!("{TOLD} is only planned")
    }
}

pub fn register(state: &mut SessionState) -> Planning<()> {
    let told = CastNamed(Signature::any(1, Volatility::Immutable));
    state.register_udf(Arc::new(ScalarUDF::new_from_impl(told))).map(drop)
}

struct Casts;

impl VisitorMut for Casts {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if matches!(expr, Expr::Cast { .. }) {
            *expr = call(TOLD, vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(expr.clone()))]);
        }
        ControlFlow::Continue(())
    }
}

/// Puts each cast of `statement` as a `CastNamed`.
pub fn tell_casts(statement: &mut Statement) {
    if let Statement::Statement(inner) = statement {
        let _ = inner.visit(&mut Casts);
    }
}

/// The name each cast was planned by, and that of what it casts, from the longest.
#[derive(Default)]
pub struct Told(Vec<(String, String)>);

impl Told {
    /// `names` as DataFusion has them, but for those it would give more than once.
    pub fn untold(&self, names: Vec<String>) -> Vec<String> {
        let untold = |name: &String| self.0.iter().fold(name.clone(), |name, (told, of)| name.replace(told, of));
        let own: Vec<String> = names.iter().map(untold).collect();
        let is_one = |name: &String| own.iter().filter(|other| *other == name).count() == 1;
        names.into_iter().zip(&own).map(|(name, own)| if is_one(own) { own.clone() } else { name }).collect()
    }
}

/// `plan` with the casts themselves, under the names they were planned by.
pub fn with_casts(plan: LogicalPlan) -> Planning<(LogicalPlan, Told)> {
    let mut told = Vec::new();
    let plan = plan.transform_up_with_subqueries(|node| {
        let names = NamePreserver::new(&node);
        node.map_expressions(|expr| {
            let saved = names.save(&expr);
            let cast = expr.transform_up(|expr| {
                let name = expr.schema_name().to_string();
                Ok(match expr {
                    logical::Expr::ScalarFunction(mut call) if call.name() == TOLD => {
                        let cast = call.args.remove(0);
                        told.push((name.clone(), untold(&cast)));
                        Transformed::yes(cast.alias(name))
                    }
                    other => Transformed::no(other),
                })
            })?;
            Ok(cast.update_data(|expr| saved.restore(expr)))
        })
    })?;
    told.sort_by_key(|(name, _)| std::cmp::Reverse(name.len()));
    told.dedup();
    Ok((plan.data, Told(told)))
}

/// What DataFusion calls `cast`, whose own casts have been given their names.
fn untold(cast: &logical::Expr) -> String {
    let mut of = cast;
    while let logical::Expr::Cast(logical::Cast { expr, .. }) | logical::Expr::TryCast(logical::TryCast { expr, .. }) =
        of
    {
        of = expr;
        while let logical::Expr::Alias(alias) = of {
            of = &alias.expr;
        }
    }
    of.schema_name().to_string()
}

/// What a column is called in place of its name while it is planned.
#[derive(Default)]
pub struct Hidden(HashMap<String, Named>);

enum Named {
    As(String),
    /// As the one that is so many before it.
    Before(usize),
}

impl Hidden {
    pub fn restore(&self, names: Vec<String>) -> Vec<String> {
        let mut restored: Vec<String> = Vec::with_capacity(names.len());
        for (at, name) in names.into_iter().enumerate() {
            let own = match self.0.get(&name) {
                Some(Named::As(own)) => own.clone(),
                Some(Named::Before(count)) => restored[at - count].clone(),
                None => name,
            };
            restored.push(own);
        }
        restored
    }
}

#[derive(Default)]
struct Bare(Vec<String>);

impl Visitor for Bare {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Identifier(ident) = expr {
            self.0.push(normal(ident));
        }
        ControlFlow::Continue(())
    }
}

fn expr_of(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }
}

/// Hides the names that the outermost SELECT of `statement` gives, or may give, more than once.
pub fn hide(statement: &mut Statement) -> Hidden {
    let mut hidden = Hidden::default();
    let Statement::Statement(inner) = statement else { return hidden };
    let query = match &mut **inner {
        ast::Statement::Query(query) => query,
        ast::Statement::Insert(ast::Insert { source: Some(query), .. }) => query,
        _ => return hidden,
    };
    let SetExpr::Select(select) = &mut *query.body else { return hidden };
    // An alias that is read elsewhere is to stay.
    let mut read = Bare::default();
    let _ = select.group_by.visit(&mut read);
    let _ = select.having.visit(&mut read);
    let _ = select.qualify.visit(&mut read);
    let _ = query.order_by.visit(&mut read);
    let is_all = |item: &SelectItem| matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..));
    let has_all = select.projection.iter().any(is_all);
    let before = select.projection.clone();
    for (at, item) in select.projection.iter_mut().enumerate() {
        let Some(expr) = expr_of(item).cloned() else { continue };
        let earlier = &before[..at];
        let own = match called(item) {
            Some(name) => {
                let is_alias = matches!(item, SelectItem::ExprWithAlias { .. });
                let clashes = |of: &SelectItem| {
                    let are_of_tables = [of, item]
                        .iter()
                        .all(|item| matches!(item, SelectItem::UnnamedExpr(Expr::CompoundIdentifier(_))));
                    called(of).as_ref() == Some(&name) && !(are_of_tables && of != item)
                };
                if (is_alias && read.0.contains(&name)) || !(has_all || earlier.iter().any(clashes)) {
                    continue;
                }
                Named::As(name)
            }
            None => match earlier.iter().position(|of| of == item) {
                Some(first) if !has_all => Named::Before(at - first),
                _ => continue,
            },
        };
        let name = format!("n6k column {at}");
        *item = SelectItem::ExprWithAlias { expr, alias: Ident::with_quote('"', &name) };
        hidden.0.insert(name, own);
    }
    hidden
}
