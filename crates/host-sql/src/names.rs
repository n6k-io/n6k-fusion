//! Columns of one name, which SQL may give and DataFusion does not plan.

use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, Expr, Ident, SelectItem, SetExpr, Visit, Visitor};

use crate::using::{called, normal};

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
