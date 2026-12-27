//! `range`, `generate_series` and `unnest` in a FROM, put as queries of `unnest`. As in DuckDB, the one column is called
//! as its table is, and may be called as the function is too.

use std::ops::ControlFlow;

use datafusion::common::config::Dialect;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident, ObjectName,
    OrderBy, OrderByKind, Query, Select, SelectItem, SetExpr, TableAlias, TableFactor, TableFunctionArgs, VisitMut,
    VisitorMut,
};
use n6k_fusion_crossing::error::LinkError;

use crate::plan::statements;
use crate::using::normal;

pub fn rewrite(statement: &mut Statement) -> Result<(), LinkError> {
    let Statement::Statement(inner) = statement else { return Ok(()) };
    match inner.visit(&mut Rewriter) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

struct Rewriter;

impl VisitorMut for Rewriter {
    type Break = LinkError;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<LinkError> {
        let Query { body, order_by, .. } = query;
        if let (SetExpr::Select(select), Some(OrderBy { kind: OrderByKind::Expressions(exprs), .. })) =
            (&**body, order_by)
        {
            // One that names what the SELECT gives is of that.
            let given: Vec<String> = select.projection.iter().filter_map(crate::using::called).collect();
            let mut names = Names::of(select);
            names.sole.take_if(|sole| given.contains(&sole.function));
            for by in exprs {
                let _ = by.expr.visit(&mut names);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<LinkError> {
        let mut names = Names::of(select);
        if names.all.is_empty() {
            return ControlFlow::Continue(());
        }
        for item in &mut select.projection {
            if let SelectItem::UnnamedExpr(expr) = item
                && let Some(function) = names.called(expr)
            {
                let alias = Ident::with_quote('"', function);
                *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
            }
        }
        let _ = select.visit(&mut names);
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<LinkError> {
        match derived(factor) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

/// The name of the function `factor` calls, if it is one of these.
fn function_of(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table { name, args: Some(_), with_ordinality: false, .. } => {
            let [name] = &name.0[..] else { return None };
            let name = name.as_ident()?.value.to_ascii_lowercase();
            ["range", "generate_series", "unnest"].contains(&&*name).then_some(name)
        }
        TableFactor::UNNEST { array_exprs, with_offset: false, with_ordinality: false, .. }
            if array_exprs.len() == 1 =>
        {
            Some("unnest".to_owned())
        }
        _ => None,
    }
}

fn derived(factor: &mut TableFactor) -> Result<(), LinkError> {
    let Some(function) = function_of(factor) else { return Ok(()) };
    let (args, alias, sampled) = match factor {
        TableFactor::Table { args, alias, sample, .. } => {
            let args = args.take().map(|TableFunctionArgs { args, .. }| args).unwrap_or_default();
            (args, alias.take(), sample.take())
        }
        TableFactor::UNNEST { array_exprs, alias, .. } => {
            let args = std::mem::take(array_exprs).into_iter();
            (args.map(|arg| FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))).collect(), alias.take(), None)
        }
        _ => return Ok(()),
    };
    let alias = alias.unwrap_or_else(|| TableAlias {
        explicit: true,
        name: Ident::with_quote('"', &*function),
        columns: Vec::new(),
        at: None,
    });
    let of = if function == "unnest" {
        call(&function, args)
    } else {
        call("unnest", vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(call(&function, args)))])
    };
    let Statement::Statement(made) = statements("SELECT 1", Dialect::Generic)?.remove(0) else {
        unreachable!("it is a query")
    };
    let ast::Statement::Query(mut subquery) = *made else { unreachable!("it is a query") };
    if let SetExpr::Select(select) = &mut *subquery.body {
        select.projection = vec![SelectItem::ExprWithAlias { expr: of, alias: alias.name.clone() }];
    }
    *factor = TableFactor::Derived { lateral: false, subquery, alias: Some(alias), sample: sampled };
    Ok(())
}

pub fn call(name: &str, args: Vec<FunctionArg>) -> Expr {
    let args = FunctionArgumentList { duplicate_treatment: None, args, clauses: Vec::new() };
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(args),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

/// A function in a FROM, whose column is called `alias`.
#[derive(Clone)]
struct Called {
    alias: Ident,
    function: String,
}

/// Puts the name of the column in place of that of the function.
struct Names {
    all: Vec<Called>,
    /// The one, if the FROM holds nothing else: a bare name is of it.
    sole: Option<Called>,
    depth: usize,
}

impl Names {
    fn of(select: &Select) -> Self {
        let factors = select
            .from
            .iter()
            .flat_map(|from| std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation)));
        let count = factors.clone().count();
        let called = factors.filter_map(|factor| {
            let function = function_of(factor)?;
            let (TableFactor::Table { alias, .. } | TableFactor::UNNEST { alias, .. }) = factor else { return None };
            let alias = alias.as_ref().filter(|alias| alias.columns.is_empty())?.name.clone();
            (normal(&alias) != function).then_some(Called { alias, function })
        });
        let all: Vec<Called> = called.collect();
        let sole = all.first().filter(|_| count == 1).cloned();
        Self { all, sole, depth: 0 }
    }

    /// The column `expr` is, if it is one that is called as its function is.
    fn column(&self, expr: &Expr) -> Option<&Called> {
        match expr {
            Expr::Identifier(name) if self.depth == 0 => {
                self.sole.as_ref().filter(|called| called.function == normal(name))
            }
            Expr::CompoundIdentifier(parts) => {
                let [table, name] = &parts[..] else { return None };
                let is = |called: &&Called| normal(&called.alias) == normal(table) && called.function == normal(name);
                self.all.iter().find(is)
            }
            _ => None,
        }
    }

    fn called(&self, expr: &Expr) -> Option<&str> {
        self.column(expr).map(|called| &*called.function)
    }
}

impl VisitorMut for Names {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Some(Called { alias, .. }) = self.column(expr) {
            *expr = Expr::CompoundIdentifier(vec![alias.clone(), alias.clone()]);
        }
        ControlFlow::Continue(())
    }
}
