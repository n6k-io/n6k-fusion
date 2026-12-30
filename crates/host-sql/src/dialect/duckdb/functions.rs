//! Which functions there are.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::LazyLock;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Expr, Visit, Visitor};
use n6k_fusion_serving::error::LinkError;

static KNOWN: LazyLock<HashSet<&str>> = LazyLock::new(|| include_str!("duckdb_functions.txt").lines().collect());

struct Unknown;

impl Visitor for Unknown {
    type Break = String;

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<String> {
        let Expr::Function(call) = expr else { return ControlFlow::Continue(()) };
        let Some(name) = call.name.0.last().and_then(|part| part.as_ident()) else { return ControlFlow::Continue(()) };
        let name = name.value.to_lowercase();
        if KNOWN.contains(&*name) { ControlFlow::Continue(()) } else { ControlFlow::Break(name) }
    }
}

/// An error if `statement` calls one that DuckDB does not have. It is to be as the client wrote it: what it is
/// rewritten to calls DataFusion's.
pub fn ensure_known(statement: &Statement) -> Result<(), LinkError> {
    let Statement::Statement(statement) = statement else { return Ok(()) };
    match statement.visit(&mut Unknown) {
        ControlFlow::Break(name) => Err(LinkError::invalid_input(format!("Function with name {name} does not exist!"))),
        ControlFlow::Continue(()) => Ok(()),
    }
}
