//! What may fail on a row. Its error could tell of one a grant hides, so it is to run on none that is.

use super::{Expr, Is, Node, Relation};
use crate::functions;
use crate::types::{Float, Type};

impl Expr {
    /// Unless everything in it is known not to fail on any row.
    pub fn can_fail(&self) -> bool {
        let fails = match &self.is {
            Is::CastAtSource(_) => self.of != Type::Text,
            // Its text may not be one of that type.
            Is::AsAtSource { .. } => true,
            // The nearest float there is.
            Is::Cast(from) => {
                let nearest = matches!(from.of, Type::Int(_)) && self.of == Type::Float(Float::F64);
                !nearest && self.of != Type::Text && !from.of.widens_to(&self.of)
            }
            // A pattern that ends in an escape fails on the rows that match up to it. A constant one has been read.
            Is::Like { pattern, plain, .. } => !plain && !matches!(pattern.is, Is::Constant(_) | Is::Null),
            Is::Call { name, args } => {
                let types: Vec<Type> = args.iter().map(|arg| arg.of.clone()).collect();
                !functions::listed(name, &types).is_some_and(|function| function.leakproof)
            }
            // It may have more than one row.
            Is::Scalar(_) => true,
            Is::Exists(of) | Is::Within { among: of, .. } => of.can_fail(),
            Is::Column(_)
            | Is::Outer { .. }
            | Is::Null
            | Is::Constant(_)
            | Is::Compare(..)
            | Is::And(_)
            | Is::Or(_)
            | Is::Not(_)
            | Is::IsNull(_)
            | Is::In { .. }
            | Is::Coalesce(_)
            | Is::Case { .. }
            // These run on the rows a condition has kept.
            | Is::Aggregate(_)
            | Is::Window(_) => false,
        };
        fails || self.parts().into_iter().any(Self::can_fail)
    }

    /// Whether it reads the input's column `at`.
    pub fn reads(&self, at: usize) -> bool {
        self.reads_from(at, 0)
    }

    fn reads_from(&self, at: usize, steps: usize) -> bool {
        let own = match self.is {
            Is::Column(own) => steps == 0 && own == at,
            Is::Outer { steps: out, at: own } => out == steps && own == at,
            _ => false,
        };
        let within = |of: &Relation| of.any(&|expr| expr.reads_from(at, steps + 1));
        own || self.subquery().is_some_and(within) || self.parts().iter().any(|part| part.reads_from(at, steps))
    }
}

impl Relation {
    /// Whether any expression of it can fail; not whether reading a table can.
    pub fn can_fail(&self) -> bool {
        self.any(&Expr::can_fail)
    }

    /// Whether `is` any of its expressions, or of those of the relations below it. It is for `is` to look into one.
    fn any(&self, is: &dyn Fn(&Expr) -> bool) -> bool {
        let below = |of: &Relation| of.any(is);
        match &self.node {
            Node::Table { .. } | Node::Cte(_) => false,
            Node::Values(rows) => rows.iter().flatten().any(is),
            Node::Project { input, exprs } => exprs.iter().any(is) || below(input),
            Node::Filter { input, condition } | Node::Granted { input, condition } => is(condition) || below(input),
            Node::Fetch { input, .. } => below(input),
            Node::Sort { input, keys } => keys.iter().any(|key| is(&key.expr)) || below(input),
            Node::Aggregate { input, keys, measures } => keys.iter().chain(measures).any(is) || below(input),
            Node::Join { left, right, on, .. } => on.iter().any(is) || below(left) || below(right),
            Node::Set { inputs, .. } => inputs.iter().any(below),
            Node::With { definition, body, .. } => below(definition) || below(body),
        }
    }

    /// Each table it reads, wherever it does, as `(schema, table)`.
    pub fn tables(&self) -> Vec<(&str, &str)> {
        let mut found = Vec::new();
        self.each_table(&mut found);
        found
    }

    fn each_table<'a>(&'a self, found: &mut Vec<(&'a str, &'a str)>) {
        fn of_expr<'a>(expr: &'a Expr, found: &mut Vec<(&'a str, &'a str)>) {
            if let Some(relation) = expr.subquery() {
                relation.each_table(found);
            }
            expr.parts().into_iter().for_each(|part| of_expr(part, found));
        }
        match &self.node {
            Node::Table { schema, name, .. } => found.push((schema, name)),
            Node::Cte(_) => {}
            Node::Values(rows) => rows.iter().flatten().for_each(|expr| of_expr(expr, found)),
            Node::Project { input, exprs } => {
                exprs.iter().for_each(|expr| of_expr(expr, found));
                input.each_table(found);
            }
            Node::Filter { input, condition } | Node::Granted { input, condition } => {
                of_expr(condition, found);
                input.each_table(found);
            }
            Node::Fetch { input, .. } => input.each_table(found),
            Node::Sort { input, keys } => {
                keys.iter().for_each(|key| of_expr(&key.expr, found));
                input.each_table(found);
            }
            Node::Aggregate { input, keys, measures } => {
                keys.iter().chain(measures).for_each(|expr| of_expr(expr, found));
                input.each_table(found);
            }
            Node::Join { left, right, on, .. } => {
                on.iter().for_each(|expr| of_expr(expr, found));
                left.each_table(found);
                right.each_table(found);
            }
            Node::Set { inputs, .. } => inputs.iter().for_each(|input| input.each_table(found)),
            Node::With { definition, body, .. } => {
                definition.each_table(found);
                body.each_table(found);
            }
        }
    }
}
