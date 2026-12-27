//! `JOIN … USING`, written with ON: DataFusion takes a bare key for its left side's, whichever join it is, and `*` for
//! that of the side whose name sorts first.

use std::ops::ControlFlow;

use datafusion::common::{Column, TableReference};
use datafusion::execution::SessionState;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, GroupByExpr,
    Ident, JoinConstraint, JoinOperator, ObjectName, OrderByKind, Query, Select, SelectItem, SetExpr, TableAlias,
    TableFactor, TableWithJoins, VisitMut, VisitorMut, WildcardAdditionalOptions, With,
};
use futures::FutureExt;
use n6k_fusion_crossing::error::LinkError;

use crate::plan::failed;

/// `state` has the tables that `statement` names.
pub fn rewrite(statement: &mut Statement, state: &SessionState) -> Result<(), LinkError> {
    let Statement::Statement(inner) = statement else { return Ok(()) };
    match inner.visit(&mut Rewriter { state, queries: Vec::new(), named: 0 }) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

fn refused(what: &str) -> LinkError {
    LinkError::not_implemented(format!("n6k-fusion does not serve {what}"))
}

/// The name `ident` is planned as.
pub fn normal(ident: &Ident) -> String {
    if ident.quote_style.is_some() { ident.value.clone() } else { ident.value.to_ascii_lowercase() }
}

/// A column that `*` gives.
#[derive(Clone)]
struct Shown {
    name: String,
    expr: Expr,
    is_key: bool,
}

type Scope = Vec<Shown>;

struct Within {
    /// Its CTEs that may be read where it is now.
    with: Option<With>,
    /// Of its SELECT, if that has a USING.
    scope: Option<Scope>,
}

struct Rewriter<'a> {
    state: &'a SessionState,
    /// Those it is within, from the outermost.
    queries: Vec<Within>,
    named: usize,
}

fn constraint(of: &mut JoinOperator) -> Option<&mut JoinConstraint> {
    use JoinOperator::*;
    match of {
        Join(on) | Inner(on) | Left(on) | LeftOuter(on) | Right(on) | RightOuter(on) | FullOuter(on)
        | CrossJoin(on) | Semi(on) | LeftSemi(on) | RightSemi(on) | Anti(on) | LeftAnti(on) | RightAnti(on)
        | StraightJoin(on) => Some(on),
        AsOf { constraint, .. } => Some(constraint),
        _ => None,
    }
}

fn has_using(of: &mut TableWithJoins) -> bool {
    let nested = |factor: &mut TableFactor| match factor {
        TableFactor::NestedJoin { table_with_joins, .. } => has_using(table_with_joins),
        _ => false,
    };
    nested(&mut of.relation)
        || of.joins.iter_mut().any(|join| {
            nested(&mut join.relation)
                || matches!(
                    constraint(&mut join.join_operator),
                    Some(JoinConstraint::Using(_) | JoinConstraint::Natural)
                )
        })
}

fn column(of: &Column) -> Expr {
    let parts = match &of.relation {
        None => Vec::new(),
        Some(TableReference::Bare { table }) => vec![table],
        Some(TableReference::Partial { schema, table }) => vec![schema, table],
        Some(TableReference::Full { catalog, schema, table }) => vec![catalog, schema, table],
    };
    let mut parts: Vec<Ident> = parts.into_iter().map(|part| Ident::with_quote('"', &**part)).collect();
    parts.push(Ident::with_quote('"', &of.name));
    Expr::CompoundIdentifier(parts)
}

fn coalesce(left: Expr, right: Expr) -> Expr {
    let args = [left, right].map(|of| FunctionArg::Unnamed(FunctionArgExpr::Expr(of))).to_vec();
    let args = FunctionArgumentList { duplicate_treatment: None, args, clauses: Vec::new() };
    Expr::Function(ast::Function {
        name: ObjectName::from(vec![Ident::new("coalesce")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(args),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

/// The one of `scope` that is `name`.
fn the_one<'a>(scope: &'a [Shown], name: &str) -> Result<&'a Shown, LinkError> {
    let mut found = scope.iter().filter(|shown| shown.name == name);
    match (found.next(), found.next()) {
        (Some(shown), None) => Ok(shown),
        (None, _) => Err(LinkError::invalid_input(format!("a side of the join has no column {name:?} for its USING"))),
        _ => Err(ambiguous(name)),
    }
}

fn ambiguous(name: &str) -> LinkError {
    LinkError::invalid_input(format!("the column {name:?} is ambiguous: name its table"))
}

/// Puts in place of each bare key what it is in `scope`. A query within has its own.
struct Keys<'a> {
    scope: &'a [Shown],
    depth: usize,
}

impl VisitorMut for Keys<'_> {
    type Break = LinkError;

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<LinkError> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<LinkError> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<LinkError> {
        let Expr::Identifier(ident) = expr else { return ControlFlow::Continue(()) };
        let name = normal(ident);
        if self.depth == 0 && self.scope.iter().any(|shown| shown.is_key && shown.name == name) {
            match the_one(self.scope, &name) {
                Ok(shown) => *expr = shown.expr.clone(),
                Err(error) => return ControlFlow::Break(error),
            }
        }
        ControlFlow::Continue(())
    }
}

fn keyed(of: &mut impl VisitMut, scope: &[Shown]) -> Result<(), LinkError> {
    match of.visit(&mut Keys { scope, depth: 0 }) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

fn is_plain(of: &WildcardAdditionalOptions) -> bool {
    *of == WildcardAdditionalOptions { wildcard_token: of.wildcard_token.clone(), ..Default::default() }
}

/// What `item` is called, if it is a column or has an alias.
pub fn called(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::UnnamedExpr(Expr::Identifier(ident)) => Some(normal(ident)),
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => parts.last().map(normal),
        SelectItem::ExprWithAlias { alias, .. } => Some(normal(alias)),
        _ => None,
    }
}

impl Rewriter<'_> {
    /// The columns of `factor`, planned where it stands.
    fn columns(&mut self, factor: &mut TableFactor) -> Result<Scope, LinkError> {
        match factor {
            TableFactor::Derived { lateral: true, .. } | TableFactor::Function { lateral: true, .. } => {
                return Err(refused("a LATERAL beside a USING"));
            }
            TableFactor::Derived { alias: alias @ None, .. } => {
                self.named += 1;
                let name = Ident::with_quote('"', format!("n6k side {}", self.named));
                *alias = Some(TableAlias { explicit: true, name, columns: Vec::new(), at: None });
            }
            _ => {}
        }
        let all = SelectItem::Wildcard(WildcardAdditionalOptions::default());
        let from = TableWithJoins { relation: factor.clone(), joins: Vec::new() };
        let mut query = query(SetExpr::Select(Box::new(select(all, from))), None);
        for within in self.queries.iter().rev() {
            if let Some(with) = within.with.as_ref().filter(|with| !with.cte_tables.is_empty()) {
                query = self::query(SetExpr::Query(Box::new(query)), Some(with.clone()));
            }
        }
        let statement = Statement::Statement(Box::new(ast::Statement::Query(Box::new(query))));
        // Its tables are held in memory: there is nothing to wait for.
        let planned = self.state.statement_to_plan(statement).now_or_never();
        let planned = planned.ok_or_else(|| LinkError::invalid_input("a table of this statement is not there yet"))?;
        let columns = planned.map_err(failed)?.schema().columns();
        let shown = |of: &Column| Shown { name: of.name.clone(), expr: column(of), is_key: false };
        Ok(columns.iter().map(shown).collect())
    }

    fn factor(&mut self, factor: &mut TableFactor) -> Result<Scope, LinkError> {
        match factor {
            TableFactor::NestedJoin { table_with_joins, alias: None } => self.joined(table_with_joins),
            TableFactor::NestedJoin { table_with_joins, .. } => match has_using(table_with_joins) {
                true => Err(refused("an alias of a join with a USING")),
                false => self.columns(factor),
            },
            other => self.columns(other),
        }
    }

    fn joined(&mut self, of: &mut TableWithJoins) -> Result<Scope, LinkError> {
        let mut left = self.factor(&mut of.relation)?;
        for join in &mut of.joins {
            let mut right = self.factor(&mut join.relation)?;
            let operator = &mut join.join_operator;
            let is_asof = matches!(operator, JoinOperator::AsOf { .. });
            let of = operator.clone();
            match constraint(operator) {
                Some(JoinConstraint::Natural) => return Err(refused("a NATURAL JOIN: name its columns with USING")),
                Some(JoinConstraint::Using(_)) if is_asof => return Err(refused("an ASOF JOIN")),
                Some(on @ JoinConstraint::Using(_)) => {
                    let JoinConstraint::Using(keys) = std::mem::replace(on, JoinConstraint::None) else {
                        unreachable!("matched above")
                    };
                    let mut all: Option<Expr> = None;
                    for key in keys {
                        let [ast::ObjectNamePart::Identifier(key)] = &key.0[..] else {
                            return Err(LinkError::invalid_input("a USING takes the names of columns alone"));
                        };
                        let name = normal(key);
                        let (own, other) = (the_one(&left, &name)?.expr.clone(), the_one(&right, &name)?.expr.clone());
                        let same = binary(own.clone(), BinaryOperator::Eq, other.clone());
                        all = Some(match all {
                            Some(before) => binary(before, BinaryOperator::And, same),
                            None => same,
                        });
                        let merged = match of {
                            JoinOperator::Right(_) | JoinOperator::RightOuter(_) => other,
                            JoinOperator::FullOuter(_) => coalesce(own, other),
                            _ => own,
                        };
                        if !is_one_sided(&of) {
                            right.retain(|shown| shown.name != name);
                            for shown in left.iter_mut().filter(|shown| shown.name == name) {
                                (shown.expr, shown.is_key) = (merged.clone(), true);
                            }
                        }
                    }
                    *on = all.map_or(JoinConstraint::None, JoinConstraint::On);
                }
                Some(JoinConstraint::On(on)) => keyed(on, &[&left[..], &right].concat())?,
                Some(JoinConstraint::None) | None => {}
            }
            match of {
                JoinOperator::LeftSemi(_) | JoinOperator::LeftAnti(_) => {}
                JoinOperator::RightSemi(_) | JoinOperator::RightAnti(_) => left = right,
                _ => left.extend(right),
            }
        }
        Ok(left)
    }

    fn select(&mut self, select: &mut Select) -> Result<Option<Scope>, LinkError> {
        if !select.from.iter_mut().any(has_using) {
            return Ok(None);
        }
        let mut scope = Scope::new();
        for from in &mut select.from {
            scope.extend(self.joined(from)?);
        }
        let mut projection = Vec::new();
        for mut item in std::mem::take(&mut select.projection) {
            match &item {
                SelectItem::Wildcard(options) if is_plain(options) => {
                    projection.extend(scope.iter().map(|shown| named(shown.expr.clone(), &shown.name)));
                    continue;
                }
                SelectItem::Wildcard(_) => return Err(refused("a * with more to it beside a USING")),
                _ => {}
            }
            let name = called(&item);
            keyed(&mut item, &scope)?;
            projection.push(match (item, name) {
                (SelectItem::UnnamedExpr(expr), Some(name)) => named(expr, &name),
                (item, _) => item,
            });
        }
        select.projection = projection;
        keyed(&mut select.distinct, &scope)?;
        keyed(&mut select.selection, &scope)?;
        keyed(&mut select.group_by, &scope)?;
        keyed(&mut select.having, &scope)?;
        keyed(&mut select.named_window, &scope)?;
        keyed(&mut select.qualify, &scope)?;
        Ok(Some(scope))
    }

    fn within(&mut self) -> &mut Within {
        self.queries.last_mut().expect("a SELECT is of a query")
    }

    fn ctes(&mut self, with: Option<With>) -> ControlFlow<LinkError> {
        let Some(with) = with else { return ControlFlow::Continue(()) };
        self.within().with = Some(With { cte_tables: Vec::new(), ..with.clone() });
        for mut cte in with.cte_tables {
            cte.query.visit(self)?;
            self.within().with.as_mut().expect("just put there").cte_tables.push(cte);
        }
        ControlFlow::Continue(())
    }
}

/// Whether it gives the columns of one side alone.
fn is_one_sided(of: &JoinOperator) -> bool {
    use JoinOperator::{LeftAnti, LeftSemi, RightAnti, RightSemi};
    matches!(of, LeftSemi(_) | LeftAnti(_) | RightSemi(_) | RightAnti(_))
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp { left: Box::new(left), op, right: Box::new(right) }
}

/// `expr`, called `name`, which a column has of itself.
fn named(expr: Expr, name: &str) -> SelectItem {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => SelectItem::UnnamedExpr(expr),
        expr => SelectItem::ExprWithAlias { expr, alias: Ident::with_quote('"', name) },
    }
}

fn query(body: SetExpr, with: Option<With>) -> Query {
    Query {
        with,
        body: Box::new(body),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

fn select(item: SelectItem, from: TableWithJoins) -> Select {
    Select {
        select_token: AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: vec![item],
        exclude: None,
        into: None,
        from: vec![from],
        lateral_views: Vec::new(),
        prewhere: None,
        selection: None,
        connect_by: Vec::new(),
        group_by: GroupByExpr::Expressions(Vec::new(), Vec::new()),
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: ast::SelectFlavor::Standard,
    }
}

impl VisitorMut for Rewriter<'_> {
    type Break = LinkError;

    /// Its CTEs are taken off it, to be read by what comes after each, and put back once it is done.
    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<LinkError> {
        self.queries.push(Within { with: None, scope: None });
        self.ctes(query.with.take())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<LinkError> {
        let Within { with, scope } = self.queries.pop().expect("pushed before it");
        query.with = with;
        let (Some(scope), SetExpr::Select(select), Some(order_by)) = (scope, &*query.body, &mut query.order_by) else {
            return ControlFlow::Continue(());
        };
        // It takes the name of what is selected before that of a key.
        let selected: Vec<String> = select.projection.iter().filter_map(called).collect();
        let keys: Scope = scope
            .into_iter()
            .map(|shown| Shown { is_key: shown.is_key && !selected.contains(&shown.name), ..shown })
            .collect();
        if let OrderByKind::Expressions(all) = &mut order_by.kind
            && let Err(error) = keyed(all, &keys)
        {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<LinkError> {
        match self.select(select) {
            Ok(scope) => {
                self.within().scope = scope;
                ControlFlow::Continue(())
            }
            Err(error) => ControlFlow::Break(error),
        }
    }
}
