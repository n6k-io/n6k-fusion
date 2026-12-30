//! Columns by the names DuckDB finds them by, whatever their case, and gives them as they were first spelled. DataFusion
//! takes one without quotes for lower case.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, AssignmentTarget, ExcludeSelectItem, Expr, Ident, JoinConstraint, ObjectName, ObjectNamePart, Query, Select,
    SelectItem, SetExpr, TableFactor, VisitMut, VisitorMut,
};

use crate::syntax::alias_of;
use crate::using::{constraint, normal};

/// What the outermost SELECT calls its columns, where it says: those before a `*`, and those after the last.
#[derive(Default)]
pub struct Labels {
    first: Vec<Option<String>>,
    last: Vec<Option<String>>,
}

impl Labels {
    fn of(statement: &ast::Statement) -> Self {
        let ast::Statement::Query(query) = statement else { return Self::default() };
        let mut body = &*query.body;
        let select = loop {
            body = match body {
                SetExpr::Select(select) => break select,
                SetExpr::Query(query) => &query.body,
                SetExpr::SetOperation { left, .. } => left,
                _ => return Self::default(),
            }
        };
        let label = |item: &SelectItem| match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
            _ => None,
        };
        let is_all = |item: &SelectItem| matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..));
        let items = &select.projection;
        match (items.iter().position(is_all), items.iter().rposition(is_all)) {
            (Some(first), Some(last)) => Self {
                first: items[..first].iter().map(label).collect(),
                last: items[last + 1..].iter().map(label).collect(),
            },
            _ => Self { first: items.iter().map(label).collect(), last: Vec::new() },
        }
    }

    pub fn restore(&self, mut names: Vec<String>) -> Vec<String> {
        let after = names.len().saturating_sub(self.last.len());
        let labels = self.first.iter().enumerate().chain(self.last.iter().enumerate().map(|(at, of)| (after + at, of)));
        for (at, label) in labels {
            if let (Some(label), Some(name)) = (label, names.get_mut(at)) {
                name.clone_from(label);
            }
        }
        names
    }
}

/// How each column that `statement` names is spelled, by its name in lower case.
#[derive(Default)]
struct Declared {
    /// Those of tables, and those in quotes: they are planned as they are.
    exact: BTreeMap<String, BTreeSet<String>>,
    loose: HashMap<String, String>,
    tables: HashSet<String>,
    lambdas: HashSet<String>,
}

impl Declared {
    fn exactly(&mut self, name: &str) {
        self.exact.entry(name.to_ascii_lowercase()).or_default().insert(name.to_owned());
    }

    fn name(&mut self, name: &Ident) {
        if name.quote_style.is_some() {
            self.exactly(&name.value);
        } else {
            self.loose.entry(normal(name)).or_insert_with(|| name.value.clone());
        }
    }

    /// None of those that two are told apart by.
    fn spellings(self) -> Spelled {
        let Self { exact, mut loose, tables, lambdas } = self;
        for (name, mut spellings) in exact {
            match (spellings.pop_first(), spellings.is_empty()) {
                (Some(only), true) => drop(loose.insert(name, only)),
                _ => drop(loose.remove(&name)),
            }
        }
        loose.retain(|name, _| !lambdas.contains(name));
        Spelled { names: loose, tables }
    }
}

impl VisitorMut for Declared {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let ctes = query.with.iter().flat_map(|with| &with.cte_tables);
        ctes.flat_map(|cte| &cte.alias.columns).for_each(|column| self.name(&column.name));
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                self.name(alias);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        if let TableFactor::Table { name, .. } = factor {
            self.tables.extend(name.0.last().and_then(ObjectNamePart::as_ident).map(normal));
        }
        if let Some(alias) = alias_of(factor) {
            self.tables.insert(normal(&alias.name));
            alias.columns.iter().for_each(|column| self.name(&column.name));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Lambda(lambda) = expr {
            self.lambdas.extend(lambda.params.iter().map(|param| normal(&param.name)));
        }
        ControlFlow::Continue(())
    }
}

struct Spelled {
    names: HashMap<String, String>,
    tables: HashSet<String>,
}

impl Spelled {
    fn ident(&self, of: &mut Ident) {
        if let Some(spelled) = self.names.get(&of.value.to_ascii_lowercase())
            && (of.value != *spelled || normal(of) != *spelled)
        {
            *of = Ident { value: spelled.clone(), quote_style: Some('"'), span: of.span };
        }
    }

    fn column(&self, of: &mut ObjectName) {
        if let Some(ObjectNamePart::Identifier(name)) = of.0.last_mut() {
            self.ident(name);
        }
    }
}

impl VisitorMut for Spelled {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(name) => self.ident(name),
            // After its table, or itself before its fields.
            Expr::CompoundIdentifier(parts) => {
                let table = parts[..parts.len() - 1].iter().rposition(|part| self.tables.contains(&normal(part)));
                self.ident(&mut parts[table.map_or(0, |at| at + 1)]);
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let ctes = query.with.iter_mut().flat_map(|with| &mut with.cte_tables);
        ctes.flat_map(|cte| &mut cte.alias.columns).for_each(|column| self.ident(&mut column.name));
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        for item in &mut select.projection {
            match item {
                SelectItem::ExprWithAlias { alias, .. } => self.ident(alias),
                SelectItem::Wildcard(all) | SelectItem::QualifiedWildcard(_, all) => {
                    match &mut all.opt_exclude {
                        Some(ExcludeSelectItem::Single(name)) => self.column(name),
                        Some(ExcludeSelectItem::Multiple(names)) => names.iter_mut().for_each(|name| self.column(name)),
                        None => {}
                    }
                    let replaced = all.opt_replace.iter_mut().flat_map(|replace| &mut replace.items);
                    replaced.for_each(|item| self.ident(&mut item.column_name));
                }
                _ => {}
            }
        }
        for from in &mut select.from {
            self.keys(&mut from.joins);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        if let TableFactor::NestedJoin { table_with_joins, .. } = factor {
            self.keys(&mut table_with_joins.joins);
        }
        if let Some(alias) = alias_of(factor) {
            alias.columns.iter_mut().for_each(|column| self.ident(&mut column.name));
        }
        ControlFlow::Continue(())
    }
}

impl Spelled {
    fn keys(&self, joins: &mut [ast::Join]) {
        for join in joins {
            if let Some(JoinConstraint::Using(keys)) = constraint(&mut join.join_operator) {
                keys.iter_mut().for_each(|key| self.column(key));
            }
        }
    }
}

/// Spells each column that `statement` names as it is where it comes from. `columns` are those of the tables it names.
/// A name that comes from two places, each with its own spelling, is left as it is.
pub fn settle<'a>(statement: &mut Statement, columns: impl Iterator<Item = &'a str>) -> Labels {
    let Statement::Statement(statement) = statement else { return Labels::default() };
    let labels = Labels::of(statement);
    let mut declared = Declared::default();
    columns.for_each(|column| declared.exactly(column));
    let _ = statement.visit(&mut declared);
    let mut spelled = declared.spellings();
    let _ = statement.visit(&mut spelled);
    match &mut **statement {
        ast::Statement::Insert(insert) => insert.columns.iter_mut().for_each(|column| spelled.column(column)),
        ast::Statement::Update(update) => {
            for set in &mut update.assignments {
                match &mut set.target {
                    AssignmentTarget::ColumnName(column) => spelled.column(column),
                    AssignmentTarget::Tuple(columns) => columns.iter_mut().for_each(|column| spelled.column(column)),
                }
            }
        }
        _ => {}
    }
    labels
}
