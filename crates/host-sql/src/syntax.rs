//! What DuckDB reads and the parser does not: `mark` puts it in the tokens as something the parser reads, and `settle`
//! has that be, in what is parsed, what the rest of this crate takes for it.
//!
//! - `POSITIONAL JOIN` is `OUTER APPLY`.
//! - A join of `ASOF` is that join, and `GLOBAL`.
//! - A sample is a `POSITIONAL JOIN`, in a nested join, of what is sampled with a table function that is a constant: its
//!   `extension::Sample`.
//! - A `WITH … AS MATERIALIZED` says so.
//! - A `FILTER (…)` has its `WHERE`. After a table it is an alias, whose column is then a `WHERE` of the type it is called.

use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, Cte, CteAsMaterialized, DataType, Distinct, Expr, Ident, Join, JoinConstraint, JoinOperator, ObjectName,
    OrderBy, OrderByExpr, OrderByKind, OrderByOptions, Query, Select, SelectItem, SetExpr, TableAlias, TableFactor,
    TableSample, TableSampleKind, TableWithJoins, Value, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan};
use n6k_fusion_protocol::extension;
use n6k_fusion_serving::error::LinkError;

use crate::plan::is_said;
use crate::using::normal;

const SAMPLED: &str = "n6k sampled";
const MATERIALIZED: &str = "n6k materialized";

fn refused(what: &str) -> LinkError {
    LinkError::not_implemented(format!("n6k-fusion does not serve {what}"))
}

fn is_word(token: Option<&Token>, words: &[&str]) -> bool {
    token.is_some_and(|token| words.iter().any(|word| is_said(std::slice::from_ref(token), &[word], &[])))
}

/// Of the tokens of one statement, what is put in place of some.
struct Edit {
    from: usize,
    to: usize,
    put: Vec<Token>,
}

/// `tokens` with what the parser does not read marked. `within` are those of one statement, but for its spaces.
pub fn mark(tokens: &mut Vec<TokenWithSpan>) -> Result<(), LinkError> {
    let read: Vec<usize> = (0..tokens.len()).filter(|&at| !matches!(tokens[at].token, Token::Whitespace(_))).collect();
    let mut edits = Vec::new();
    for places in read.split(|&at| tokens[at].token == Token::SemiColon) {
        let said: Vec<Token> = places.iter().map(|&at| tokens[at].token.clone()).collect();
        edits.extend(marks(&said)?.into_iter().map(|edit| {
            let place = |at: usize| places.get(at).copied().unwrap_or_else(|| places.last().map_or(0, |last| last + 1));
            Edit { from: place(edit.from), to: place(edit.to), put: edit.put }
        }));
    }
    edits.sort_by_key(|edit| edit.from);
    for Edit { from, to, put } in edits.into_iter().rev() {
        let span = tokens[from.min(tokens.len() - 1)].span;
        tokens.splice(from..to, put.into_iter().map(|token| TokenWithSpan { token, span }));
    }
    Ok(())
}

fn marks(said: &[Token]) -> Result<Vec<Edit>, LinkError> {
    let keyword = Token::make_keyword;
    let mut edits = Vec::new();
    let mut at = 0;
    while at < said.len() {
        let rest = &said[at..];
        // After an AS, one is a name.
        let is_name = at > 0 && is_word(said.get(at - 1), &["AS"]);
        if is_said(rest, &["OUTER", "APPLY"], &[]) {
            return Err(refused("OUTER APPLY"));
        }
        if is_word(rest.first(), &["GLOBAL"]) && is_join(&rest[1..]) {
            return Err(refused("a GLOBAL JOIN"));
        }
        if is_said(rest, &["POSITIONAL", "JOIN"], &[]) && !is_name {
            edits.push(Edit { from: at, to: at + 2, put: vec![keyword("OUTER"), keyword("APPLY")] });
        } else if is_word(rest.first(), &["ASOF"]) && is_join(&rest[1..]) && !is_name && follows_a_table(&said[..at]) {
            edits.push(Edit { from: at, to: at + 1, put: vec![keyword("GLOBAL")] });
        } else if is_word(rest.first(), &["TABLESAMPLE"]) {
            let (sample, length) = sample_of(&rest[1..])?;
            let put = [vec![keyword("TABLESAMPLE"), Token::LParen], vec![constant(&sample)?, Token::RParen]].concat();
            edits.push(Edit { from: at, to: at + 1 + length, put });
        } else if is_said(rest, &["USING", "SAMPLE"], &[]) {
            let (sample, length) = sample_of(&rest[2..])?;
            edits.push(Edit { from: at, to: at + 2 + length, put: Vec::new() });
            let from = from_of(&said[..at]).ok_or_else(|| refused("a USING SAMPLE without a FROM"))?;
            let put = vec![
                Token::make_word(SAMPLED, Some('"')),
                keyword("TABLESAMPLE"),
                Token::LParen,
                constant(&sample)?,
                Token::RParen,
                Token::Comma,
            ];
            edits.push(Edit { from: from + 1, to: from + 1, put });
        } else if is_said(rest, &["FILTER"], &[])
            && rest.get(1) == Some(&Token::LParen)
            && at > 0
            && said[at - 1] == Token::RParen
            && let Some((replaced, put)) = condition_of(&rest[2..])
        {
            edits.push(Edit { from: at + 2, to: at + 2 + replaced, put });
        } else if is_name {
            let is_not = is_word(rest.first(), &["NOT"]);
            let named = usize::from(is_not);
            if is_word(rest.get(named), &["MATERIALIZED"]) && rest.get(named + 1) == Some(&Token::LParen) {
                edits.push(Edit { from: at, to: at + named + 1, put: Vec::new() });
                if !is_not {
                    let within = at + named + 2;
                    let own =
                        [Token::make_word(MATERIALIZED, Some('"')), keyword("AS"), Token::LParen, keyword("SELECT")];
                    let own = own.into_iter().chain([Token::Number("1".to_owned(), false), Token::RParen]);
                    let (place, put) = match is_word(said.get(within), &["WITH"]) {
                        true => {
                            let place = within + 1 + usize::from(is_word(said.get(within + 1), &["RECURSIVE"]));
                            (place, own.chain([Token::Comma]).collect())
                        }
                        false => (within, [keyword("WITH")].into_iter().chain(own).collect()),
                    };
                    edits.push(Edit { from: place, to: place, put });
                }
            }
        }
        at += 1;
    }
    Ok(edits)
}

fn is_join(rest: &[Token]) -> bool {
    let kinds = ["INNER", "LEFT", "RIGHT", "FULL", "SEMI", "ANTI", "OUTER"];
    let skipped = rest.iter().take_while(|token| is_word(Some(token), &kinds)).count();
    is_word(rest.get(skipped), &["JOIN"])
}

/// Whether a table has been named by the end of `said`, so that what comes next may be no table.
fn follows_a_table(said: &[Token]) -> bool {
    match said.last() {
        Some(Token::Word(_)) => !is_word(said.last(), &["FROM", "JOIN"]),
        Some(token) => matches!(token, Token::RParen | Token::SingleQuotedString(_)),
        None => false,
    }
}

/// What a `FILTER (` without a WHERE is given after it, and how many tokens that replaces, if it may be an aggregate's.
/// `rest` is what is after it.
fn condition_of(rest: &[Token]) -> Option<(usize, Vec<Token>)> {
    let mut depth = 0_usize;
    let mut has_comma = false;
    let end = rest.iter().position(|token| {
        match token {
            Token::LParen | Token::LBracket | Token::LBrace => depth += 1,
            Token::RParen | Token::RBracket | Token::RBrace if depth == 0 => return true,
            Token::RParen | Token::RBracket | Token::RBrace => depth -= 1,
            Token::Comma => has_comma |= depth == 0,
            _ => {}
        }
        false
    })?;
    if has_comma || is_word(rest.first(), &["WHERE"]) {
        return None;
    }
    let put = Token::make_keyword("WHERE");
    match &rest[..end] {
        [Token::SingleQuotedString(_)] => None,
        // As the column of an alias, it would be read as a type.
        [Token::Word(word)]
            if word.quote_style.is_none()
                && word.keyword != Keyword::NoKeyword
                && !is_word(rest.first(), &["TRUE", "FALSE", "NULL"]) =>
        {
            Some((1, vec![put, Token::make_word(&word.value.to_lowercase(), Some('"'))]))
        }
        _ => Some((0, vec![put])),
    }
}

/// Where the FROM is of the SELECT that `said` is within, at its end.
fn from_of(said: &[Token]) -> Option<usize> {
    let mut depth = 0_usize;
    for (at, token) in said.iter().enumerate().rev() {
        match token {
            Token::RParen => depth += 1,
            Token::LParen => depth = depth.checked_sub(1)?,
            token if depth == 0 && is_word(Some(token), &["FROM"]) => {
                // `IS DISTINCT FROM` has one too.
                let is_other =
                    at > 1 && is_word(said.get(at - 1), &["DISTINCT"]) && is_word(said.get(at - 2), &["IS", "NOT"]);
                if !is_other {
                    return Some(at);
                }
            }
            token if depth == 0 && is_word(Some(token), &["UNION", "EXCEPT", "INTERSECT"]) => return None,
            _ => {}
        }
    }
    None
}

fn constant(sample: &extension::Sample) -> Result<Token, LinkError> {
    let sample = serde_json::to_string(sample).map_err(|e| LinkError::invalid_input(e.to_string()))?;
    Ok(Token::SingleQuotedString(sample))
}

/// The sample at the start of `rest`, and how many tokens it is.
fn sample_of(rest: &[Token]) -> Result<(extension::Sample, usize), LinkError> {
    let wrong =
        || LinkError::invalid_input("a sample is as 10 PERCENT, 5 ROWS (reservoir, 42) or bernoulli(10 PERCENT)");
    let word = |at: usize| match rest.get(at) {
        Some(Token::Word(word)) => Some(word.value.clone()),
        _ => None,
    };
    let number = |at: usize| match rest.get(at) {
        Some(Token::Number(number, _)) => Some(number.clone()),
        _ => None,
    };
    let is = |at: usize, token: &Token| rest.get(at) == Some(token);
    let whole = |at: usize| number(at).and_then(|seed| seed.parse::<u64>().ok()).ok_or_else(wrong);
    // What is sampled, whether it is a percentage, and where that ends.
    let size = |at: usize| {
        let size = number(at).ok_or_else(wrong)?;
        Ok::<_, LinkError>(match rest.get(at + 1) {
            Some(Token::Mod) => (size, true, at + 2),
            token if is_word(token, &["PERCENT"]) => (size, true, at + 2),
            token if is_word(token, &["ROWS"]) => (size, false, at + 2),
            _ => (size, false, at + 1),
        })
    };
    let (mut method, mut seed) = (None, None);
    let start = usize::from(word(0).is_some());
    let (size, percentage, mut end) = if is(start, &Token::LParen) {
        method = word(0);
        let (size, percentage, end) = size(start + 1)?;
        if !is(end, &Token::RParen) {
            return Err(wrong());
        }
        (size, percentage, end + 1)
    } else {
        let (size, percentage, end) = size(0)?;
        match (is(end, &Token::LParen), word(end + 1)) {
            (true, Some(named)) => {
                method = Some(named);
                let mut end = end + 2;
                if is(end, &Token::Comma) {
                    seed = Some(whole(end + 1)?);
                    end += 2;
                }
                if !is(end, &Token::RParen) {
                    return Err(wrong());
                }
                (size, percentage, end + 1)
            }
            _ => (size, percentage, end),
        }
    };
    if is_word(rest.get(end), &["REPEATABLE"]) {
        if !is(end + 1, &Token::LParen) || !is(end + 3, &Token::RParen) {
            return Err(wrong());
        }
        seed = Some(whole(end + 2)?);
        end += 4;
    }
    let method = match method.map(|method| method.to_ascii_lowercase()).as_deref() {
        None if percentage => "System",
        None => "Reservoir",
        Some("system") => "System",
        Some("bernoulli") => "Bernoulli",
        Some("reservoir") => "Reservoir",
        Some(_) => return Err(wrong()),
    };
    Ok((extension::Sample { method: method.to_owned(), size, percentage, seed }, end))
}

pub fn settle(statement: &mut Statement) -> Result<(), LinkError> {
    let Statement::Statement(inner) = statement else { return Ok(()) };
    match inner.visit(&mut Settler) {
        ControlFlow::Break(error) => Err(error),
        ControlFlow::Continue(()) => Ok(()),
    }
}

struct Settler;

pub fn nested(of: TableWithJoins) -> TableFactor {
    TableFactor::NestedJoin { table_with_joins: Box::new(of), alias: None }
}

/// The sample `join` is, if it is one.
pub fn sampled(join: &Join) -> Option<&str> {
    match &join.relation {
        TableFactor::TableFunction { expr: Expr::Value(value), alias: None } if join.global => match &value.value {
            Value::SingleQuotedString(sample) => Some(sample),
            _ => None,
        },
        _ => None,
    }
}

fn with_sample(of: TableWithJoins, sample: Expr) -> TableFactor {
    let relation = if of.joins.is_empty() { of.relation } else { nested(of) };
    let relation_of = TableFactor::TableFunction { expr: sample, alias: None };
    let join = Join { relation: relation_of, global: true, join_operator: JoinOperator::OuterApply };
    nested(TableWithJoins { relation, joins: vec![join] })
}

/// What `mark` has said of a sample.
fn told(sample: Option<TableSampleKind>) -> Result<Option<Expr>, LinkError> {
    let Some(TableSampleKind::BeforeTableAlias(sample) | TableSampleKind::AfterTableAlias(sample)) = sample else {
        return Ok(None);
    };
    let TableSample { quantity, .. } = *sample;
    match quantity.map(|quantity| quantity.value) {
        Some(Expr::Value(value)) if matches!(value.value, Value::SingleQuotedString(_)) => Ok(Some(Expr::Value(value))),
        _ => Err(refused("this sample: say TABLESAMPLE or USING SAMPLE")),
    }
}

pub fn alias_of(factor: &mut TableFactor) -> Option<&mut TableAlias> {
    match factor {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::XmlTable { alias, .. }
        | TableFactor::SemanticView { alias, .. } => alias.as_mut(),
        TableFactor::UnpivotExpr { .. } => None,
    }
}

/// Gives the column of an alias called `filter` the name that `mark` has put a WHERE before.
fn unfiltered(alias: &mut TableAlias) -> Result<(), LinkError> {
    let is = |of: &Ident, name: &str| of.quote_style.is_none() && of.value.eq_ignore_ascii_case(name);
    let [column] = &mut alias.columns[..] else { return Ok(()) };
    if !is(&alias.name, "FILTER") || !is(&column.name, "WHERE") {
        return Ok(());
    }
    let named = match column.data_type.take() {
        Some(DataType::Custom(ObjectName(parts), modifiers)) if modifiers.is_empty() => match &parts[..] {
            [part] => part.as_ident().cloned(),
            _ => None,
        },
        _ => None,
    };
    column.name = named.ok_or_else(|| LinkError::invalid_input("the alias filter names a column by no name"))?;
    Ok(())
}

impl Settler {
    fn select(select: &mut Select) -> Result<(), LinkError> {
        let is_sampled = |factor: &TableFactor| match factor {
            TableFactor::Table { name, .. } => {
                matches!(&name.0[..], [name] if name.as_ident().is_some_and(|name| name.value == SAMPLED))
            }
            _ => false,
        };
        if select.from.first().is_some_and(|first| is_sampled(&first.relation)) {
            let TableFactor::Table { sample, .. } = select.from.remove(0).relation else {
                unreachable!("just looked at")
            };
            let sample = told(sample)?.ok_or_else(|| refused("this sample"))?;
            let mut from = std::mem::take(&mut select.from).into_iter();
            let Some(mut all) = from.next() else { return Err(refused("a USING SAMPLE without a FROM")) };
            for other in from {
                let relation = if other.joins.is_empty() { other.relation } else { nested(other) };
                let join_operator = JoinOperator::CrossJoin(JoinConstraint::None);
                all.joins.push(Join { relation, global: false, join_operator });
            }
            select.from = vec![TableWithJoins { relation: with_sample(all, sample), joins: Vec::new() }];
        }
        Ok(())
    }

    fn cte(cte: &mut Cte) {
        if let Some(with) = &mut cte.query.with
            && with.cte_tables.first().is_some_and(|first| first.alias.name.value == MATERIALIZED)
        {
            with.cte_tables.remove(0);
            if with.cte_tables.is_empty() {
                cte.query.with = None;
            }
            cte.materialized = Some(CteAsMaterialized::Materialized);
        }
    }
}

/// Of a `DISTINCT ON`, whose ORDER BY DataFusion takes only where it begins with what is in the ON: puts that before it,
/// and what is there by its alias or its place as itself. `plan` takes it out again.
fn sorted_first(query: &mut Query) {
    let Query { body, order_by: Some(OrderBy { kind: OrderByKind::Expressions(sorts), .. }), .. } = query else {
        return;
    };
    let SetExpr::Select(select) = &**body else { return };
    let Some(Distinct::On(on)) = &select.distinct else { return };
    let given = |expr: &Expr| {
        let item = match expr {
            Expr::Identifier(name) => select.projection.iter().find(|item| match item {
                SelectItem::ExprWithAlias { alias, .. } => normal(alias) == normal(name),
                _ => false,
            }),
            Expr::Value(value) => match &value.value {
                Value::Number(at, _) => {
                    at.parse::<usize>().ok().and_then(|at| select.projection.get(at.checked_sub(1)?))
                }
                _ => None,
            },
            _ => None,
        };
        match item {
            Some(SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr)) => Some(expr.clone()),
            _ => None,
        }
    };
    for sort in sorts.iter_mut() {
        if let Some(expr) = given(&sort.expr) {
            sort.expr = expr;
        }
    }
    let options = OrderByOptions { sort: None, nulls_first: None };
    let first = on.iter().map(|expr| OrderByExpr { expr: expr.clone(), options: options.clone(), with_fill: None });
    sorts.splice(0..0, first);
}

impl VisitorMut for Settler {
    type Break = LinkError;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<LinkError> {
        if let Some(with) = &mut query.with {
            with.cte_tables.iter_mut().for_each(Self::cte);
        }
        sorted_first(query);
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<LinkError> {
        match Self::select(select) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<LinkError> {
        if let Some(Err(error)) = alias_of(factor).map(unfiltered) {
            return ControlFlow::Break(error);
        }
        let (TableFactor::Table { sample, .. } | TableFactor::Derived { sample, .. }) = factor else {
            return ControlFlow::Continue(());
        };
        match told(sample.take()) {
            Ok(None) => ControlFlow::Continue(()),
            Ok(Some(sample)) => {
                let none = TableFactor::TableFunction { expr: ast::Expr::Identifier(Ident::new("")), alias: None };
                let relation = std::mem::replace(factor, none);
                *factor = with_sample(TableWithJoins { relation, joins: Vec::new() }, sample);
                ControlFlow::Continue(())
            }
            Err(error) => ControlFlow::Break(error),
        }
    }
}
