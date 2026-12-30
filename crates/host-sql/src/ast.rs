//! What the passes over a parsed statement share.

use datafusion::sql::sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgumentList, FunctionArguments, Ident, JoinConstraint, JoinOperator,
    ObjectName, SelectItem, TableAlias, TableFactor,
};
use datafusion::sql::sqlparser::tokenizer::Token;

/// The words of `tokens` before anything else, but for `skipped`.
pub fn is_said(tokens: &[Token], words: &[&str], skipped: &[&str]) -> bool {
    let mut words = words.iter();
    let mut wanted = words.next();
    for token in tokens {
        let (Token::Word(word), Some(next)) = (token, wanted) else { break };
        let is = |of: &&str| word.quote_style.is_none() && word.value.eq_ignore_ascii_case(of);
        if is(next) {
            wanted = words.next();
        } else if !skipped.iter().any(is) {
            break;
        }
    }
    wanted.is_none()
}

/// The name `ident` is planned as.
pub fn normal(ident: &Ident) -> String {
    if ident.quote_style.is_some() { ident.value.clone() } else { ident.value.to_ascii_lowercase() }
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

pub fn constraint(of: &mut JoinOperator) -> Option<&mut JoinConstraint> {
    use JoinOperator::*;
    match of {
        Join(on) | Inner(on) | Left(on) | LeftOuter(on) | Right(on) | RightOuter(on) | FullOuter(on)
        | CrossJoin(on) | Semi(on) | LeftSemi(on) | RightSemi(on) | Anti(on) | LeftAnti(on) | RightAnti(on)
        | StraightJoin(on) => Some(on),
        AsOf { constraint, .. } => Some(constraint),
        _ => None,
    }
}
