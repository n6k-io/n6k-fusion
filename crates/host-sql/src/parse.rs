//! The statements of a text.

use datafusion::common::config::{ConfigOptions, Dialect};
use datafusion::sql::parser::{DFParserBuilder, Statement};
use datafusion::sql::sqlparser::ast;
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use n6k_fusion_serving::error::LinkError;

use crate::ast::is_said;
use crate::error::failed;
use crate::syntax;

/// How many tokens may follow each other with no comma between them, those around a parenthesis included. A plan is as
/// deep as such a chain is long (`1 + 1 + 1`, which the parser does not limit): what walks it recurses, and takes far longer the deeper it is.
const MAX_CHAIN: usize = 1_000;

/// An error for SQL whose plan could be too deep to walk.
pub fn refuse_deep(tokens: &[TokenWithSpan]) -> Result<(), LinkError> {
    // Of each parenthesis that is open: how long the chain is, and how much of it a comma does not end.
    let mut open = vec![(0, 0)];
    for token in tokens.iter().map(|of| &of.token) {
        let is_nested = open.len() > 1;
        let (chain, kept) = open.last_mut().expect("the outermost is never closed");
        match token {
            Token::Whitespace(_) => {}
            Token::Comma => *chain = *kept,
            Token::SemiColon => open = vec![(0, 0)],
            Token::LParen | Token::LBracket | Token::LBrace => {
                *chain += 1;
                let chain = *chain;
                open.push((chain, chain));
            }
            Token::RParen | Token::RBracket | Token::RBrace if is_nested => drop(open.pop()),
            token => {
                *chain += 1;
                let deepens = ["UNION", "INTERSECT", "EXCEPT", "MINUS", "JOIN"];
                *kept += usize::from(deepens.iter().any(|word| is_said(std::slice::from_ref(token), &[word], &[])));
            }
        }
        if open.last().is_some_and(|(chain, _)| *chain > MAX_CHAIN) {
            let message = format!("this SQL nests too deeply: at most {MAX_CHAIN} words and signs without a comma");
            return Err(LinkError::invalid_input(message));
        }
    }
    Ok(())
}

/// What `statement` is, if its text may hold a secret, which an error of the parser would quote.
pub fn may_hold_a_secret(statement: &[Token]) -> Option<&'static str> {
    [("ATTACH", &["ATTACH"][..]), ("DETACH", &["DETACH"]), ("CREATE SECRET", &["CREATE", "SECRET"])]
        .into_iter()
        .find(|(_, words)| is_said(statement, words, &["OR", "REPLACE", "PERSISTENT", "TEMPORARY", "TEMP"]))
        .map(|(said, _)| said)
}

/// An error for a statement whose text an error of the parser would quote, a secret with it.
fn refuse_secrets(tokens: &[TokenWithSpan]) -> Result<(), LinkError> {
    for statement in tokens.split(|of| of.token == Token::SemiColon) {
        let read = statement.iter().map(|of| &of.token).filter(|token| !matches!(token, Token::Whitespace(_)));
        if let Some(said) = may_hold_a_secret(&read.cloned().collect::<Vec<_>>()) {
            return Err(LinkError::not_implemented(format!("n6k-fusion does not serve {said}")));
        }
    }
    Ok(())
}

/// The statements of `sql`, to be planned in the same dialect.
pub fn statements(sql: &str, dialect: Dialect) -> Result<Vec<Statement>, LinkError> {
    let options = ConfigOptions::default();
    let parsed = dialect_from_str(dialect)
        .ok_or_else(|| LinkError::invalid_input(format!("the SQL dialect {dialect} is not known")))?;
    let tokens = Tokenizer::new(parsed.as_ref(), sql).tokenize_with_location();
    let mut tokens = tokens.map_err(|e| LinkError::invalid_input(e.to_string()))?;
    refuse_deep(&tokens)?;
    refuse_secrets(&tokens)?;
    syntax::mark(&mut tokens)?;
    let mut parser = DFParserBuilder::new(tokens)
        .with_dialect(parsed.as_ref())
        .with_recursion_limit(options.sql_parser.recursion_limit.get())
        .build()
        .map_err(failed)?;
    let mut statements: Vec<Statement> = parser.parse_statements().map_err(failed)?.into();
    statements.iter_mut().try_for_each(syntax::settle)?;
    Ok(statements)
}

/// What ends or begins a transaction.
pub enum Control {
    Begin,
    Commit,
    Rollback,
}

/// `None` for a statement that is no such thing.
pub fn control(statement: &Statement) -> Result<Option<Control>, LinkError> {
    let Statement::Statement(control) = statement else { return Ok(None) };
    match &**control {
        ast::Statement::StartTransaction { modes, modifier: None, .. } if modes.is_empty() => Ok(Some(Control::Begin)),
        ast::Statement::Commit { chain: false, modifier: None, .. } => Ok(Some(Control::Commit)),
        ast::Statement::Rollback { chain: false, savepoint: None } => Ok(Some(Control::Rollback)),
        ast::Statement::StartTransaction { .. }
        | ast::Statement::Commit { .. }
        | ast::Statement::Rollback { .. }
        | ast::Statement::Savepoint { .. }
        | ast::Statement::ReleaseSavepoint { .. } => {
            Err(LinkError::not_implemented(format!("{control}: only BEGIN, COMMIT and ROLLBACK are")))
        }
        _ => Ok(None),
    }
}
