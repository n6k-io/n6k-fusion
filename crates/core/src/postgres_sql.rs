//! The SQL federation generates for Postgres, made safe to render.
//!
//! sqlparser renders a quote inside a string or quoted identifier undoubled when it follows a
//! backslash or another quote, taking it for already escaped. Postgres disagrees: `'a\'` is a whole
//! string, so the rest of the value would run as SQL, and `'a''b'` is `a'b`. Values and names come
//! from clients, so every one is rewritten before the statement becomes text.

use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::sql::sqlparser::ast::{Ident, Statement, Value, ValueWithSpan, VisitMut, VisitorMut};
use datafusion::sql::unparser::dialect::Dialect;
use datafusion_federation::sql::{AstAnalyzer, SQLExecutor};

/// Runs federated SQL on `inner`, quoting it for Postgres first.
pub struct PostgresExecutor {
    pub inner: Arc<dyn SQLExecutor>,
}

#[async_trait]
impl SQLExecutor for PostgresExecutor {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn compute_context(&self) -> Option<String> {
        self.inner.compute_context()
    }

    fn dialect(&self) -> Arc<dyn Dialect> {
        self.inner.dialect()
    }

    fn ast_analyzer(&self) -> Option<AstAnalyzer> {
        Some(Box::new(quote_for_postgres))
    }

    fn execute(
        &self,
        query: &str,
        schema: SchemaRef,
        filters: &[Arc<dyn PhysicalExpr>],
    ) -> Result<SendableRecordBatchStream> {
        self.inner.execute(query, schema, filters)
    }

    async fn table_names(&self) -> Result<Vec<String>> {
        self.inner.table_names().await
    }

    async fn get_table_schema(&self, table_name: &str) -> Result<SchemaRef> {
        self.inner.get_table_schema(table_name).await
    }
}

fn quote_for_postgres(mut statement: Statement) -> Result<Statement> {
    match statement.visit(&mut Quote) {
        ControlFlow::Continue(()) => Ok(statement),
        ControlFlow::Break(refusal) => Err(DataFusionError::Plan(refusal)),
    }
}

struct Quote;

impl VisitorMut for Quote {
    type Break = String;

    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<String> {
        match &mut value.value {
            // `E'…'` is rendered with every quote and backslash escaped.
            Value::SingleQuotedString(s) => {
                if s.contains(['\'', '\\']) {
                    value.value = Value::EscapedStringLiteral(std::mem::take(s));
                }
                ControlFlow::Continue(())
            }
            Value::Number(..) | Value::Boolean(_) | Value::Null => ControlFlow::Continue(()),
            other => ControlFlow::Break(format!("n6k-fusion does not send the literal {other:?} to postgres")),
        }
    }

    fn pre_visit_ident(&mut self, ident: &mut Ident) -> ControlFlow<String> {
        match ident.quote_style {
            // Quotes doubled here are rendered as they are; undoubled ones only sometimes double.
            Some('"') => ident.value = ident.value.replace('"', "\"\""),
            Some(quote) => return ControlFlow::Break(format!("postgres has no {quote} identifiers")),
            None if ident.value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') => {}
            None => return ControlFlow::Break(format!("the name {:?} is not quoted", ident.value)),
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::ast::{Expr, SelectItem, SetExpr};
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn statement(sql: &str) -> Statement {
        Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap().remove(0)
    }

    fn item(statement: &mut Statement) -> &mut SelectItem {
        let Statement::Query(query) = statement else { panic!() };
        let SetExpr::Select(select) = query.body.as_mut() else { panic!() };
        &mut select.projection[0]
    }

    /// Every string of up to 6 of the characters that matter survives rendering, as a value and as
    /// a name: Postgres's own reading of the text gives it back, with nothing left over.
    #[test]
    fn rendering_round_trips() {
        let alphabet = ['\'', '"', '\\', 'a'];
        let mut strings = vec![String::new()];
        let mut last = strings.clone();
        for _ in 0..6 {
            last = last.iter().flat_map(|s| alphabet.map(|c| format!("{s}{c}"))).collect();
            strings.extend(last.iter().cloned());
        }
        for s in strings.iter().filter(|s| !s.is_empty()) {
            let mut ast = statement("SELECT 'v' AS \"n\"");
            let SelectItem::ExprWithAlias { expr, alias } = item(&mut ast) else { panic!() };
            *expr = Expr::Value(Value::SingleQuotedString(s.clone()).into());
            alias.value = s.clone();

            let text = quote_for_postgres(ast).unwrap().to_string();
            assert_eq!(read_select(&text), (s.clone(), s.clone()), "{text}");
        }
    }

    /// Reads `SELECT <string> AS <name>` by Postgres's lexical rules.
    fn read_select(text: &str) -> (String, String) {
        let rest = text.strip_prefix("SELECT ").unwrap();
        let (value, rest) = match rest.strip_prefix("E'") {
            Some(rest) => read_quoted(rest, '\'', true),
            None => read_quoted(rest.strip_prefix('\'').unwrap(), '\'', false),
        };
        let (name, rest) = read_quoted(rest.strip_prefix(" AS \"").unwrap(), '"', false);
        assert_eq!(rest, "", "{text}");
        (value, name)
    }

    fn read_quoted(text: &str, quote: char, backslash_escapes: bool) -> (String, &str) {
        let mut out = String::new();
        let mut chars = text.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            if backslash_escapes && c == '\\' {
                out.push(chars.next().unwrap().1);
            } else if c != quote {
                out.push(c);
            } else if chars.peek().is_some_and(|(_, next)| *next == quote) {
                out.push(quote);
                chars.next();
            } else {
                return (out, &text[i + 1..]);
            }
        }
        panic!("unterminated: {text}");
    }

    #[test]
    fn refuses_what_it_cannot_quote() {
        assert!(quote_for_postgres(statement("SELECT $$x$$")).is_err());
    }
}
