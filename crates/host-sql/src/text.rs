//! SQL a client asks about, and does not run: DuckDB's, which may be more than is served.

use std::collections::{BTreeSet, HashSet};

use datafusion::common::config::ConfigOptions;
use datafusion::sql;
use datafusion::sql::sqlparser::ast::{
    CreateTable, CreateView, DescribeAlias, FromTable, ObjectName, ObjectType, Query, SetExpr, Statement, TableFactor,
    TableObject, TableWithJoins, UpdateTableFromKind,
};
use datafusion::sql::sqlparser::dialect::DuckDbDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};
use n6k_fusion_serving::error::LinkError;

use crate::ast::is_said;
use crate::error::wrong;
use crate::parse::{may_hold_a_secret, refuse_deep};
use crate::syntax;
use crate::tables::{SCHEMA, Tables};

fn tokens(sql: &str) -> Result<Vec<TokenWithSpan>, LinkError> {
    Tokenizer::new(&DuckDbDialect {}, sql).tokenize_with_location().map_err(wrong)
}

/// Each statement of `sql` as it is written, and what DuckDB calls its kind.
pub fn split(sql: &str) -> Result<Vec<(String, String)>, LinkError> {
    let tokens = tokens(sql)?;
    let mut rest = Rest { sql, at: 0, location: Location { line: 1, column: 1 } };
    let mut all = Vec::new();
    for statement in tokens.split_inclusive(|of| of.token == Token::SemiColon) {
        let end = statement.last().filter(|last| last.token == Token::SemiColon).map(|last| last.span.start);
        let written = rest.until(end).trim_start_matches(';').trim();
        if let Some(kind) = kind(statement) {
            all.push((written.to_owned(), kind));
        }
    }
    Ok(all)
}

/// What of `sql` is yet to be taken.
struct Rest<'a> {
    sql: &'a str,
    at: usize,
    location: Location,
}

impl<'a> Rest<'a> {
    fn until(&mut self, end: Option<Location>) -> &'a str {
        let from = self.at;
        for of in self.sql[from..].chars() {
            if end == Some(self.location) {
                break;
            }
            self.at += of.len_utf8();
            match of {
                '\n' => self.location = Location { line: self.location.line + 1, column: 1 },
                _ => self.location.column += 1,
            }
        }
        &self.sql[from..self.at]
    }
}

/// `None` if it is empty.
fn kind(statement: &[TokenWithSpan]) -> Option<String> {
    let mut said =
        statement.iter().map(|of| &of.token).filter(|of| !matches!(of, Token::Whitespace(_) | Token::SemiColon));
    let first = said.by_ref().find(|token| **token != Token::LParen)?;
    let word = |token: &Token| match token {
        Token::Word(word) if word.quote_style.is_none() => Some(word.value.to_ascii_uppercase()),
        _ => None,
    };
    let mut first = word(first).unwrap_or_else(|| "INVALID".to_owned());
    if first == "WITH" {
        let mut depth = 0;
        let main = said.find_map(|token| {
            match token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ => {}
            }
            let word = word(token).filter(|_| depth == 0)?;
            ["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"].contains(&word.as_str()).then_some(word)
        });
        first = main.unwrap_or_else(|| "SELECT".to_owned());
    }
    let kind = match first.as_str() {
        "FROM" | "VALUES" | "TABLE" | "DESCRIBE" | "DESC" | "SHOW" | "SUMMARIZE" | "PIVOT" | "UNPIVOT" => "SELECT",
        "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT" => "TRANSACTION",
        "MERGE" => "MERGE_INTO",
        "TRUNCATE" => "DELETE",
        "USE" | "RESET" => "SET",
        "INSTALL" => "LOAD",
        _ => return Some(first),
    };
    Some(kind.to_owned())
}

/// In the order the extension sorts them.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Named {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub name: String,
    pub kind: &'static str,
    pub privilege: &'static str,
}

/// The tables and table functions `sql` names, as `n6k_parse_sql_get_tables` finds them.
pub fn tables(sql: &str, shown: &Tables) -> Result<BTreeSet<Named>, LinkError> {
    let tokens = tokens(sql)?;
    refuse_deep(&tokens)?;
    let limit = ConfigOptions::default().sql_parser.recursion_limit.get();
    let mut walk = Walk { shown, found: BTreeSet::new() };
    for statement in tokens.split(|of| of.token == Token::SemiColon) {
        let read = statement.iter().filter(|of| !matches!(of.token, Token::Whitespace(_)));
        let mut read: Vec<TokenWithSpan> = read.cloned().collect();
        let said: Vec<Token> = read.iter().map(|of| of.token.clone()).collect();
        if said.is_empty() || may_hold_a_secret(&said).is_some() {
            continue;
        }
        if is_said(&said, &["SUMMARIZE"], &[]) {
            read[0].token = Token::make_keyword("DESCRIBE");
        }
        syntax::mark(&mut read)?;
        let parser = Parser::new(&DuckDbDialect {}).with_recursion_limit(limit);
        for statement in parser.with_tokens_with_locations(read).parse_statements().map_err(wrong)? {
            let mut settled = sql::parser::Statement::Statement(Box::new(statement));
            syntax::settle(&mut settled)?;
            if let sql::parser::Statement::Statement(statement) = settled {
                walk.statement(&statement, &HashSet::new());
            }
        }
    }
    Ok(walk.found)
}

type Ctes = HashSet<String>;

struct Walk<'a> {
    shown: &'a Tables<'a>,
    found: BTreeSet<Named>,
}

impl Walk<'_> {
    fn name(&mut self, name: &ObjectName, kind: &'static str, privilege: &'static str) {
        let mut parts: Vec<String> =
            name.0.iter().filter_map(|part| part.as_ident()).map(|ident| ident.value.clone()).collect();
        let Some(name) = parts.pop() else { return };
        let (schema, catalog) = (parts.pop(), parts.pop());
        let (catalog, schema) = match (catalog, schema) {
            (None, Some(prefix)) if self.shown.has_catalog(&prefix) => (Some(prefix), None),
            (None, Some(schema)) if self.is_schema(&schema) => (self.shown.default.map(str::to_owned), Some(schema)),
            whole => whole,
        };
        self.found.insert(Named { catalog, schema, name, kind, privilege });
    }

    /// Of the default catalog.
    fn is_schema(&self, name: &str) -> bool {
        let Some(default) = self.shown.default else { return false };
        let is = |table: &n6k_fusion_protocol::provider::Table| {
            table.catalog.as_deref() == Some(default) && table.schema == name
        };
        name == SCHEMA || self.shown.all.iter().any(is)
    }

    fn table(&mut self, name: &ObjectName, privilege: &'static str) {
        self.name(name, "base_table", privilege);
    }

    fn joined(&mut self, of: &TableWithJoins, ctes: &Ctes, privilege: &'static str) {
        for factor in std::iter::once(&of.relation).chain(of.joins.iter().map(|join| &join.relation)) {
            self.factor(factor, ctes, privilege);
        }
    }

    fn factor(&mut self, factor: &TableFactor, ctes: &Ctes, privilege: &'static str) {
        match factor {
            TableFactor::Table { name, args: Some(_), .. } | TableFactor::Function { name, .. } => {
                self.name(name, "table_function", privilege);
            }
            TableFactor::Table { name, .. } => {
                let is_cte = matches!(&name.0[..], [of] if of.as_ident().is_some_and(|of| ctes.contains(&of.value)));
                if !is_cte {
                    self.table(name, privilege);
                }
            }
            TableFactor::UNNEST { .. } => {
                self.name(&ObjectName::from(vec!["unnest".into()]), "table_function", privilege);
            }
            TableFactor::Derived { subquery, .. } => self.query(subquery, ctes),
            TableFactor::NestedJoin { table_with_joins, .. } => self.joined(table_with_joins, ctes, privilege),
            TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => {
                self.factor(table, ctes, privilege);
            }
            _ => {}
        }
    }

    fn query(&mut self, query: &Query, outer: &Ctes) {
        let mut ctes = outer.clone();
        if let Some(with) = &query.with {
            let names = || with.cte_tables.iter().map(|cte| cte.alias.name.value.clone());
            if with.recursive {
                ctes.extend(names());
            }
            for cte in &with.cte_tables {
                self.query(&cte.query, &ctes);
            }
            ctes.extend(names());
        }
        self.body(&query.body, &ctes);
    }

    fn body(&mut self, body: &SetExpr, ctes: &Ctes) {
        match body {
            SetExpr::Select(select) => select.from.iter().for_each(|from| self.joined(from, ctes, "select")),
            SetExpr::Query(query) => self.query(query, ctes),
            SetExpr::SetOperation { left, right, .. } => {
                self.body(left, ctes);
                self.body(right, ctes);
            }
            SetExpr::Insert(statement)
            | SetExpr::Update(statement)
            | SetExpr::Delete(statement)
            | SetExpr::Merge(statement) => self.statement(statement, ctes),
            SetExpr::Values(_) | SetExpr::Table(_) => {}
        }
    }

    fn statement(&mut self, statement: &Statement, ctes: &Ctes) {
        match statement {
            Statement::Query(query) => self.query(query, ctes),
            Statement::Insert(insert) => {
                if let TableObject::TableName(name) = &insert.table {
                    self.table(name, "insert");
                }
                insert.source.iter().for_each(|source| self.query(source, ctes));
            }
            Statement::Update(update) => {
                self.joined(&update.table, ctes, "update");
                if let Some(UpdateTableFromKind::BeforeSet(from) | UpdateTableFromKind::AfterSet(from)) = &update.from {
                    from.iter().for_each(|from| self.joined(from, ctes, "select"));
                }
            }
            Statement::Delete(delete) => {
                let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &delete.from;
                from.iter().for_each(|from| self.joined(from, ctes, "delete"));
                delete.using.iter().flatten().for_each(|using| self.joined(using, ctes, "select"));
            }
            Statement::CreateTable(CreateTable { name, query, .. }) => {
                self.table(name, "create");
                query.iter().for_each(|query| self.query(query, ctes));
            }
            Statement::CreateView(CreateView { name, query, .. }) => {
                self.table(name, "create");
                self.query(query, ctes);
            }
            Statement::Drop { object_type: ObjectType::Table | ObjectType::View, names, .. } => {
                names.iter().for_each(|name| self.table(name, "drop"));
            }
            Statement::AlterTable(alter) => self.table(&alter.name, "alter"),
            Statement::ExplainTable { table_name, .. } => self.table(table_name, "select"),
            Statement::Explain { describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, statement, .. } => {
                self.statement(statement, ctes)
            }
            _ => {}
        }
    }
}
