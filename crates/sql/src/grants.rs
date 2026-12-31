//! A grant's filter, which is its owner's own SQL. It is given to the database as it was written, in brackets, but for
//! each `$name`, which is a value beside the statement.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;

use n6k_fusion_common::grants;
use n6k_fusion_protocol::provider::{Context, GrantSpec, Problems, Table, Unbound, Unservable, VerbSpec};
use sqlparser::dialect::GenericDialect;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

use crate::{Dialect, Param, Params, ROW};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Piece {
    Text(String),
    Name(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Filter(Vec<Piece>);

/// What a verb is granted of a table: the rows it reaches, and what those it writes must be. `None` is every row.
#[derive(Clone, Default)]
pub struct Granted {
    pub filter: Option<Filter>,
    pub check: Option<Filter>,
}

pub type Grants = grants::Grants<Granted>;

/// A filter's text, and the `(schema, table)` it is over.
type Key = (String, String, String);

/// Each filter asked for, or why its database does not take it.
pub type Tried = HashMap<Key, Result<Filter, String>>;

/// A filter whose database is yet to say whether it is a condition over its table.
pub struct Trial {
    key: Key,
    filter: Filter,
    /// To be prepared, and not run.
    pub sql: String,
}

impl Trial {
    /// The `$name` each of its parameters stands for, in their order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.filter.names()
    }

    /// `said` is the error of preparing `sql`, if there was one.
    pub fn end(self, said: Result<(), String>, tried: &mut Tried) {
        tried.insert(self.key, said.map(|()| self.filter));
    }
}

/// Of the filters of `specs` over `tables`, those to try, and those that cannot be read.
pub fn trials<D: Dialect>(specs: &[GrantSpec], tables: &[Table]) -> (Vec<Trial>, Tried) {
    let (mut trials, mut tried, mut seen) = (Vec::new(), Tried::new(), HashSet::new());
    for GrantSpec { on, verbs } in specs {
        let texts: Vec<&String> = verbs.iter().flat_map(|spec| [&spec.filter, &spec.check]).flatten().collect();
        for Table { schema, name, .. } in tables {
            if on.as_ref().is_some_and(|on| (&on.0, &on.1) != (schema, name)) {
                continue;
            }
            for text in &texts {
                let key = (schema.clone(), name.clone(), (*text).clone());
                if !seen.insert(key.clone()) {
                    continue;
                }
                match Filter::read::<D>(text) {
                    Ok(filter) => {
                        let condition = filter.write::<D, Infallible>(&mut Params::default());
                        let (schema, name) = (D::quoted(schema), D::quoted(name));
                        let sql = format!("SELECT 1 FROM {schema}.{name} AS {ROW} WHERE {condition}");
                        trials.push(Trial { key, filter, sql });
                    }
                    Err(why) => drop(tried.insert(key, Err(why))),
                }
            }
        }
    }
    (trials, tried)
}

/// Those of `specs` that fit `tables`, and what does not. `before` is what clients knew.
pub fn fit(
    tables: &[Table],
    unservable: &[Unservable],
    specs: Vec<GrantSpec>,
    before: &[Table],
    tried: &Tried,
) -> (Grants, Problems) {
    let reads = |table: &Table, spec: &VerbSpec| {
        let read = |text: &Option<String>| {
            let Some(text) = text else { return Ok(None) };
            match tried.get(&(table.schema.clone(), table.name.clone(), text.clone())) {
                Some(Ok(filter)) => Ok(Some(filter.clone())),
                Some(Err(why)) => Err(format!("filter {text:?}: {why}")),
                None => Err(format!("filter {text:?}: it was not tried")),
            }
        };
        Ok(Granted { filter: read(&spec.filter)?, check: read(&spec.check)? })
    };
    Grants::new(tables, &[], unservable, specs, before, reads)
}

/// An error if `context` lacks a `$name` of `grants`.
pub fn ensure_bound(grants: &Grants, context: &Context) -> Result<(), Unbound> {
    grants.each(|of, granted| {
        let mut names = [&granted.filter, &granted.check].into_iter().flatten().flat_map(Filter::names);
        match names.find(|name| grants::text_of(context, name).is_none()) {
            Some(name) => Err(Unbound {
                told: format!("{of} {}", grants::needs(name)),
                logged: format!("{of} {}", grants::lacks(name)),
            }),
            None => Ok(()),
        }
    })?;
    Ok(())
}

/// Where in `sql` the character at `location` starts.
fn place(sql: &str, location: Location) -> Option<usize> {
    let line = usize::try_from(location.line).ok()?.checked_sub(1)?;
    let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
    let start = sql.split_inclusive('\n').take(line).map(str::len).sum::<usize>();
    let rest = sql.get(start..)?;
    Some(start + rest.char_indices().nth(column).map_or(rest.len(), |(at, _)| at))
}

impl Filter {
    /// An error for one that would end its brackets, or its statement. Whether it is a condition is for the database to
    /// say.
    pub fn read<D: Dialect>(sql: &str) -> Result<Self, String> {
        Self::read_with(D::words(), D::check_filter, sql)
    }

    /// As `read`, in a dialect of no database's: for people to read.
    pub fn read_generic(sql: &str) -> Result<Self, String> {
        Self::read_with(&GenericDialect {}, |_| Ok(()), sql)
    }

    fn read_with(
        words: &dyn sqlparser::dialect::Dialect,
        check: impl Fn(&[TokenWithSpan]) -> Result<(), String>,
        sql: &str,
    ) -> Result<Self, String> {
        let words = Tokenizer::new(words, sql).with_unescape(false).tokenize_with_location();
        let words = words.map_err(|error| error.to_string())?;
        check(&words)?;
        let mut pieces = Vec::new();
        let (mut open, mut written) = (0usize, 0);
        let said = |token: &Token| !matches!(token, Token::Whitespace(_) | Token::EOF);
        if !words.iter().any(|word| said(&word.token)) {
            return Err("it is empty".to_owned());
        }
        for TokenWithSpan { token, span } in words {
            match token {
                Token::LParen => open += 1,
                Token::RParen => open = open.checked_sub(1).ok_or("it closes a bracket it does not open")?,
                Token::SemiColon => return Err("it has a semicolon".to_owned()),
                Token::Placeholder(named) => {
                    let name = named.strip_prefix('$').ok_or_else(|| format!("{named:?} is not a $name"))?;
                    let place = |location| place(sql, location).ok_or("a name out of place");
                    let (start, end) = (place(span.start)?, place(span.end)?);
                    if sql.get(start..end) != Some(named.as_str()) {
                        return Err("a name out of place".to_owned());
                    }
                    pieces.push(Piece::Text(sql[written..start].to_owned()));
                    pieces.push(Piece::Name(name.to_owned()));
                    written = end;
                }
                _ => {}
            }
        }
        if open > 0 {
            return Err("it does not close a bracket it opens".to_owned());
        }
        pieces.push(Piece::Text(sql[written..].to_owned()));
        Ok(Self(pieces))
    }

    /// The `$name`s it reads.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter_map(|piece| match piece {
            Piece::Name(name) => Some(name.as_str()),
            Piece::Text(_) => None,
        })
    }

    /// With each `$name` that `literal` gives SQL text of as that text: for people to read.
    pub fn shown(&self, literal: impl Fn(&str) -> Option<String>) -> String {
        let pieces = self.0.iter().map(|piece| match piece {
            Piece::Text(text) => text.clone(),
            Piece::Name(name) => literal(name).unwrap_or_else(|| format!("${name}")),
        });
        pieces.collect()
    }

    /// In a statement. It may end in a comment, which its line ends.
    pub fn write<D: Dialect, G>(&self, params: &mut Params<G>) -> String {
        let pieces = self.0.iter().map(|piece| match piece {
            Piece::Text(text) => text.clone(),
            Piece::Name(name) => params.push::<D>(Param::Named(name.clone())),
        });
        format!("({}\n)", pieces.collect::<String>())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::Schema;

    use super::*;

    fn items() -> Table {
        Table {
            catalog: None,
            schema: "main".to_owned(),
            name: "items".to_owned(),
            columns: Arc::new(Schema::empty()),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids: false,
            verbs: vec!["select".to_owned()],
            reading_can_fail: false,
            refused: Vec::new(),
            comment: None,
            column_comments: std::collections::BTreeMap::new(),
        }
    }

    fn fitted(tried: &Tried) -> (Grants, Problems) {
        let specs = vec![GrantSpec::new("main", "items", "select", Some("tenant = $tenant"))];
        fit(&[items()], &[], specs, &[], tried)
    }

    fn tried(filter: Result<Filter, String>) -> Tried {
        [(("main".to_owned(), "items".to_owned(), "tenant = $tenant".to_owned()), filter)].into()
    }

    #[test]
    fn filter_that_was_taken_is_granted() {
        let (grants, problems) = fitted(&tried(Filter::read_generic("tenant = $tenant")));
        assert_eq!(problems, []);
        assert!(grants.get("main", "items", "select").unwrap().filter.is_some());
    }

    #[test]
    fn filter_that_failed_or_was_not_tried_grants_nothing() {
        for (tried, why) in
            [(tried(Err("no such column".to_owned())), "no such column"), (Tried::new(), "it was not tried")]
        {
            let (grants, problems) = fitted(&tried);
            assert!(grants.get("main", "items", "select").is_none());
            let said = format!("select filter \"tenant = $tenant\": {why}");
            assert_eq!(problems, [("main.items".to_owned(), said)]);
        }
    }

    #[test]
    fn context_must_have_each_name() {
        let (grants, _) = fitted(&tried(Filter::read_generic("tenant = $tenant")));
        assert!(ensure_bound(&grants, &[("tenant".to_owned(), 1.into())].into()).is_ok());
        let unbound = ensure_bound(&grants, &Context::new()).unwrap_err();
        assert!(unbound.told.starts_with("main.items: select needs a \"tenant\""), "{}", unbound.told);
        assert!(unbound.logged.contains("has no \"tenant\""), "{}", unbound.logged);
    }
}
