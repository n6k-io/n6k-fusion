//! A grant's filter, which is its owner's own SQL. It is given to the database as it was written, in brackets, but for
//! each `$name`, which is a value beside the statement.

use n6k_fusion_common::grants;
use sqlparser::dialect::GenericDialect;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

use crate::{Dialect, Param, Params};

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
        Self::read_with(D::words(), sql)
    }

    /// As `read`, in a dialect of no database's: for people to read.
    pub fn read_generic(sql: &str) -> Result<Self, String> {
        Self::read_with(&GenericDialect {}, sql)
    }

    fn read_with(words: &dyn sqlparser::dialect::Dialect, sql: &str) -> Result<Self, String> {
        let words = Tokenizer::new(words, sql).with_unescape(false).tokenize_with_location();
        let words = words.map_err(|error| error.to_string())?;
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
