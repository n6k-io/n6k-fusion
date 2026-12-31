//! The tables and columns a catalog has, and what each is served as.

use std::collections::BTreeMap;

use n6k_fusion_common::types::{self, Columns, Type};
use n6k_fusion_sql::Served;

use super::of_databricks;

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub data_type: Type,
    /// As Databricks names it, such as `array<int>`.
    pub named: String,
    /// Whether its own type is; it is served as text if not, which a client has to ask for.
    pub is_supported: bool,
    pub nullable: bool,
}

impl Served for Column {
    fn name(&self) -> &str {
        &self.name
    }

    fn is_supported(&self) -> bool {
        self.is_supported
    }
}

/// The columns of each `(schema, table)` served.
pub type Tables = n6k_fusion_sql::Tables<Column>;

pub fn served(columns: &[Column]) -> Columns {
    let column = |c: &Column| match c.is_supported {
        true => types::Column::new(&c.name, c.data_type.clone(), c.nullable),
        false => types::Column::read_at_source(&c.name, &c.named, c.nullable),
    };
    Columns::new(columns.iter().map(column).collect())
}

pub struct Described {
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
    pub comment: Option<String>,
    pub column_comments: BTreeMap<String, String>,
}

/// Of each: its schema, table, name, type, whether it is nullable, and comment.
pub const COLUMNS: &str = "SELECT table_schema, table_name, column_name, full_data_type, is_nullable, comment \
                           FROM information_schema.columns WHERE table_schema <> 'information_schema' \
                           ORDER BY table_schema, table_name, ordinal_position";

/// Of each: its schema, name and comment.
pub const TABLES: &str = "SELECT table_schema, table_name, comment FROM information_schema.tables \
                          WHERE table_schema <> 'information_schema' ORDER BY table_schema, table_name";

fn column(name: String, named: String, nullable: bool) -> Column {
    let of = of_databricks(&named);
    Column { name, is_supported: of.is_some(), data_type: of.unwrap_or(Type::Text), named, nullable }
}

impl Described {
    fn push(&mut self, column: Column, comment: Option<String>) {
        if let Some(comment) = comment.filter(|comment| !comment.is_empty()) {
            self.column_comments.insert(column.name.clone(), comment);
        }
        self.columns.push(column);
    }

    /// Of what `DESCRIBE TABLE` gives: the name, type and comment of each column, then of what else there is of it.
    pub fn describe(&mut self, rows: Vec<[Option<String>; 3]>) {
        for [name, named, comment] in rows {
            let (Some(name), Some(named)) = (name, named) else { break };
            if name.is_empty() || name.starts_with('#') {
                break;
            }
            self.push(column(name, named, true), comment);
        }
    }
}

/// Of what `TABLES` and `COLUMNS` give. A table that is shared with the workspace has no columns there until it is first
/// described.
pub fn described(tables: Vec<[Option<String>; 3]>, columns: Vec<[Option<String>; 6]>) -> Vec<Described> {
    let mut found: BTreeMap<(String, String), Described> = BTreeMap::new();
    for [schema, name, comment] in tables {
        let (Some(schema), Some(name)) = (schema, name) else { continue };
        let comment = comment.filter(|comment| !comment.is_empty());
        let key = (schema.clone(), name.clone());
        found.insert(key, Described { schema, name, columns: Vec::new(), comment, column_comments: BTreeMap::new() });
    }
    for [schema, table, name, named, nullable, comment] in columns {
        let (Some(schema), Some(table), Some(name), Some(named)) = (schema, table, name, named) else { continue };
        if let Some(table) = found.get_mut(&(schema, table)) {
            table.push(column(name, named, nullable.as_deref() != Some("NO")), comment);
        }
    }
    found.into_values().collect()
}
