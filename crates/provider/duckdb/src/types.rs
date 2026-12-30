//! The tables and columns of a catalog, and what each is served as.

use std::collections::BTreeMap;

use duckdb::Connection;
use n6k_fusion_common::types::{self, Columns, Type};
use n6k_fusion_sql::Served;

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub data_type: Type,
    /// Its type as DuckDB names it.
    pub duck_type: String,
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

/// As they are served.
pub fn served(columns: &[Column]) -> Columns {
    let column = |c: &Column| match c.is_supported {
        true => types::Column::new(&c.name, c.data_type.clone(), c.nullable),
        false => types::Column::read_at_source(&c.name, &c.duck_type, c.nullable),
    };
    Columns::new(columns.iter().map(column).collect())
}

pub struct Described {
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
    pub primary_key: Vec<String>,
    pub unique_keys: Vec<Vec<String>>,
    /// A table, not a view.
    pub is_table: bool,
    pub comment: Option<String>,
    pub column_comments: BTreeMap<String, String>,
}

/// The tables and views of `catalog`.
pub fn describe(connection: &Connection, catalog: &str) -> duckdb::Result<Vec<Described>> {
    let mut found: BTreeMap<(String, String), Described> = BTreeMap::new();
    let mut columns = connection.prepare(
        "SELECT schema_name, table_name, column_name, data_type, is_nullable, comment FROM duckdb_columns() \
         WHERE database_name = ? AND NOT internal ORDER BY schema_name, table_name, column_index",
    )?;
    let mut rows = columns.query([catalog])?;
    while let Some(row) = rows.next()? {
        let (schema, name): (String, String) = (row.get(0)?, row.get(1)?);
        let duck_type: String = row.get(3)?;
        let parsed = duck_type.parse::<Type>().ok();
        let column = Column {
            name: row.get(2)?,
            is_supported: parsed.is_some(),
            data_type: parsed.unwrap_or(Type::Text),
            duck_type,
            nullable: row.get(4)?,
        };
        let key = (schema.clone(), name.clone());
        let table = found.entry(key).or_insert_with(|| Described {
            schema,
            name,
            columns: Vec::new(),
            primary_key: Vec::new(),
            unique_keys: Vec::new(),
            is_table: false,
            comment: None,
            column_comments: BTreeMap::new(),
        });
        if let Some(comment) = row.get::<_, Option<String>>(5)?.filter(|comment| !comment.is_empty()) {
            table.column_comments.insert(column.name.clone(), comment);
        }
        table.columns.push(column);
    }
    let mut tables = connection.prepare(
        "SELECT schema_name, table_name, true, comment FROM duckdb_tables() WHERE database_name = ? AND NOT internal \
         UNION ALL \
         SELECT schema_name, view_name, false, comment FROM duckdb_views() WHERE database_name = ? AND NOT internal",
    )?;
    let mut rows = tables.query([catalog, catalog])?;
    while let Some(row) = rows.next()? {
        if let Some(table) = found.get_mut(&(row.get(0)?, row.get(1)?)) {
            table.is_table = row.get(2)?;
            table.comment = row.get::<_, Option<String>>(3)?.filter(|comment| !comment.is_empty());
        }
    }
    let mut keys = connection.prepare(
        "SELECT schema_name, table_name, constraint_index, constraint_type = 'PRIMARY KEY', \
         unnest(constraint_column_names) FROM duckdb_constraints() \
         WHERE database_name = ? AND constraint_type IN ('PRIMARY KEY', 'UNIQUE') \
         ORDER BY schema_name, table_name, constraint_index",
    )?;
    let mut rows = keys.query([catalog])?;
    let mut last = None;
    while let Some(row) = rows.next()? {
        let (schema, name, index, primary): (String, String, i64, bool) =
            (row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?);
        let column: String = row.get(4)?;
        let Some(table) = found.get_mut(&(schema.clone(), name.clone())) else {
            continue;
        };
        let this = (schema, name, index);
        if primary {
            table.primary_key.push(column);
        } else if last.as_ref() == Some(&this) {
            table.unique_keys.last_mut().expect("a key was begun").push(column);
        } else {
            table.unique_keys.push(vec![column]);
        }
        last = Some(this);
    }
    Ok(found.into_values().collect())
}
