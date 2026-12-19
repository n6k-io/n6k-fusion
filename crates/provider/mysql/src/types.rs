//! The tables and columns MySQL has, and what each is served as.

use std::collections::BTreeMap;

use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use n6k_fusion_core::types::{self, Columns, Type};
use n6k_fusion_sql::Served;

/// Databases of MySQL's own.
const SYSTEM: &str = "'mysql', 'sys', 'information_schema', 'performance_schema'";

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub data_type: Type,
    /// As MySQL names it, such as `int unsigned`.
    pub mysql_type: String,
    /// Whether its own type is; it is served as text if not, which a client has to ask for.
    pub is_supported: bool,
    pub nullable: bool,
}

impl Served for Column {
    fn name(&self) -> &str {
        &self.name
    }

    fn data_type(&self) -> &Type {
        &self.data_type
    }

    fn is_supported(&self) -> bool {
        self.is_supported
    }

    fn is_cast(&self) -> bool {
        false
    }
}

/// The columns of each `(database, table)` served.
pub type Tables = n6k_fusion_sql::Tables<Column>;

pub fn served(columns: &[Column]) -> Columns {
    let column = |c: &Column| match c.is_supported {
        true => types::Column::new(&c.name, c.data_type.clone(), c.nullable),
        false => types::Column::read_at_source(&c.name, &c.mysql_type, c.nullable),
    };
    Columns::new(columns.iter().map(column).collect())
}

/// What a column of `data_type` (`int`), as `column_type` (`int unsigned`) has it, is served as.
fn type_of(data_type: &str, column_type: &str, precision: Option<u64>, scale: Option<u64>) -> Option<Type> {
    let unsigned = column_type.contains("unsigned");
    let int = |signed: &str| Some(if unsigned { format!("U{signed}") } else { signed.to_owned() });
    let name = match data_type {
        "tinyint" => int("TINYINT")?,
        "smallint" | "year" => int("SMALLINT")?,
        "mediumint" | "int" => int("INTEGER")?,
        "bigint" => int("BIGINT")?,
        "float" => "FLOAT".to_owned(),
        "double" => "DOUBLE".to_owned(),
        "decimal" => format!("DECIMAL({},{})", precision?, scale?),
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set" => "VARCHAR".to_owned(),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => "BLOB".to_owned(),
        "date" => "DATE".to_owned(),
        "datetime" => "TIMESTAMP".to_owned(),
        "timestamp" => "TIMESTAMPTZ".to_owned(),
        "json" => "JSON".to_owned(),
        _ => return None,
    };
    name.parse().ok()
}

pub struct Described {
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
    pub primary_key: Vec<String>,
    pub unique_keys: Vec<Vec<String>>,
}

/// The tables and views the user may see, of every database but MySQL's own.
pub async fn describe(conn: &mut Conn) -> mysql_async::Result<Vec<Described>> {
    let mut found: BTreeMap<(String, String), Described> = BTreeMap::new();
    type ColumnRow = (String, String, String, String, String, Option<u64>, Option<u64>, String);
    let columns: Vec<ColumnRow> = conn
        .query(format!(
            "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, \
             IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA NOT IN ({SYSTEM}) \
             ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
        ))
        .await?;
    for (schema, name, column, data_type, column_type, precision, scale, nullable) in columns {
        let parsed = type_of(&data_type, &column_type, precision, scale);
        let column = Column {
            name: column,
            is_supported: parsed.is_some(),
            data_type: parsed.unwrap_or(Type::Text),
            mysql_type: column_type,
            nullable: nullable == "YES",
        };
        let table = found.entry((schema.clone(), name.clone())).or_insert_with(|| Described {
            schema,
            name,
            columns: Vec::new(),
            primary_key: Vec::new(),
            unique_keys: Vec::new(),
        });
        table.columns.push(column);
    }
    let keys: Vec<(String, String, String, String)> = conn
        .query(format!(
            "SELECT k.TABLE_SCHEMA, k.TABLE_NAME, k.CONSTRAINT_NAME, k.COLUMN_NAME \
             FROM information_schema.KEY_COLUMN_USAGE AS k JOIN information_schema.TABLE_CONSTRAINTS AS c \
             USING (CONSTRAINT_SCHEMA, CONSTRAINT_NAME, TABLE_SCHEMA, TABLE_NAME) \
             WHERE c.CONSTRAINT_TYPE IN ('PRIMARY KEY', 'UNIQUE') AND k.TABLE_SCHEMA NOT IN ({SYSTEM}) \
             ORDER BY k.TABLE_SCHEMA, k.TABLE_NAME, k.CONSTRAINT_NAME, k.ORDINAL_POSITION"
        ))
        .await?;
    let mut last = None;
    for (schema, name, constraint, column) in keys {
        let Some(table) = found.get_mut(&(schema.clone(), name.clone())) else {
            continue;
        };
        let this = (schema, name, constraint);
        if this.2 == "PRIMARY" {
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
