//! The tables and columns there are, and what each is served as.

use std::collections::{BTreeMap, HashMap};

use n6k_fusion_common::types::{self, Columns, Float, Type};
use tokio_postgres::{Client, Row};

use super::{Base, of_base, of_labels};

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    /// Its table's oid and its number there, as Postgres describes result columns.
    pub origin: (u32, i16),
    pub data_type: Type,
    /// Its own type, without a length: a cast to `varchar(3)` would cut a value that assignment refuses.
    pub pg_type: String,
    /// The Postgres type the column is cast to wherever it is read; `None` where it is read as it is. A domain
    /// over a scalar type always has one, even where Arrow holds its values.
    pub cast: Option<&'static str>,
    /// A numeric served as a double, which may not hold all its digits.
    pub narrows: bool,
    /// Whether its own type is; it is served as text if not, which a client has to ask for.
    pub is_supported: bool,
    pub nullable: bool,
}

impl Column {
    /// The cast that assigns to it. Postgres keeps 15 digits of a double cast straight to a numeric, and all in its text.
    pub fn assigned_as(&self) -> String {
        if self.narrows { format!("text::{}", self.pg_type) } else { self.pg_type.clone() }
    }
}

/// Those served, by `(schema, table)`.
pub type Tables = n6k_fusion_sql::Tables<Column>;

/// As they are served.
pub fn served(columns: &[Column]) -> Columns {
    let column = |c: &Column| match c.is_supported {
        true => types::Column::new(&c.name, c.data_type.clone(), c.nullable),
        false => types::Column::read_at_source(&c.name, &c.pg_type, c.nullable),
    };
    Columns::new(columns.iter().map(column).collect())
}

pub struct Described {
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
    /// Empty without one.
    pub primary_key: Vec<String>,
    pub unique_keys: Vec<Vec<String>>,
    /// Whether a row's `ctid` tells it from every other: not where a table has others beneath it.
    pub row_ids: bool,
    /// What the user has the privilege to do, of `PRIVILEGES`.
    pub allowed: [bool; 4],
    pub comment: Option<String>,
    pub column_comments: BTreeMap<String, String>,
}

/// The order `TABLES` gives them in. One of any column is enough.
pub const PRIVILEGES: [&str; 4] = ["select", "insert", "update", "delete"];

/// Those named, or all the user may read.
const TABLES: &str = "
SELECT c.oid, n.nspname::text, c.relname::text,
       c.relkind = 'r' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits h WHERE h.inhparent = c.oid),
       ARRAY[u.use AND pg_catalog.has_any_column_privilege(c.oid, 'SELECT'),
             u.use AND pg_catalog.has_any_column_privilege(c.oid, 'INSERT'),
             u.use AND pg_catalog.has_any_column_privilege(c.oid, 'UPDATE'),
             u.use AND pg_catalog.has_table_privilege(c.oid, 'DELETE')],
       pg_catalog.obj_description(c.oid, 'pg_class')
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     CROSS JOIN LATERAL (SELECT pg_catalog.has_schema_privilege(n.oid, 'USAGE')) AS u(use)
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND CASE
  WHEN $1::text[] IS NOT NULL THEN (n.nspname::text, c.relname::text) IN (SELECT * FROM unnest($1::text[], $2::text[]))
  ELSE NOT c.relispartition AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
       AND u.use AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
  END
ORDER BY n.nspname, c.relname";

/// A domain is described by its base type.
const COLUMNS: &str = "
SELECT a.attname::text,
       a.attnotnull,
       t.typtype = 'd',
       CASE WHEN b.typnamespace = 'pg_catalog'::regnamespace THEN b.typname::text ELSE '' END,
       CASE WHEN t.typtype = 'd' THEN t.typtypmod ELSE a.atttypmod END,
       a.attrelid,
       a.attnum,
       pg_catalog.format_type(a.atttypid, -1),
       CASE WHEN b.typtype = 'e' THEN ARRAY(
         SELECT e.enumlabel::text FROM pg_catalog.pg_enum e WHERE e.enumtypid = b.oid ORDER BY e.enumsortorder
       ) END,
       pg_catalog.col_description(a.attrelid, a.attnum)
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
JOIN pg_catalog.pg_type b ON b.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END
WHERE a.attrelid = ANY($1) AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attrelid, a.attnum";

const KEYS: &str = "
SELECT i.indisprimary, array_agg(a.attname::text ORDER BY k.n), i.indrelid
FROM pg_catalog.pg_index i
CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, n)
JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
WHERE i.indrelid = ANY($1) AND i.indisunique AND i.indisvalid AND i.indimmediate
  AND i.indpred IS NULL AND i.indexprs IS NULL AND k.n <= i.indnkeyatts
GROUP BY i.indexrelid, i.indisprimary, i.indrelid
ORDER BY i.indexrelid";

fn column(row: &Row) -> Column {
    let base: String = row.get(3);
    let labels: Option<Vec<String>> = row.get(8);
    let known = of_base(&base, row.get(4)).or_else(|| labels.as_deref().and_then(of_labels));
    let is_supported = known.is_some();
    let Base { of, cast, name } = match known {
        Some(known) => known,
        None => Base::AS_TEXT,
    };
    Column {
        name: row.get(0),
        origin: (row.get(5), row.get(6)),
        narrows: base == "numeric" && of == Type::Float(Float::F64),
        data_type: of,
        pg_type: row.get(7),
        cast: cast.or_else(|| if row.get(2) { name } else { None }),
        is_supported,
        nullable: !row.get::<_, bool>(1),
    }
}

/// `asked` (`(schema, table)`), or all the user may read, in three queries however many they are. Those that are not
/// there or have no columns are left out.
pub async fn describe(
    client: &Client,
    asked: Option<&[(String, String)]>,
) -> Result<Vec<Described>, tokio_postgres::Error> {
    let (schemas, names): (Option<Vec<&str>>, Option<Vec<&str>>) =
        asked.map(|asked| asked.iter().map(|(s, t)| (s.as_str(), t.as_str())).unzip()).unzip();
    let tables = client.query(TABLES, &[&schemas, &names]).await?;
    let oids: Vec<u32> = tables.iter().map(|row| row.get(0)).collect();
    let mut columns: HashMap<u32, Vec<Column>> = HashMap::new();
    let mut comments: HashMap<u32, BTreeMap<String, String>> = HashMap::new();
    for row in client.query(COLUMNS, &[&oids]).await? {
        columns.entry(row.get(5)).or_default().push(column(&row));
        if let Some(comment) = row.get(9) {
            comments.entry(row.get(5)).or_default().insert(row.get(0), comment);
        }
    }
    let mut keys: HashMap<u32, (Vec<String>, Vec<Vec<String>>)> = HashMap::new();
    for row in client.query(KEYS, &[&oids]).await? {
        let (primary, unique) = keys.entry(row.get(2)).or_default();
        if row.get(0) {
            *primary = row.get(1);
        } else {
            unique.push(row.get(1));
        }
    }
    let described = tables.iter().filter_map(|row| {
        let oid: u32 = row.get(0);
        let (primary_key, unique_keys) = keys.remove(&oid).unwrap_or_default();
        let columns = columns.remove(&oid)?;
        let allowed: Vec<bool> = row.get(4);
        Some(Described {
            schema: row.get(1),
            name: row.get(2),
            columns,
            primary_key,
            unique_keys,
            row_ids: row.get(3),
            allowed: allowed.try_into().expect("TABLES gives four"),
            comment: row.get(5),
            column_comments: comments.remove(&oid).unwrap_or_default(),
        })
    });
    Ok(described.collect())
}
