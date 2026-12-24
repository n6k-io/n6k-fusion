use duckdb::params;
use n6k_fusion_common::probe::{Failed, Failure, Found};

use crate::DuckDb;

const SEARCH: &str = "SELECT * FROM (
  SELECT schema_name, table_name AS name, false FROM duckdb_tables() WHERE database_name = $1
  UNION ALL
  SELECT schema_name, view_name, true FROM duckdb_views() WHERE database_name = $1 AND NOT internal
) WHERE name LIKE $2 ESCAPE '\\' AND ($3 IS NULL OR schema_name = $3)
ORDER BY 1, 2 LIMIT $4";

impl DuckDb {
    /// Whether `catalog` is one of its catalogs; `None` is the database itself.
    pub fn check(&self, catalog: Option<&str>) -> Result<(), Failed> {
        self.catalog_of(catalog).map(drop)
    }

    /// Each table and view of `catalog` whose name is `like`, of `schema` or of any, as `schema.name`.
    pub fn search(
        &self,
        catalog: Option<&str>,
        like: &str,
        limit: usize,
        schema: Option<&str>,
    ) -> Result<Vec<(Found, String)>, Failed> {
        let catalog = self.catalog_of(catalog)?;
        let other = |e: duckdb::Error| (Failure::Other, e.to_string());
        let connection = self.connection().map_err(|why| (Failure::Other, why))?;
        let mut statement = connection.prepare(SEARCH).map_err(other)?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = statement.query_map(params![catalog, like, schema, limit], |row| {
            let kind = if row.get::<_, bool>(2)? { Found::View } else { Found::Table };
            Ok((kind, format!("{}.{}", row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        });
        rows.map_err(other)?.collect::<Result<_, _>>().map_err(other)
    }

    fn catalog_of(&self, catalog: Option<&str>) -> Result<String, Failed> {
        let other = |why| (Failure::Other, why);
        let Some(catalog) = catalog else { return self.main_catalog().map_err(other) };
        match self.catalogs().map_err(other)?.iter().any(|known| known == catalog) {
            true => Ok(catalog.to_owned()),
            false => Err((Failure::NotFound, format!("it has no catalog {catalog:?}"))),
        }
    }
}
