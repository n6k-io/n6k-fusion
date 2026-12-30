//! The tables a statement may name.

use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use n6k_fusion_core::Core;
use n6k_fusion_protocol::provider::{Provider as _, ROW_ID, Table};
use n6k_fusion_serving::error::LinkError;

/// The schema a name without one is of.
pub const SCHEMA: &str = "main";

pub struct Tables<'a> {
    pub core: &'a Core,
    pub all: Vec<Table>,
    /// The catalogs that cannot be used, and why.
    pub gone: &'a [(String, String)],
    /// The catalog of a name without one.
    pub default: Option<&'a str>,
}

impl<'a> Tables<'a> {
    pub fn new(core: &'a Core, gone: &'a [(String, String)], default: Option<&'a str>) -> Self {
        Self { core, all: core.tables(), gone, default }
    }

    pub fn has_catalog(&self, name: &str) -> bool {
        self.default == Some(name)
            || self.all.iter().any(|table| table.catalog.as_deref() == Some(name))
            || self.gone.iter().any(|(gone, _)| gone == name)
    }

    /// The table `named` is, whose parts are all given.
    pub fn found(
        &self,
        (catalog, schema, name): (&str, &str, &str),
        named: &dyn std::fmt::Display,
    ) -> Result<&Table, LinkError> {
        let found = self
            .all
            .iter()
            .find(|table| table.catalog.as_deref() == Some(catalog) && table.schema == schema && table.name == name);
        found.ok_or_else(|| match self.gone.iter().find(|(gone, _)| gone == catalog) {
            Some((_, why)) => LinkError::invalid_input(why.clone()),
            None => LinkError::refused(format!("the table {named}")),
        })
    }
}

/// The columns of `table` but its row id.
pub fn visible(table: &Table) -> SchemaRef {
    let fields = table.columns.fields().iter().filter(|f| f.name() != ROW_ID).cloned();
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}
