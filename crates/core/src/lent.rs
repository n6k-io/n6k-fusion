//! Rows a client sends for one statement, as the one table of a provider.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use futures::FutureExt;
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, GrantSpec, Provider, Table};
use n6k_fusion_protocol::substrait::proto::Rel;
use n6k_fusion_scan::{Expr, Scanned, ScannedRows, Source, SourceTable};

use crate::{Core, split};

const SCHEMA: &str = "main";
const TABLE: &str = "rows";

type Batch = arrow::record_batch::RecordBatch;

struct Rows {
    columns: Columns,
    sent: Arc<OnceLock<Sent>>,
}

struct Sent {
    batches: Vec<Batch>,
    _kept: Vec<RowReservation>,
}

#[async_trait]
impl Source for Rows {
    fn tables(&self) -> Vec<SourceTable> {
        vec![SourceTable {
            schema: SCHEMA.to_owned(),
            name: TABLE.to_owned(),
            columns: self.columns.clone(),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids: false,
            verbs: vec!["select".to_owned()],
            reading_can_fail: false,
            comment: None,
        }]
    }

    async fn scan(
        &self,
        _: &str,
        _: &str,
        columns: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let schema = self.columns.arrow();
        let wanted = columns.iter().map(|name| schema.index_of(name)).collect::<Result<Vec<_>, _>>();
        let sent = self.sent.get().ok_or_else(|| Error::invalid("rows are read before they are sent"))?;
        let batches = wanted.and_then(|wanted| sent.batches.iter().map(|batch| batch.project(&wanted)).collect());
        let batches = batches.map_err(|error| Error::invalid(error.to_string()))?;
        // `_kept` counts them.
        Ok(ScannedRows::Held { batches, shared: true })
    }
}

/// Rows that plans may read for as long as this lives.
pub struct Lent {
    core: Core,
    catalog: String,
    columns: Columns,
    sent: Arc<OnceLock<Sent>>,
}

impl Core {
    /// Rows of `columns`, which are yet to come.
    pub fn lend(&self, columns: Columns) -> Lent {
        static LENT: AtomicU64 = AtomicU64::new(0);
        let catalog = format!("n6k rows {}", LENT.fetch_add(1, Ordering::Relaxed));
        let sent = Arc::default();
        let provider = Scanned::new(Arc::new(Rows { columns: columns.clone(), sent: Arc::clone(&sent) }));
        let granted = provider.set_grants(vec![GrantSpec::new(SCHEMA, TABLE, "select", None)]);
        granted.now_or_never().expect("a source's are set at once").expect("it takes them");
        self.lent.lock().expect("lent lock poisoned").push((catalog.clone(), Arc::new(provider)));
        Lent { core: self.clone(), catalog, columns, sent }
    }

    pub(crate) fn is_lent(&self, catalog: &str) -> bool {
        self.lent.lock().expect("lent lock poisoned").iter().any(|(name, _)| name == catalog)
    }
}

impl Lent {
    /// They are `batches`, which `kept` counts.
    pub fn fill(&self, batches: Vec<Batch>, kept: Vec<RowReservation>) {
        let _ = self.sent.set(Sent { batches, _kept: kept });
    }

    pub fn is(&self, names: &[String]) -> bool {
        names.first() == Some(&self.catalog)
    }

    /// As a plan may read them.
    pub fn table(&self) -> Table {
        Table {
            catalog: Some(self.catalog.clone()),
            schema: SCHEMA.to_owned(),
            name: TABLE.to_owned(),
            columns: Arc::clone(self.columns.arrow()),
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

    /// What reads them.
    pub fn read(&self) -> Rel {
        split::read(vec![self.catalog.clone(), SCHEMA.to_owned(), TABLE.to_owned()], &self.columns)
    }
}

impl Drop for Lent {
    fn drop(&mut self) {
        self.core.lent.lock().expect("lent lock poisoned").retain(|(name, _)| *name != self.catalog);
    }
}
