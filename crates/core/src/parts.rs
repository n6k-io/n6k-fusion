//! What is left of a plan that was split reads: what its parts give, and tables whose rows are filtered here.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::plan;
use n6k_fusion_protocol::provider::{Declared, Error, ErrorKind, Rows, Transaction};
use n6k_fusion_protocol::substrait::proto::{self, PlanRel, Rel, RelRoot, plan_rel};
use n6k_fusion_scan::{Expr, ScannedRows, Source, SourceTable};
use tokio::sync::Mutex as AsyncMutex;

use crate::split::unqualify;

/// `None` once it has ended.
pub type Shared = Arc<AsyncMutex<Option<Box<dyn Transaction>>>>;

pub fn over() -> Error {
    Error::new(ErrorKind::Transaction, "the transaction has ended")
}

/// The plan of one relation, whose tables are named in full, as `of` is but for its relations.
pub fn plan(
    mut relation: Rel,
    names: Vec<String>,
    declared: &[Declared],
    of: &proto::Plan,
) -> Result<proto::Plan, Error> {
    plan::walk_relation(&mut relation, declared, unqualify)?;
    let root = plan_rel::RelType::Root(RelRoot { input: Some(relation), names });
    let relations = vec![PlanRel { rel_type: Some(root) }];
    Ok(proto::Plan { relations, extensions: declared.to_vec(), ..of.clone() })
}

pub struct Reading {
    pub schema: String,
    pub name: String,
    pub columns: Columns,
    pub provider: String,
    /// For its errors.
    pub tables: Vec<String>,
    pub on: Shared,
    /// What its provider is asked for.
    pub asked: Box<proto::Plan>,
    /// The rows of `asked` that are there to be read already. It is asked again for whoever reads them after.
    pub first: Mutex<Option<Rows>>,
}

pub struct Readings(pub Vec<Reading>);

#[async_trait]
impl Source for Readings {
    fn tables(&self) -> Vec<SourceTable> {
        let table = |reading: &Reading| SourceTable {
            schema: reading.schema.clone(),
            name: reading.name.clone(),
            columns: reading.columns.clone(),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids: false,
            verbs: vec!["select".to_owned()],
            reading_can_fail: false,
            comment: None,
        };
        self.0.iter().map(table).collect()
    }

    async fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: &[String],
        _: &[Expr],
        _: Option<&Expr>,
    ) -> Result<ScannedRows, Error> {
        let reading = self.0.iter().find(|of| of.schema == schema && of.name == table);
        let reading = reading.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, table])))?;
        // Of what its provider gives, the places of what is wanted.
        let place = |name: &String| reading.columns.iter().position(|column| column.name == *name);
        let (plan, given) = ((*reading.asked).clone(), reading.columns.clone());
        let places: Vec<usize> = columns.iter().filter_map(place).collect();
        let first = reading.first.lock().expect("first lock poisoned").take();
        let rows = match first {
            Some(rows) => rows,
            None => {
                let mut on = reading.on.lock().await;
                on.as_mut().ok_or_else(over)?.read(plan).await.map_err(|error| reading.said(error))?
            }
        };
        let (name, tables) = (reading.provider.clone(), reading.tables.clone());
        let rows = rows.batches.map(move |batch| {
            let batch = batch.map_err(|error| crate::of_provider(&name, &tables, error))?;
            let batch = given.fit(&batch)?;
            batch.project(&places).map_err(|error| Error::new(ErrorKind::Internal, error.to_string()))
        });
        Ok(ScannedRows::Stream(rows.boxed()))
    }
}

impl Reading {
    fn said(&self, error: Error) -> Error {
        crate::of_provider(&self.provider, &self.tables, error)
    }
}
