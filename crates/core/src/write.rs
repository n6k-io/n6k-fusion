//! What the server hands a database to run.

use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{Field, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema};
use datafusion::error::Result;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;

use crate::database::Grant;
use crate::memory::RowReservation;

pub enum Plan {
    Read(LogicalPlan),
    Write(Box<Write>),
}

pub enum Output {
    /// Of a read, or of a write that was to return what it wrote.
    Rows(SendableRecordBatchStream),
    /// How many rows were written.
    Count(usize),
}

#[derive(Clone, Debug)]
pub struct Rows {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    /// What counts them in the client's memory.
    pub kept: Vec<Arc<RowReservation>>,
}

impl Rows {
    pub fn new(schema: SchemaRef, batches: Vec<RecordBatch>, kept: RowReservation) -> Self {
        Self { schema, batches, kept: vec![Arc::new(kept)] }
    }

    pub fn count(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

/// How a write's expressions qualify the columns of the table it writes.
pub const TARGET: &str = "target";
/// And those of its source, which are `c0, c1, …`.
pub const SOURCE: &str = "source";
/// The last column of what a MERGE returns: `INSERT`, `UPDATE` or `DELETE`.
pub const MERGE_ACTION: &str = "merge_action";

/// A `BIGINT` column of the tables that have `row_ids`, which a client names a row by for the rest of its transaction.
pub const ROW_ID: &str = "rowid";

pub struct Write {
    pub schema: String,
    pub table: String,
    /// It is of one statement with the write before it, of the same table: a MERGE whose values the client works out
    /// comes as a write for each clause. They change different rows.
    pub continues: bool,
    /// Another write of the same statement comes after it.
    pub more: bool,
    pub action: Action,
    /// UPDATE and DELETE: which rows, or which pairs of a row and a source's. MERGE: its `ON`.
    pub condition: Option<Expr>,
    pub source: Option<Source>,
    /// Answer with each row written, whole, in the table's schema, and for a MERGE `MERGE_ACTION`. A DELETE's are
    /// as they were.
    pub returning: bool,
    /// The rows the client may know of, and so reach.
    pub select: Grant,
    /// Those of them it may change.
    pub update: Grant,
    pub delete: Grant,
    /// What a new row must be, and a changed one.
    pub insert_check: Grant,
    pub update_check: Grant,
}

impl Write {
    pub fn name(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}

pub enum Source {
    /// A read of this database's own, which it `can_run`.
    Plan(LogicalPlan),
    Rows(Rows),
}

pub enum Action {
    /// Each names the column its place in the source sets. Without a source, one row of defaults.
    Insert(Vec<String>),
    Update(Vec<(String, Expr)>),
    Delete,
    /// For each pair, and each row without one, the first that fits.
    Merge(Vec<When>),
}

pub struct When {
    pub matched: Matched,
    pub condition: Option<Expr>,
    pub then: Then,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Matched {
    Both,
    /// A row of the source's that no row of the table meets.
    SourceOnly,
    TargetOnly,
}

pub enum Then {
    Insert(Vec<(String, Expr)>),
    Update(Vec<(String, Expr)>),
    Delete,
    Nothing,
}

/// `expr` typed and simplified as DataFusion does a plan's.
pub fn coerced(expr: Expr, schema: &Arc<DFSchema>) -> Result<Expr> {
    let context = SimplifyContext::builder().with_schema(Arc::clone(schema)).with_current_time().build();
    let simplifier = ExprSimplifier::new(context);
    simplifier.simplify(simplifier.coerce(expr, schema)?)
}

/// `values` as a column takes them: one that does not fit is an error.
pub fn fitted(values: &ArrayRef, field: &Field) -> Result<ArrayRef> {
    let options = CastOptions { safe: false, ..Default::default() };
    Ok(cast_with_options(values, field.data_type(), &options)?)
}

/// `expr` over the columns of `schema`, typed and simplified as DataFusion does a plan's.
pub fn typed(expr: &Expr, schema: &SchemaRef) -> Result<Expr> {
    let schema = Arc::new(DFSchema::try_from(schema.as_ref().clone())?);
    let expr = expr.clone().transform(|e| match e {
        Expr::Column(c) => Ok(Transformed::yes(Expr::Column(Column::from_name(c.name)))),
        other => Ok(Transformed::no(other)),
    })?;
    coerced(expr.data, &schema)
}
