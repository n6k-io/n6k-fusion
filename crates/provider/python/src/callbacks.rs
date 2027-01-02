use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use n6k_fusion_common::types::Columns;
use n6k_fusion_protocol::provider::{Error, ErrorKind, Param, RpcSignature};
use n6k_fusion_scan::hint::{FilterHint, HintValue};
use n6k_fusion_scan::{Deleter, Inserter, Merger, Rows, Rpc, ScannedRows, Updater};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyString};

use crate::convert::{Expected, call, call_for_batches, call_for_scan, failed, logged};
use crate::function::{FunctionDatabase, FunctionTable, TableFunction, select};
use crate::rows::PyRows;
use crate::rpc::PyRpc;
use crate::scan::{ScanDatabase, ScanTable, Scanner, Writes};
use crate::schema::PySchema;

/// `function()`, or with `scans` `function(columns, filters)`.
struct PyTableFunction {
    function: Py<PyAny>,
    returns: Expected,
    scans: bool,
}

impl TableFunction for PyTableFunction {
    fn batches(&self, columns: &[String], filters: Vec<FilterHint>) -> Result<ScannedRows, Error> {
        let upstream = |why: String| Error::new(ErrorKind::Upstream, why);
        let told = |e: PyErr| failed(ErrorKind::Upstream, &e);
        if !self.scans {
            let (batches, shared) =
                Python::attach(|py| call_for_scan(py, &self.function, &self.returns)).map_err(told)?;
            return Ok(ScannedRows::Held { batches: select(batches, columns).map_err(upstream)?, shared });
        }
        let expected = self.returns.of(columns).map_err(upstream)?;
        Python::attach(|py| {
            let filters = filters_for_python(py, filters)?;
            call_for_batches(py, &self.function, (columns.to_vec(), filters), &expected)
        })
        .map(ScannedRows::from)
        .map_err(told)
    }
}

/// `(column, op, value)` each.
fn filters_for_python(
    py: Python<'_>,
    filters: Vec<FilterHint>,
) -> PyResult<Vec<(String, &'static str, Bound<'_, PyAny>)>> {
    filters
        .into_iter()
        .map(|f| {
            let value = match f.value {
                HintValue::Int(v) => v.into_pyobject(py)?.into_any(),
                HintValue::Float(v) => v.into_pyobject(py)?.into_any(),
                HintValue::Str(v) => PyString::new(py, &v).into_any(),
                HintValue::Bool(v) => PyBool::new(py, v).to_owned().into_any(),
            };
            Ok((f.column, f.op, value))
        })
        .collect()
}

/// `function(rows: Rows)`.
struct PyInserter {
    function: Py<PyAny>,
}

impl Inserter for PyInserter {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, schema, batches)?,))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }
}

/// `function(rows: Rows, columns: list[str])`, `function(keys: Rows)`.
struct PyWriteFunction {
    function: Py<PyAny>,
}

impl Updater for PyWriteFunction {
    fn update(&self, rows: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, rows, batches)?, columns))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }
}

impl Deleter for PyWriteFunction {
    fn delete(&self, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, keys, batches)?,))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }
}

/// `function(inserts: Rows, updates: Rows, columns: list[str], deletes: Rows)`.
impl Merger for PyWriteFunction {
    fn merge(&self, inserts: Rows, updates: Rows, columns: Vec<String>, deletes: Rows) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            let given = |rows: Rows| rows_for_python(py, rows.schema, rows.batches);
            call(py, &self.function, (given(inserts)?, given(updates)?, columns, given(deletes)?))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }
}

fn rows_for_python(py: Python<'_>, schema: SchemaRef, batches: Vec<RecordBatch>) -> PyResult<Py<PyRows>> {
    let columns = Columns::try_from(schema.as_ref()).map_err(|e| PyValueError::new_err(e.to_string()))?;
    Py::new(py, PyRows { columns, batches })
}

/// `scan(schema, table, columns, filters)`, `insert(schema, table, rows)`,
/// `update(schema, table, rows, columns)`, `delete(schema, table, keys)`,
/// `merge(schema, table, inserts, updates, columns, deletes)`.
struct PyScanner {
    tables: HashMap<(String, String), Columns>,
    scan: Py<PyAny>,
    insert: Option<Py<PyAny>>,
    update: Option<Py<PyAny>>,
    delete: Option<Py<PyAny>>,
    merge: Option<Py<PyAny>>,
}

impl Scanner for PyScanner {
    fn scan(
        &self,
        schema: &str,
        table: &str,
        columns: Vec<String>,
        filters: Vec<FilterHint>,
    ) -> Result<Vec<RecordBatch>, Error> {
        let upstream = |why: String| Error::new(ErrorKind::Upstream, why);
        let all = self.tables.get(&(schema.to_owned(), table.to_owned()));
        let all = all.ok_or_else(|| upstream("no such table".to_owned()))?;
        let expected = Expected { what: format!("{schema}.{table}: scan"), columns: all.clone() }.of(&columns);
        let expected = expected.map_err(upstream)?;
        Python::attach(|py| -> PyResult<Vec<RecordBatch>> {
            let hints = filters_for_python(py, filters)?;
            call_for_batches(py, &self.scan, (schema, table, columns, hints), &expected)
        })
        .map_err(|e| failed(ErrorKind::Upstream, &e))
    }

    fn insert(&self, schema: &str, table: &str, rows: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let insert = self.insert.as_ref().ok_or("this database takes no inserts")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, insert, (schema, table, rows_for_python(py, rows, batches)?))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }

    fn update(
        &self,
        schema: &str,
        table: &str,
        rows: SchemaRef,
        batches: Vec<RecordBatch>,
        columns: Vec<String>,
    ) -> Result<(), String> {
        let update = self.update.as_ref().ok_or("this database takes no updates")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, update, (schema, table, rows_for_python(py, rows, batches)?, columns))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }

    fn delete(&self, schema: &str, table: &str, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let delete = self.delete.as_ref().ok_or("this database takes no deletes")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, delete, (schema, table, rows_for_python(py, keys, batches)?))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }

    fn merge(
        &self,
        schema: &str,
        table: &str,
        inserts: Rows,
        updates: Rows,
        columns: Vec<String>,
        deletes: Rows,
    ) -> Result<(), String> {
        let merge = self.merge.as_ref().ok_or("this database takes no merges")?;
        Python::attach(|py| -> PyResult<()> {
            let given = |rows: Rows| rows_for_python(py, rows.schema, rows.batches);
            call(py, merge, (schema, table, given(inserts)?, given(updates)?, columns, given(deletes)?))?;
            Ok(())
        })
        .map_err(|e| logged(&e))
    }
}

/// `tables`: `(schema, table, schema, primary keys)`.
pub fn scan_database(
    tables: Vec<(String, String, Py<PySchema>, Vec<String>)>,
    scan: Py<PyAny>,
    insert: Option<Py<PyAny>>,
    update: Option<Py<PyAny>>,
    delete: Option<Py<PyAny>>,
    merge: Option<Py<PyAny>>,
) -> ScanDatabase {
    let tables = tables
        .into_iter()
        .map(|(schema, name, declared, primary_keys)| {
            let columns = declared.get().columns.clone();
            ScanTable { schema, name, columns, primary_keys }
        })
        .collect::<Vec<_>>();
    let columns = tables.iter().map(|t| ((t.schema.clone(), t.name.clone()), t.columns.clone())).collect();
    let writes =
        Writes { insert: insert.is_some(), update: update.is_some(), delete: delete.is_some(), merge: merge.is_some() };
    let scanner = Arc::new(PyScanner { tables: columns, scan, insert, update, delete, merge });
    ScanDatabase::new(tables, scanner, writes)
}

#[pyclass(name = "FunctionDatabase")]
pub struct PyFunctionDatabase {
    pub inner: Arc<FunctionDatabase>,
}

#[pymethods]
impl PyFunctionDatabase {
    #[new]
    fn new() -> Self {
        Self { inner: Arc::default() }
    }

    #[pyo3(signature = (schema, name, returns, primary_keys, function, on_insert = None, on_update = None, on_delete = None, on_merge = None, scans = false, comment = None))]
    #[allow(clippy::too_many_arguments)]
    fn add_table(
        &self,
        schema: &str,
        name: &str,
        returns: &PySchema,
        primary_keys: Vec<String>,
        function: Py<PyAny>,
        on_insert: Option<Py<PyAny>>,
        on_update: Option<Py<PyAny>>,
        on_delete: Option<Py<PyAny>>,
        on_merge: Option<Py<PyAny>>,
        scans: bool,
        comment: Option<String>,
    ) -> PyResult<()> {
        let columns = returns.columns.clone();
        let returns = Expected { what: format!("{schema}.{name}"), columns: columns.clone() };
        let table = FunctionTable {
            columns,
            primary_keys,
            function: Arc::new(PyTableFunction { function, returns, scans }),
            inserter: on_insert.map(|function| Arc::new(PyInserter { function }) as Arc<dyn Inserter>),
            updater: on_update.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Updater>),
            deleter: on_delete.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Deleter>),
            merger: on_merge.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Merger>),
            comment: comment.filter(|comment| !comment.is_empty()),
        };
        self.inner.add_table(schema, name, table).map_err(PyValueError::new_err)
    }

    fn remove_table(&self, schema: &str, name: &str) {
        self.inner.remove_table(schema, name);
    }

    fn has_rpc(&self, schema: &str, name: &str) -> bool {
        self.inner.has_rpc(schema, name)
    }

    /// What is then changed in either is not in the other.
    fn copy(&self) -> Self {
        Self { inner: Arc::new(self.inner.as_ref().clone()) }
    }

    /// `params`: `(name, DuckDB type, default SQL text or None)`.
    #[pyo3(signature = (schema, name, params, returns, function, comment = None))]
    fn add_rpc(
        &self,
        schema: &str,
        name: &str,
        params: Vec<(String, String, Option<String>)>,
        returns: &PySchema,
        function: Py<PyAny>,
        comment: Option<String>,
    ) -> PyResult<()> {
        let comment = comment.filter(|comment| !comment.is_empty());
        let supported = returns.columns.clone().supported();
        let columns = supported.map_err(|e| PyValueError::new_err(format!("{}: {}", e.column, e.error)))?;
        let returns = Expected { what: format!("rpc {schema}.{name}"), columns };
        let params = params.into_iter().map(|(name, type_name, default)| Param { name, type_name, default }).collect();
        let rpc = Rpc {
            signature: RpcSignature { schema: schema.to_owned(), name: name.to_owned(), params, comment },
            function: Arc::new(PyRpc { function: Arc::new(function), returns: Arc::new(returns) }),
        };
        self.inner.add_rpc(rpc).map_err(PyValueError::new_err)
    }
}
