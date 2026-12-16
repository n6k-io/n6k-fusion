use std::sync::{Arc, Mutex};

use arrow::ffi_stream::FFI_ArrowArrayStream;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::convert::try_schema_from_ipc_buffer;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchIterator};
use n6k_fusion_core::database::{Deleter, Inserter, Merger, Param, Rpc, RpcFunction, Updater};
use n6k_fusion_core::write::Rows;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyCapsule, PyDict, PyString};
use rmpv::Value;

use crate::convert::{call, call_for_batches, to_python};
use crate::function::{FunctionDatabase, FunctionTable, TableFunction};
use crate::scan::{FilterHint, HintValue, ScanDatabase, ScanTable, Scanner, Writes};

struct PyTableFunction {
    function: Py<PyAny>,
}

impl TableFunction for PyTableFunction {
    fn batches(&self) -> Result<Vec<RecordBatch>, String> {
        Python::attach(|py| call_for_batches(py, &self.function, ())).map_err(|e| e.to_string())
    }
}

/// Rows for Python, read once through the Arrow PyCapsule interface (`pa.table(stream)`).
#[pyclass(name = "ArrowStream")]
struct PyArrowStream {
    stream: Mutex<Option<FFI_ArrowArrayStream>>,
}

#[pymethods]
impl PyArrowStream {
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let stream = self
            .stream
            .try_lock()
            .ok()
            .and_then(|mut s| s.take())
            .ok_or_else(|| PyValueError::new_err("this stream was already read"))?;
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

/// `function(rows: ArrowStream)`.
struct PyInserter {
    function: Py<PyAny>,
}

impl Inserter for PyInserter {
    fn insert(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, schema, batches)?,))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

/// `function(rows: ArrowStream, columns: list[str])`, `function(keys: ArrowStream)`.
struct PyWriteFunction {
    function: Py<PyAny>,
}

impl Updater for PyWriteFunction {
    fn update(&self, rows: SchemaRef, batches: Vec<RecordBatch>, columns: Vec<String>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, rows, batches)?, columns))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

impl Deleter for PyWriteFunction {
    fn delete(&self, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            call(py, &self.function, (rows_for_python(py, keys, batches)?,))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

/// `function(inserts: ArrowStream, updates: ArrowStream, columns: list[str], deletes: ArrowStream)`.
impl Merger for PyWriteFunction {
    fn merge(&self, inserts: Rows, updates: Rows, columns: Vec<String>, deletes: Rows) -> Result<(), String> {
        Python::attach(|py| -> PyResult<()> {
            let given = |rows: Rows| rows_for_python(py, rows.schema, rows.batches);
            call(py, &self.function, (given(inserts)?, given(updates)?, columns, given(deletes)?))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

fn rows_for_python(py: Python<'_>, schema: SchemaRef, batches: Vec<RecordBatch>) -> PyResult<Py<PyArrowStream>> {
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    Py::new(
        py,
        PyArrowStream {
            stream: Mutex::new(Some(FFI_ArrowArrayStream::new(Box::new(reader)))),
        },
    )
}

/// `scan(schema, table, columns, filters) -> pa.Table`, `insert(schema, table, rows)`,
/// `update(schema, table, rows, columns)`, `delete(schema, table, keys)`,
/// `merge(schema, table, inserts, updates, columns, deletes)`.
struct PyScanner {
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
    ) -> Result<Vec<RecordBatch>, String> {
        Python::attach(|py| -> PyResult<Vec<RecordBatch>> {
            let hints = filters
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
                .collect::<PyResult<Vec<_>>>()?;
            call_for_batches(py, &self.scan, (schema, table, columns, hints))
        })
        .map_err(|e| e.to_string())
    }

    fn insert(&self, schema: &str, table: &str, rows: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let insert = self.insert.as_ref().ok_or("this database takes no inserts")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, insert, (schema, table, rows_for_python(py, rows, batches)?))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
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
        .map_err(|e| e.to_string())
    }

    fn delete(&self, schema: &str, table: &str, keys: SchemaRef, batches: Vec<RecordBatch>) -> Result<(), String> {
        let delete = self.delete.as_ref().ok_or("this database takes no deletes")?;
        Python::attach(|py| -> PyResult<()> {
            call(py, delete, (schema, table, rows_for_python(py, keys, batches)?))?;
            Ok(())
        })
        .map_err(|e| e.to_string())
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
        .map_err(|e| e.to_string())
    }
}

/// `function(kwargs: dict) -> pa.Table`.
struct PyRpc {
    function: Py<PyAny>,
    returns: SchemaRef,
}

impl RpcFunction for PyRpc {
    fn call(&self, args: Vec<(String, Value)>) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
        let batches = Python::attach(|py| -> PyResult<Vec<RecordBatch>> {
            let kwargs = PyDict::new(py);
            for (name, value) in &args {
                kwargs.set_item(name, to_python(py, value)?)?;
            }
            call_for_batches(py, &self.function, (kwargs,))
        });
        Ok((Arc::clone(&self.returns), batches.map_err(|e| e.to_string())?))
    }
}

/// `tables`: `(schema, table, schema IPC, primary keys)`.
pub fn scan_database(
    tables: Vec<(String, String, Vec<u8>, Vec<String>)>,
    scan: Py<PyAny>,
    insert: Option<Py<PyAny>>,
    update: Option<Py<PyAny>>,
    delete: Option<Py<PyAny>>,
    merge: Option<Py<PyAny>>,
) -> PyResult<ScanDatabase> {
    let tables = tables
        .into_iter()
        .map(|(schema, name, schema_ipc, primary_keys)| {
            let arrow_schema =
                try_schema_from_ipc_buffer(&schema_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
            Ok(ScanTable {
                schema,
                name,
                arrow_schema: Arc::new(arrow_schema),
                schema_ipc,
                primary_keys,
            })
        })
        .collect::<PyResult<Vec<_>>>()?;
    let writes = Writes {
        insert: insert.is_some(),
        update: update.is_some(),
        delete: delete.is_some(),
        merge: merge.is_some(),
    };
    let scanner = Arc::new(PyScanner {
        scan,
        insert,
        update,
        delete,
        merge,
    });
    Ok(ScanDatabase::new(tables, scanner, writes))
}

#[pyclass(name = "FunctionDatabase")]
pub struct PyFunctionDatabase {
    pub inner: Arc<FunctionDatabase>,
}

#[pymethods]
impl PyFunctionDatabase {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::default(),
        }
    }

    #[pyo3(signature = (schema, name, schema_ipc, primary_keys, function, on_insert = None, on_update = None, on_delete = None, on_merge = None))]
    #[allow(clippy::too_many_arguments)]
    fn add_table(
        &self,
        schema: &str,
        name: &str,
        schema_ipc: Vec<u8>,
        primary_keys: Vec<String>,
        function: Py<PyAny>,
        on_insert: Option<Py<PyAny>>,
        on_update: Option<Py<PyAny>>,
        on_delete: Option<Py<PyAny>>,
        on_merge: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let arrow_schema = try_schema_from_ipc_buffer(&schema_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let table = FunctionTable {
            schema_ipc,
            schema: Arc::new(arrow_schema),
            primary_keys,
            function: Arc::new(PyTableFunction { function }),
            inserter: on_insert.map(|function| Arc::new(PyInserter { function }) as Arc<dyn Inserter>),
            updater: on_update.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Updater>),
            deleter: on_delete.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Deleter>),
            merger: on_merge.map(|function| Arc::new(PyWriteFunction { function }) as Arc<dyn Merger>),
        };
        self.inner
            .add_table(schema, name, table)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    fn remove_table(&self, schema: &str, name: &str) {
        self.inner.remove_table(schema, name);
    }

    fn remove_rpc(&self, schema: &str, name: &str) {
        self.inner.remove_rpc(schema, name);
    }

    /// `params`: `(name, DuckDB type, default SQL text or None)`.
    fn add_rpc(
        &self,
        schema: &str,
        name: &str,
        params: Vec<(String, String, Option<String>)>,
        returns_ipc: Vec<u8>,
        function: Py<PyAny>,
    ) -> PyResult<()> {
        let returns = try_schema_from_ipc_buffer(&returns_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let rpc = Rpc {
            params: params
                .into_iter()
                .map(|(name, type_name, default)| Param {
                    name,
                    type_name,
                    default,
                })
                .collect(),
            function: Arc::new(PyRpc { function, returns: Arc::new(returns) }),
        };
        self.inner
            .add_rpc(schema, name, rpc)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
}
