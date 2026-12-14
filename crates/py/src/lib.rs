use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow::ffi_stream::{RecordBatchStreamReader, FFI_ArrowArrayStream};
use n6k_fusion_core::arrow::ipc::convert::try_schema_from_ipc_buffer;
use n6k_fusion_core::arrow::record_batch::RecordBatch;
use n6k_fusion_core::catalog::{Catalog, Source, Table};
use n6k_fusion_core::connection::Connection;
use n6k_fusion_core::frame::{FRAME_TYPES, OPS, PROTOCOL_VERSION};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyCapsule};
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

struct PySource {
    function: Py<PyAny>,
}

impl PySource {
    fn call(&self, py: Python<'_>) -> PyResult<Vec<RecordBatch>> {
        let table = self.function.call0(py)?;
        let capsule = table.call_method0(py, "__arrow_c_stream__")?;
        let capsule = capsule.bind(py).cast::<PyCapsule>()?;
        let stream = capsule.pointer_checked(Some(c"arrow_array_stream"))?.as_ptr() as *mut FFI_ArrowArrayStream;
        // SAFETY: the capsule holds a live ArrowArrayStream; from_raw moves it out and leaves a released one behind.
        let reader = unsafe { RecordBatchStreamReader::from_raw(stream) }
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        reader
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
}

impl Source for PySource {
    fn batches(&self) -> Result<Vec<RecordBatch>, String> {
        Python::attach(|py| self.call(py).map_err(|e| e.to_string()))
    }
}

#[pyclass(name = "Catalog")]
struct PyCatalog {
    inner: Arc<RwLock<Catalog>>,
}

#[pymethods]
impl PyCatalog {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::default(),
        }
    }

    fn add_table(
        &self,
        schema: &str,
        name: &str,
        schema_ipc: Vec<u8>,
        primary_keys: Vec<String>,
        function: Py<PyAny>,
    ) -> PyResult<()> {
        let arrow_schema = try_schema_from_ipc_buffer(&schema_ipc).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let table = Table {
            schema_ipc,
            schema: Arc::new(arrow_schema),
            primary_keys,
            source: Arc::new(PySource { function }),
        };
        self.inner
            .write()
            .expect("catalog lock poisoned")
            .add_table(schema, name, table)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
}

#[pyclass(name = "Connection")]
struct PyConnection {
    inner: Option<Connection>,
    outbound: Arc<Mutex<UnboundedReceiver<Vec<u8>>>>,
}

#[pymethods]
impl PyConnection {
    #[new]
    fn new(catalog: &PyCatalog) -> Self {
        let (sender, receiver) = unbounded_channel();
        let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
        Self {
            inner: Some(Connection::new(Arc::clone(&catalog.inner), runtime, sender)),
            outbound: Arc::new(Mutex::new(receiver)),
        }
    }

    /// `(frames to send, close the socket after sending them)`.
    fn receive<'py>(&mut self, py: Python<'py>, frame: &[u8]) -> PyResult<(Vec<Bound<'py, PyBytes>>, bool)> {
        let connection = self.inner.as_mut().ok_or_else(|| PyValueError::new_err("connection is closed"))?;
        let (frames, close) = match connection.receive(frame) {
            Ok(frames) => (frames, false),
            Err((frames, _)) => (frames, true),
        };
        Ok((frames.iter().map(|f| PyBytes::new(py, f)).collect(), close))
    }

    /// Awaits the next frame a link sends; `None` once the connection is closed.
    fn next_frame<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let outbound = Arc::clone(&self.outbound);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let frame = outbound.lock().await.recv().await;
            Ok(frame.map(|f| Python::attach(|py| PyBytes::new(py, &f).unbind())))
        })
    }

    /// Stops every running statement.
    fn close(&mut self) {
        self.inner = None;
    }
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyCatalog>()?;
    m.add_class::<PyConnection>()?;
    m.add("PROTOCOL_VERSION", PROTOCOL_VERSION)?;
    m.add("FRAME_TYPES", FRAME_TYPES.iter().copied().collect::<HashMap<_, _>>())?;
    m.add("OPS", OPS.iter().copied().collect::<HashMap<_, _>>())?;
    Ok(())
}
