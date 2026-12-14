use std::sync::{Arc, RwLock};

use n6k_fusion_core::catalog::{Catalog, Table};
use n6k_fusion_core::connection::Connection;
use n6k_fusion_core::frame::{FRAME_TYPES, OPS, PROTOCOL_VERSION};
use std::collections::HashMap;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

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

    fn add_table(&self, schema: &str, name: &str, schema_ipc: Vec<u8>, primary_keys: Vec<String>) -> PyResult<()> {
        self.inner
            .write()
            .expect("catalog lock poisoned")
            .add_table(schema, name, Table { schema_ipc, primary_keys })
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
}

#[pyclass(name = "Connection")]
struct PyConnection {
    inner: Connection,
}

#[pymethods]
impl PyConnection {
    #[new]
    fn new(catalog: &PyCatalog) -> Self {
        Self {
            inner: Connection::new(Arc::clone(&catalog.inner)),
        }
    }

    /// `(frames to send, close the socket after sending them)`.
    fn receive<'py>(&mut self, py: Python<'py>, frame: &[u8]) -> (Vec<Bound<'py, PyBytes>>, bool) {
        let (frames, close) = match self.inner.receive(frame) {
            Ok(frames) => (frames, false),
            Err((frames, _)) => (frames, true),
        };
        (frames.iter().map(|f| PyBytes::new(py, f)).collect(), close)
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
