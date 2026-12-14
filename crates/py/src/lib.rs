use pyo3::prelude::*;
use pyo3::types::PyBytes;

#[pyclass(name = "Core")]
struct PyCore {
    inner: n6k_fusion_core::Core,
}

#[pymethods]
impl PyCore {
    #[new]
    fn new() -> Self {
        Self {
            inner: n6k_fusion_core::Core::new(),
        }
    }

    fn receive<'py>(&mut self, py: Python<'py>, frame: &[u8]) -> Vec<Bound<'py, PyBytes>> {
        self.inner
            .receive(frame)
            .iter()
            .map(|out| PyBytes::new(py, out))
            .collect()
    }
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyCore>()?;
    Ok(())
}
