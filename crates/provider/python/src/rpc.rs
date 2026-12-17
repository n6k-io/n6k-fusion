//! RPCs that are Python functions, whose rows come a step at a time (`n6k_fusion._rpc`).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use futures::{StreamExt, stream};
use n6k_fusion_core::context::blocking;
use n6k_fusion_core::database::{Answer, RpcFunction};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use rmpv::Value;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::convert::{Expected, call, logged, to_python};

/// `function(kwargs: dict)` gives the call's `Steps` or `AsyncSteps`.
pub struct PyRpc {
    pub function: Arc<Py<PyAny>>,
    pub returns: Arc<Expected>,
}

#[async_trait]
impl RpcFunction for PyRpc {
    async fn call(&self, args: Vec<(String, Value)>) -> Result<(SchemaRef, Answer), String> {
        let function = Arc::clone(&self.function);
        let returns = Arc::clone(&self.returns);
        let begin = move || {
            Python::attach(|py| {
                let kwargs = PyDict::new(py);
                for (name, value) in &args {
                    kwargs.set_item(name, to_python(py, value)?)?;
                }
                let steps = call(py, &function, (kwargs,))?;
                let is_async = steps.getattr("is_async")?.extract()?;
                Ok(Steps { steps: Arc::new(steps.unbind()), is_async, returns, over: false })
            })
        };
        let steps = blocking(begin).await.map_err(|e| e.to_string())?.map_err(|e: PyErr| logged(&e))?;
        let answer =
            stream::try_unfold(steps, |mut steps| async { Ok(steps.next().await?.map(|batches| (batches, steps))) });
        Ok((Arc::clone(self.returns.columns.arrow()), answer.boxed()))
    }
}

struct Steps {
    steps: Arc<Py<PyAny>>,
    is_async: bool,
    returns: Arc<Expected>,
    over: bool,
}

impl Steps {
    async fn next(&mut self) -> Result<Option<Vec<RecordBatch>>, String> {
        let batches = if self.is_async { self.next_on_loop().await? } else { self.next_blocking().await? };
        self.over = batches.is_none();
        Ok(batches)
    }

    async fn next_blocking(&self) -> Result<Option<Vec<RecordBatch>>, String> {
        let steps = Arc::clone(&self.steps);
        let returns = Arc::clone(&self.returns);
        let step = move || Python::attach(|py| read(&returns, steps.bind(py).call_method0("next")?));
        blocking(step).await.map_err(|e| e.to_string())?.map_err(|e| logged(&e))
    }

    /// Holds no thread while the step runs on the event loop.
    async fn next_on_loop(&self) -> Result<Option<Vec<RecordBatch>>, String> {
        let (sender, receiver) = oneshot::channel();
        let answered = Answered(Mutex::new(Some(sender)));
        Python::attach(|py| self.steps.call_method1(py, "ask", (answered,))).map_err(|e| e.to_string())?;
        let rows = receiver.await.map_err(|_| "its event loop has stopped")?;
        Python::attach(|py| read(&self.returns, rows?.into_bound(py))).map_err(|e| logged(&e))
    }
}

fn read(returns: &Expected, rows: Bound<'_, PyAny>) -> PyResult<Option<Vec<RecordBatch>>> {
    if rows.is_none() { Ok(None) } else { returns.batches_of(&rows).map(Some) }
}

impl Drop for Steps {
    fn drop(&mut self) {
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        if !self.over {
            let steps = Arc::clone(&self.steps);
            // The host's code may run, to clean up.
            runtime.spawn_blocking(move || Python::try_attach(|py| steps.call_method0(py, "stop").map(drop)));
        }
    }
}

type Outcome = PyResult<Py<PyAny>>;

/// `answered(rows, error)`: `rows` is `None` at the end.
#[pyclass(name = "Answered")]
struct Answered(Mutex<Option<oneshot::Sender<Outcome>>>);

#[pymethods]
impl Answered {
    fn __call__(&self, rows: Py<PyAny>, error: Option<Bound<'_, PyAny>>) {
        if let Some(sender) = self.0.lock().expect("sender lock poisoned").take() {
            let _ = sender.send(error.map_or(Ok(rows), |error| Err(PyErr::from_value(error))));
        }
    }
}
