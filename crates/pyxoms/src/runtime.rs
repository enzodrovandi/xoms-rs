//! Shared Tokio multi-threaded runtime and cancel-safe `asyncio` coroutine bridge.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::task::{Context, Poll};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use tokio::runtime::Runtime;
use tokio::task::AbortHandle;

static TOKIO_RUNTIME: OnceLock<Result<Runtime, String>> = OnceLock::new();
static DRIVE_LAZY_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static RESOLVE_FUTURE_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static WAIT_THEN_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

type StarterFn = Box<dyn FnOnce(Py<PyAny>, Py<PyAny>, Py<PyAny>) -> AbortHandle + Send>;

/// Returns the shared process-wide Tokio runtime used by `pyxoms` async operations.
pub fn tokio_runtime() -> PyResult<&'static Runtime> {
    let init = TOKIO_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("pyxoms-tokio")
            .build()
            .map_err(|err| format!("failed to start Tokio runtime: {err}"))
    });
    init.as_ref()
        .map_err(|msg| PyRuntimeError::new_err(msg.clone()))
}

fn drive_lazy_fn(py: Python<'_>) -> PyResult<&Py<PyAny>> {
    DRIVE_LAZY_FN.get_or_try_init(py, || {
        let code = c"import asyncio\n\nasync def _drive_lazy(starter):\n    loop = asyncio.get_running_loop()\n    return await starter(loop)\n";
        let bridge =
            PyModule::from_code(py, code, c"pyxoms/_asyncio_bridge.py", c"pyxoms._asyncio_bridge")?;
        Ok(bridge.getattr("_drive_lazy")?.unbind())
    })
}

/// Returns a coroutine that awaits `make_ready()` and then calls `then()` on the event loop thread,
/// repeating both while `then()` returns `None` (ready, but another reader took the data first).
///
/// A cancellation can only land on the `await`, never between `then()` producing its result and
/// the caller receiving it, so a destructive read inside `then()` cannot lose data on cancel.
/// `make_ready` is a factory so no inner coroutine exists when the outer one is cancelled before
/// it starts (which would otherwise emit a "never awaited" `RuntimeWarning`).
pub(crate) fn await_then(
    py: Python<'_>,
    make_ready: Py<PyAny>,
    then: Py<PyAny>,
) -> PyResult<Py<PyAny>> {
    let func = WAIT_THEN_FN.get_or_try_init(py, || {
        let code =
            c"async def _await_then(make_ready, then):\n    while True:\n        await make_ready()\n        result = then()\n        if result is not None:\n            return result\n";
        let bridge = PyModule::from_code(
            py,
            code,
            c"pyxoms/_await_then_bridge.py",
            c"pyxoms._await_then_bridge",
        )?;
        Ok::<_, PyErr>(bridge.getattr("_await_then")?.unbind())
    })?;
    Ok(func.bind(py).call1((make_ready, then))?.unbind())
}

fn resolve_future_fn(py: Python<'_>) -> PyResult<&Py<PyAny>> {
    RESOLVE_FUTURE_FN.get_or_try_init(py, || {
        let func = wrap_pyfunction!(_resolve_future, py)?;
        Ok(func.into_any().unbind())
    })
}

#[pyfunction]
fn _resolve_future(
    future: &Bound<'_, PyAny>,
    is_ok: bool,
    payload: &Bound<'_, PyAny>,
) -> PyResult<()> {
    // Runs on the asyncio event loop thread via call_soon_threadsafe; checking done()
    // here prevents InvalidStateError if the Python Task was cancelled right as Tokio finished.
    if !future.call_method0("done")?.is_truthy()? {
        if is_ok {
            future.call_method1("set_result", (payload,))?;
        } else {
            future.call_method1("set_exception", (payload,))?;
        }
    }
    Ok(())
}

#[pyclass(frozen, module = "pyxoms")]
struct CancelCallback {
    abort_handle: AbortHandle,
}

#[pymethods]
impl CancelCallback {
    fn __call__(&self, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        if fut.call_method0("cancelled")?.is_truthy()? {
            self.abort_handle.abort();
        }
        Ok(())
    }
}

#[pyclass(frozen, module = "pyxoms")]
struct LazyStarter {
    starter: Mutex<Option<StarterFn>>,
}

#[pymethods]
impl LazyStarter {
    fn __call__(&self, py: Python<'_>, event_loop: Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let starter = {
            let mut guard = self
                .starter
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take().ok_or_else(|| {
                PyRuntimeError::new_err("cannot await the same pyxoms coroutine more than once")
            })?
        };
        let resolver = resolve_future_fn(py)?.clone_ref(py);
        let py_future = event_loop.call_method0("create_future")?;
        let abort_handle = starter(event_loop.unbind(), py_future.clone().unbind(), resolver);
        let cancel_cb = Py::new(py, CancelCallback { abort_handle })?;
        py_future.call_method1("add_done_callback", (cancel_cb,))?;
        Ok(py_future.unbind())
    }
}

/// Future wrapper catching Rust panics without `unsafe` so Tokio tasks never hang `asyncio`.
pub(crate) struct CatchUnwindFuture<F>(pub(crate) AssertUnwindSafe<F>);

impl<F> Future for CatchUnwindFuture<F>
where
    F: Future + Unpin,
{
    type Output = std::thread::Result<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match catch_unwind(AssertUnwindSafe(|| Pin::new(&mut *self.0).poll(cx))) {
            Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// Spawns `fut` lazily on the shared Tokio runtime when the returned Python coroutine is awaited.
///
/// Works seamlessly with `asyncio.run(...)`, `asyncio.create_task(...)`, `asyncio.wait_for(...)`,
/// and `Task.cancel()`, releasing the Python GIL for the entire async execution. Panics inside
/// `fut` or `convert` are caught and translated into Python `RuntimeError` instead of hanging.
pub fn spawn_lazy_coro<T, F, Conv>(py: Python<'_>, fut: F, convert: Conv) -> PyResult<Py<PyAny>>
where
    T: Send + 'static,
    F: Future<Output = Result<T, PyErr>> + Send + 'static,
    Conv: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    let rt = tokio_runtime()?;
    let starter_fn: StarterFn = Box::new(move |event_loop, py_future, resolver| {
        let handle = rt.spawn(async move {
            let outcome = CatchUnwindFuture(AssertUnwindSafe(Box::pin(fut))).await;
            Python::attach(|py| {
                let (is_ok, payload): (bool, Py<PyAny>) = match outcome {
                    Ok(Ok(value)) => match catch_unwind(AssertUnwindSafe(|| convert(py, value))) {
                        Ok(Ok(obj)) => (true, obj),
                        Ok(Err(err)) => (false, err.into_value(py).into_any()),
                        Err(_) => (
                            false,
                            PyRuntimeError::new_err(
                                "internal Rust panic during Python conversion in pyxoms",
                            )
                            .into_value(py)
                            .into_any(),
                        ),
                    },
                    Ok(Err(err)) => (false, err.into_value(py).into_any()),
                    Err(_) => (
                        false,
                        PyRuntimeError::new_err("internal Rust panic in pyxoms async task")
                            .into_value(py)
                            .into_any(),
                    ),
                };
                let _ = event_loop.bind(py).call_method1(
                    "call_soon_threadsafe",
                    (
                        resolver.bind(py),
                        py_future.bind(py),
                        is_ok,
                        payload.bind(py),
                    ),
                );
            });
        });
        handle.abort_handle()
    });

    let starter_obj = Py::new(
        py,
        LazyStarter {
            starter: Mutex::new(Some(starter_fn)),
        },
    )?;
    let driver = drive_lazy_fn(py)?;
    Ok(driver.bind(py).call1((starter_obj,))?.unbind())
}
