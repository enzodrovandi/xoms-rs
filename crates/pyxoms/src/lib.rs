//! Python ABI3 extension module exposing [`xoms_core`] primitives to Python.

use pyo3::prelude::*;

/// Returns the semantic version of the underlying `xoms-core` Rust crate.
#[pyfunction]
fn core_version() -> &'static str {
    xoms_core::core_version()
}

/// Returns `false` in `v0.1.x` because order routing is intentionally omitted.
#[pyfunction]
fn order_routing_enabled() -> bool {
    xoms_core::ORDER_ROUTING_ENABLED
}

/// Native extension module for `pyxoms`.
#[pymodule]
fn _pyxoms(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(core_version, m)?)?;
    m.add_function(wrap_pyfunction!(order_routing_enabled, m)?)?;
    Ok(())
}
