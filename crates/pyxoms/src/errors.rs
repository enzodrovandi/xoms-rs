//! Python exception hierarchy mapped from redacted [`xoms_core::error`] variants.

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

use crate::types::ProductId;

use xoms_core::error::{
    AuthError as CoreAuthError, ConfigError as CoreConfigError, ProtocolError as CoreProtocolError,
    RestError as CoreRestError, WsError as CoreWsError,
};

create_exception!(
    pyxoms,
    XomsError,
    PyException,
    "Base exception for all pyxoms / xoms-core errors."
);
create_exception!(
    pyxoms,
    ConfigError,
    XomsError,
    "Configuration validation or environment guard error."
);
create_exception!(
    pyxoms,
    ProtocolError,
    XomsError,
    "Primary / xOMS protocol parsing or validation error."
);
create_exception!(
    pyxoms,
    AuthError,
    XomsError,
    "Redacted authentication failure against /auth/getToken."
);
create_exception!(
    pyxoms,
    RestError,
    XomsError,
    "Redacted REST client transport, HTTP status, or catalog error."
);
create_exception!(
    pyxoms,
    WsError,
    XomsError,
    "Redacted WebSocket lifecycle or transport error."
);
create_exception!(
    pyxoms,
    JournalOverflowError,
    WsError,
    "Journal delivery exhausted its bounded capacity; the stream was closed without dropping data."
);

fn build_err_with_attrs<E: pyo3::PyTypeInfo>(
    msg: String,
    attrs: impl FnOnce(Python<'_>, &Bound<'_, PyAny>) -> PyResult<()>,
) -> PyErr {
    Python::attach(|py| {
        let err = PyErr::new::<E, _>(msg);
        let val = err.value(py);
        let _ = attrs(py, val.as_any());
        err
    })
}

/// Converts a [`CoreConfigError`] into a Python [`ConfigError`].
#[must_use]
pub fn config_err(err: CoreConfigError) -> PyErr {
    ConfigError::new_err(err.to_string())
}

/// Converts a [`CoreProtocolError`] into a Python [`ProtocolError`].
#[must_use]
pub fn protocol_err(err: CoreProtocolError) -> PyErr {
    ProtocolError::new_err(err.to_string())
}

/// Converts a [`CoreAuthError`] into a Python [`AuthError`] with structured metadata (`status`).
#[must_use]
pub fn auth_err(err: CoreAuthError) -> PyErr {
    let msg = err.to_string();
    let status = match err {
        CoreAuthError::Unauthorized => Some(401u16),
        CoreAuthError::HttpStatus(code) => Some(code),
        CoreAuthError::RequestFailed
        | CoreAuthError::MissingAuthTokenHeader
        | CoreAuthError::InvalidAuthToken => None,
    };
    match status {
        Some(code) => build_err_with_attrs::<AuthError>(msg, |_, val| val.setattr("status", code)),
        None => AuthError::new_err(msg),
    }
}

/// Converts a [`CoreRestError`] into its corresponding Python [`XomsError`] subclass
/// with structured attributes (`status`, `retry_after_secs`, `path`).
#[must_use]
pub fn rest_err(err: CoreRestError) -> PyErr {
    match err {
        CoreRestError::Auth(auth) => auth_err(auth),
        CoreRestError::Protocol(proto) => protocol_err(proto),
        CoreRestError::ClientBuild => RestError::new_err(CoreRestError::ClientBuild.to_string()),
        CoreRestError::HttpStatus { path, status } => {
            let msg = format!("REST request for {path} failed with HTTP {status}");
            build_err_with_attrs::<RestError>(msg, move |_, val| {
                val.setattr("status", status)?;
                val.setattr("path", path)?;
                Ok(())
            })
        }
        CoreRestError::RateLimited {
            path,
            retry_after_secs,
        } => {
            let msg = format!("REST request for {path} rate-limited (HTTP 429)");
            build_err_with_attrs::<RestError>(msg, move |py, val| {
                val.setattr("status", 429u16)?;
                match retry_after_secs {
                    Some(secs) => val.setattr("retry_after_secs", secs)?,
                    None => val.setattr("retry_after_secs", py.None())?,
                }
                val.setattr("path", path)?;
                Ok(())
            })
        }
        CoreRestError::InvalidEndpoint { path, reason } => {
            let msg = format!("invalid REST endpoint {path}: {reason}");
            build_err_with_attrs::<RestError>(msg, move |_, val| val.setattr("path", path))
        }
        CoreRestError::RequestFailed { path } => {
            let msg = format!("REST request failed for {path}");
            build_err_with_attrs::<RestError>(msg, move |_, val| val.setattr("path", path))
        }
        CoreRestError::InvalidJson { path, reason } => {
            let msg = format!("invalid JSON response for {path}: {reason}");
            build_err_with_attrs::<RestError>(msg, move |_, val| val.setattr("path", path))
        }
    }
}

/// Converts a [`CoreWsError`] into its corresponding Python [`XomsError`] subclass
/// with structured attributes (`attempts`).
#[must_use]
pub fn ws_err(err: CoreWsError) -> PyErr {
    match err {
        CoreWsError::Auth(auth) => auth_err(auth),
        CoreWsError::Protocol(proto) => protocol_err(proto),
        CoreWsError::ReconnectExhausted { attempts } => {
            let msg = format!("WebSocket reconnect limit exhausted after {attempts} attempts");
            build_err_with_attrs::<WsError>(msg, move |_, val| val.setattr("attempts", attempts))
        }
        CoreWsError::JournalOverflow(overflow) => {
            let msg = overflow.to_string();
            build_err_with_attrs::<JournalOverflowError>(msg, move |py, val| {
                val.setattr("capacity", overflow.capacity)?;
                val.setattr("last_accepted_sequence", overflow.last_accepted_sequence)?;
                let product = match overflow.product {
                    Some(product) => Py::new(py, ProductId::from(product))?.into_any(),
                    None => py.None(),
                };
                val.setattr("product", product)
            })
        }
        other => WsError::new_err(other.to_string()),
    }
}

/// Registers the `pyxoms` exception hierarchy on `m`.
pub fn register(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    let auth_ty = py.get_type::<AuthError>();
    auth_ty.setattr("status", py.None())?;

    let rest_ty = py.get_type::<RestError>();
    rest_ty.setattr("status", py.None())?;
    rest_ty.setattr("retry_after_secs", py.None())?;
    rest_ty.setattr("path", py.None())?;

    let ws_ty = py.get_type::<WsError>();
    ws_ty.setattr("attempts", py.None())?;

    let overflow_ty = py.get_type::<JournalOverflowError>();
    overflow_ty.setattr("capacity", py.None())?;
    overflow_ty.setattr("last_accepted_sequence", py.None())?;
    overflow_ty.setattr("product", py.None())?;

    m.add("XomsError", py.get_type::<XomsError>())?;
    m.add("ConfigError", py.get_type::<ConfigError>())?;
    m.add("ProtocolError", py.get_type::<ProtocolError>())?;
    m.add("AuthError", auth_ty)?;
    m.add("RestError", rest_ty)?;
    m.add("WsError", ws_ty)?;
    m.add("JournalOverflowError", overflow_ty)?;
    Ok(())
}
