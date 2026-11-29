//! Python exception hierarchy mapped from redacted [`xoms_core::error`] variants.

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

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

/// Converts a [`CoreAuthError`] into a Python [`AuthError`].
#[must_use]
pub fn auth_err(err: CoreAuthError) -> PyErr {
    AuthError::new_err(err.to_string())
}

/// Converts a [`CoreRestError`] into its corresponding Python [`XomsError`] subclass.
#[must_use]
pub fn rest_err(err: CoreRestError) -> PyErr {
    match err {
        CoreRestError::Auth(auth) => auth_err(auth),
        CoreRestError::Protocol(proto) => protocol_err(proto),
        other => RestError::new_err(other.to_string()),
    }
}

/// Converts a [`CoreWsError`] into its corresponding Python [`XomsError`] subclass.
#[must_use]
pub fn ws_err(err: CoreWsError) -> PyErr {
    match err {
        CoreWsError::Auth(auth) => auth_err(auth),
        CoreWsError::Protocol(proto) => protocol_err(proto),
        other => WsError::new_err(other.to_string()),
    }
}

/// Registers the `pyxoms` exception hierarchy on `m`.
pub fn register(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("XomsError", py.get_type::<XomsError>())?;
    m.add("ConfigError", py.get_type::<ConfigError>())?;
    m.add("ProtocolError", py.get_type::<ProtocolError>())?;
    m.add("AuthError", py.get_type::<AuthError>())?;
    m.add("RestError", py.get_type::<RestError>())?;
    m.add("WsError", py.get_type::<WsError>())?;
    Ok(())
}
