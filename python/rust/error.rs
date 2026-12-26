use std::{error::Error as _, io};

use pyo3::{
    exceptions::{
        PyEOFError, PyFileExistsError, PyFileNotFoundError, PyNotADirectoryError, PyOSError,
        PyRuntimeError, PyValueError,
    },
    prelude::*,
};
use zstar::{Error, ErrorKind};

pub(crate) fn callback(error: PyErr) -> Error {
    Error::with_source(ErrorKind::Transport, error.to_string(), error)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "passed directly to Result::map_err"
)]
pub(crate) fn native(error: Error) -> PyErr {
    match error.kind() {
        ErrorKind::InvalidRequest => {
            if let Some(conflict) = error.source().and_then(|e| e.downcast_ref::<io::Error>()) {
                match conflict.kind() {
                    io::ErrorKind::AlreadyExists => {
                        return PyFileExistsError::new_err(conflict.to_string());
                    }
                    io::ErrorKind::NotADirectory => {
                        return PyNotADirectoryError::new_err(conflict.to_string());
                    }
                    _ => {}
                }
            }
            return PyValueError::new_err(error.to_string());
        }
        ErrorKind::NotFound => return PyFileNotFoundError::new_err(error.to_string()),
        _ => {}
    }
    Python::attach(|py| {
        let cause = error.source().map(|source| {
            if let Some(io) = source.downcast_ref::<io::Error>() {
                if let Some(errno) = io.raw_os_error() {
                    return PyErr::from(io::Error::from_raw_os_error(errno));
                }
                if io.kind() == io::ErrorKind::UnexpectedEof {
                    return PyEOFError::new_err(io.to_string());
                }
                if let Some(inner) = io.get_ref().and_then(|e| e.downcast_ref::<PyErr>()) {
                    return inner.clone_ref(py);
                }
                return PyOSError::new_err(io.to_string());
            }
            source.downcast_ref::<PyErr>().map_or_else(
                || PyRuntimeError::new_err(source.to_string()),
                |e| e.clone_ref(py),
            )
        });
        if error.kind() == ErrorKind::Transport
            && let Some(ref original) = cause
            && (original.is_instance_of::<PyOSError>(py)
                || original.is_instance_of::<PyEOFError>(py))
        {
            return original.clone_ref(py);
        }
        let kind = match error.kind() {
            ErrorKind::NotZstar => "not_zstar",
            ErrorKind::MalformedFooter => "malformed_footer",
            ErrorKind::MalformedMetadata => "malformed_metadata",
            ErrorKind::MalformedFrame => "malformed_frame",
            ErrorKind::UnsupportedVersion => "unsupported_version",
            ErrorKind::UnsupportedFeature => "unsupported_feature",
            ErrorKind::IntegrityFailure => "integrity_failure",
            ErrorKind::ResourceLimit => "resource_limit",
            _ => "transport",
        };
        let result = py
            .import("zstar.types")
            .and_then(|m| m.getattr("ZstarError"))
            .and_then(|class| {
                // A Python storage adapter can report its own limit through
                // std::io. Preserve both its category and the original cause.
                if error.kind() == ErrorKind::Transport
                    && let Some(ref original) = cause
                    && original.value(py).is_instance(&class)?
                {
                    return class.call1((original.value(py).getattr("kind")?, error.to_string()));
                }
                class.call1((kind, error.to_string()))
            });
        let exc = match result {
            Ok(value) => PyErr::from_value(value),
            Err(err) => err,
        };
        exc.set_cause(py, cause);
        exc
    })
}
