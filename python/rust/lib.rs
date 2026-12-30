//! Rust archive handles for the Python SDK.
#![cfg_attr(
    not(test),
    deny(
        clippy::panic,
        clippy::print_stderr,
        clippy::print_stdout,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]

mod error;
mod io;
mod metadata;
mod reader;
mod source;
mod writer;

#[pyo3::pymodule(gil_used = false)]
mod _native {
    use pyo3::prelude::*;

    #[pymodule_export]
    use super::reader::{open_async_reader, open_reader};
    #[pymodule_export]
    use super::writer::{AsyncWriter, Writer};

    #[pyfunction]
    fn valid_path(path: &str) -> bool {
        zstar::bindings::is_valid_path(path)
    }
}
