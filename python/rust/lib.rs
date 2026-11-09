//! Native extension scaffold for the Python SDK.

#[pyo3::pymodule(gil_used = false)]
mod _native {}
