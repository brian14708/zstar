use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures_util::{StreamExt, lock::Mutex as AsyncMutex};
use pyo3::{exceptions::PyRuntimeError, prelude::*, types::PyTuple};
use pyo3_async_runtimes::tokio::{future_into_py, into_future};
use zstar::{
    WriteEntry, WriterOptions, aio,
    bindings::{self, WriterState},
};

use crate::{
    error::{callback, native},
    io::{AsyncIo, Body, Sink},
    metadata::{extent, input_extents, write_entry, writer_options},
    reader::{AsyncReader, Reader, required},
    source::{Resolver, Source},
};

type Ranges = Option<Vec<(u64, u64)>>;

fn has_external(entry: &zstar::Entry) -> bool {
    entry.extents.iter().any(zstar::Extent::is_external)
}

fn copy_member(
    writer: &mut zstar::Writer<Sink>,
    member: &zstar::Member<Source, Resolver>,
    locate: Option<&Py<PyAny>>,
) -> zstar::Result<()> {
    if let Some(locate) = locate {
        writer.reference_entry(member, |e| {
            Python::attach(|py| locate.bind(py).call1((extent(py, e)?,))?.extract())
                .map_err(callback)
        })
    } else {
        writer.materialize_entry(member)
    }
}

async fn copy_member_async(
    writer: &mut Encoder,
    member: &aio::Member<Source, Resolver>,
    locate: Option<&Py<PyAny>>,
) -> zstar::Result<()> {
    if let Some(locate) = locate {
        writer
            .reference_entry_async(member, |e| async {
                let future =
                    Python::attach(|py| into_future(locate.bind(py).call1((extent(py, e)?,))?))
                        .map_err(callback)?;
                let value = future.await.map_err(callback)?;
                Python::attach(|py| value.extract::<String>(py)).map_err(callback)
            })
            .await
    } else {
        writer.materialize_entry(member).await
    }
}

#[pyclass(frozen, module = "zstar._native")]
pub(crate) struct Writer(Mutex<zstar::Writer<Sink>>);

impl Writer {
    fn lock(&self) -> std::sync::MutexGuard<'_, zstar::Writer<Sink>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[pymethods]
impl Writer {
    #[new]
    fn new(
        py: Python<'_>,
        sink: Py<PyAny>,
        #[pyo3(from_py_with = writer_options)] options: WriterOptions,
    ) -> PyResult<Self> {
        let writer = py
            .detach(|| zstar::Writer::with_options(Sink::new(sink), options))
            .map_err(native)?;
        Ok(Self(Mutex::new(writer)))
    }

    fn add(&self, py: Python<'_>, path: String, data: &[u8]) -> PyResult<()> {
        py.detach(|| self.lock().add_bytes_with_parents(path, data))
            .map_err(native)
    }

    fn flush_entry(&self, py: Python<'_>, path: &str) -> PyResult<Vec<Py<PyAny>>> {
        let extents = py
            .detach(|| self.lock().flush_entry(path).map(<[_]>::to_vec))
            .map_err(native)?;
        extents
            .iter()
            .map(|e| extent(py, e).map(Bound::unbind))
            .collect()
    }

    fn add_entry(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = write_entry)] entry: WriteEntry,
        body: Option<Body>,
        ranges: Ranges,
        parents: bool,
    ) -> PyResult<()> {
        py.detach(|| {
            let mut writer = self.lock();
            if parents {
                bindings::add_parents(&mut writer, &entry)?;
            }
            match (body, ranges) {
                (None, _) => writer.add_metadata(entry),
                (Some(body), None) => writer.add(entry, body),
                (Some(body), Some(ranges)) => {
                    let ranges: Vec<_> = ranges.into_iter().map(|(a, b)| a..b).collect();
                    writer.add_sparse(entry, &ranges, body)
                }
            }
        })
        .map_err(native)
    }

    fn add_extents(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = write_entry)] entry: WriteEntry,
        extents: &Bound<'_, PyTuple>,
    ) -> PyResult<()> {
        let extents = input_extents(extents)?;
        py.detach(|| self.lock().add_extents(entry, extents))
            .map_err(native)
    }

    fn copy(
        &self,
        py: Python<'_>,
        source: &Reader,
        path: &str,
        locate: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        py.detach(move || {
            let member = required(source.0.get(path).map_err(native)?, path)?;
            copy_member(&mut self.lock(), &member, locate.as_ref()).map_err(native)
        })
    }

    fn copy_archive(
        &self,
        py: Python<'_>,
        source: &Reader,
        locate: Option<Py<PyAny>>,
        release: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        py.detach(move || {
            let mut writer = self.lock();
            let mut empty = true;
            for member in source.0.entries() {
                let member = member.map_err(native)?;
                copy_member(&mut writer, &member, locate.as_ref()).map_err(native)?;
                if let Some(release) = &release
                    && has_external(member.metadata())
                {
                    Python::attach(|py| release.call0(py))?;
                }
                empty = false;
            }
            if empty {
                writer.copy_archive_extensions(&source.0).map_err(native)?;
            }
            drop(writer);
            Ok(())
        })
    }

    fn copy_archive_extensions(&self, py: Python<'_>, source: &Reader) -> PyResult<()> {
        py.detach(|| self.lock().copy_archive_extensions(&source.0))
            .map_err(native)
    }

    fn finish(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.lock().finish()).map_err(native)
    }

    #[getter]
    fn checkpoint(&self, py: Python<'_>) -> Option<usize> {
        py.detach(|| self.lock().checkpoint())
    }
}

type Encoder = aio::Writer<AsyncIo<Sink>>;

#[pyclass(frozen, module = "zstar._native")]
pub(crate) struct AsyncWriter(Arc<AsyncMutex<Encoder>>);

#[pymethods]
impl AsyncWriter {
    #[new]
    fn new(
        py: Python<'_>,
        sink: Py<PyAny>,
        #[pyo3(from_py_with = writer_options)] options: WriterOptions,
    ) -> PyResult<Self> {
        let writer = py
            .detach(|| Encoder::with_options(AsyncIo::new(Sink::new(sink)), options))
            .map_err(native)?;
        Ok(Self(Arc::new(AsyncMutex::new(writer))))
    }

    fn add<'py>(&self, py: Python<'py>, path: String, data: Bytes) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        future_into_py(py, async move {
            writer
                .lock()
                .await
                .add_bytes_with_parents(path, &data)
                .await
                .map_err(native)
        })
    }

    fn flush_entry<'py>(&self, py: Python<'py>, path: String) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        future_into_py(py, async move {
            let mut writer = writer.lock().await;
            let extents = writer.flush_entry(&path).await.map_err(native)?.to_vec();
            drop(writer);
            Python::attach(|py| {
                extents
                    .iter()
                    .map(|e| extent(py, e).map(Bound::unbind))
                    .collect::<PyResult<Vec<_>>>()
            })
        })
    }

    fn add_entry<'py>(
        &self,
        py: Python<'py>,
        #[pyo3(from_py_with = write_entry)] entry: WriteEntry,
        body: Option<Body>,
        ranges: Ranges,
        parents: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        future_into_py(py, async move {
            let mut writer = writer.lock().await;
            if parents {
                bindings::async_add_parents(&mut writer, &entry)
                    .await
                    .map_err(native)?;
            }
            match (body.map(AsyncIo::new), ranges) {
                (None, _) => writer.add_metadata(entry).await,
                (Some(body), None) => writer.add(entry, body).await,
                (Some(body), Some(ranges)) => {
                    let ranges: Vec<_> = ranges.into_iter().map(|(a, b)| a..b).collect();
                    writer.add_sparse(entry, &ranges, body).await
                }
            }
            .map_err(native)
        })
    }

    fn add_extents<'py>(
        &self,
        py: Python<'py>,
        #[pyo3(from_py_with = write_entry)] entry: WriteEntry,
        extents: &Bound<'_, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let extents = input_extents(extents)?;
        let writer = Arc::clone(&self.0);
        future_into_py(py, async move {
            writer
                .lock()
                .await
                .add_extents(entry, extents)
                .await
                .map_err(native)
        })
    }

    fn copy<'py>(
        &self,
        py: Python<'py>,
        source: &AsyncReader,
        path: String,
        locate: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        let archive = source.0.clone();
        future_into_py(py, async move {
            let member = required(archive.get(&path).await.map_err(native)?, &path)?;
            copy_member_async(&mut *writer.lock().await, &member, locate.as_ref())
                .await
                .map_err(native)
        })
    }

    fn copy_archive<'py>(
        &self,
        py: Python<'py>,
        source: &AsyncReader,
        locate: Option<Py<PyAny>>,
        release: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        let archive = source.0.clone();
        future_into_py(py, async move {
            let mut writer = writer.lock().await;
            let mut entries = archive.entries();
            let mut empty = true;
            while let Some(member) = entries.next().await {
                let member = member.map_err(native)?;
                copy_member_async(&mut writer, &member, locate.as_ref())
                    .await
                    .map_err(native)?;
                if let Some(release) = &release
                    && has_external(member.metadata())
                {
                    Python::attach(|py| into_future(release.bind(py).call0()?))?.await?;
                }
                empty = false;
            }
            if empty {
                writer.copy_archive_extensions(&archive).map_err(native)?;
            }
            drop(writer);
            Ok(())
        })
    }

    fn copy_archive_extensions<'py>(
        &self,
        py: Python<'py>,
        source: &AsyncReader,
    ) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        let archive = source.0.clone();
        future_into_py(py, async move {
            writer
                .lock()
                .await
                .copy_archive_extensions(&archive)
                .map_err(native)
        })
    }

    fn finish<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        future_into_py(py, async move {
            writer.lock().await.finish().await.map_err(native)
        })
    }

    #[getter]
    fn checkpoint(&self) -> PyResult<Option<usize>> {
        self.0
            .try_lock()
            .map(|writer| writer.checkpoint())
            .ok_or_else(|| PyRuntimeError::new_err("writer is busy"))
    }
}
