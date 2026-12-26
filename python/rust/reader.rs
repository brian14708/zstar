use std::{
    io::{Read, Seek, SeekFrom},
    sync::{Arc, Mutex, PoisonError},
};

use futures_util::{
    StreamExt,
    io::{AsyncReadExt, AsyncSeekExt},
    lock::Mutex as AsyncMutex,
    stream::BoxStream,
};
use pyo3::{
    exceptions::{PyFileNotFoundError, PyIsADirectoryError, PyValueError},
    prelude::*,
    types::PyBytes,
};
use pyo3_async_runtimes::tokio::future_into_py;
use zstar::{
    Archive, Entry, EntryReader, Error, ReaderOptions, Result, aio,
    bindings::{self, ReaderState},
};

use crate::{
    error::native,
    metadata::{entry, reader_options},
    source::{Input, Resolver, Source},
};

#[pyclass(frozen, module = "zstar._native")]
pub(crate) struct Reader(pub(crate) Archive<Source, Resolver>);

#[pyclass(frozen, module = "zstar._native")]
pub(crate) struct AsyncReader(pub(crate) aio::Archive<Source, Resolver>);

#[pyfunction]
pub(crate) fn open_reader(
    py: Python<'_>,
    source: Input,
    #[pyo3(from_py_with = reader_options)] options: ReaderOptions,
    resolver: Option<Py<PyAny>>,
) -> PyResult<Reader> {
    py.detach(|| Archive::open(source.open()?, options, Resolver(resolver)).map(Reader))
        .map_err(native)
}

#[pyfunction]
pub(crate) fn open_async_reader(
    py: Python<'_>,
    source: Input,
    #[pyo3(from_py_with = reader_options)] options: ReaderOptions,
    resolver: Option<Py<PyAny>>,
) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        let source = source.open_async().await.map_err(native)?;
        aio::Archive::open(source, options, Resolver(resolver))
            .await
            .map(AsyncReader)
            .map_err(native)
    })
}

pub(crate) fn required<T>(item: Option<T>, path: &str) -> PyResult<T> {
    item.ok_or_else(|| PyFileNotFoundError::new_err(path.to_owned()))
}

fn file_size(entry: &Entry) -> PyResult<u64> {
    if entry.kind.is_dir() {
        return Err(PyIsADirectoryError::new_err(entry.path.clone()));
    }
    if entry.kind.is_symlink() {
        return Python::attach(|py| {
            let exc = py.import("io")?.getattr("UnsupportedOperation")?;
            Err(PyErr::from_value(
                exc.call1(("symlinks cannot be opened",))?,
            ))
        });
    }
    Ok(entry.size)
}

#[pymethods]
impl Reader {
    fn verify(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.0.verify()).map_err(native)
    }

    fn check_snapshot(&self) -> PyResult<()> {
        self.0.check_snapshot().map_err(native)
    }

    fn get(&self, py: Python<'_>, path: &str) -> PyResult<Option<Py<PyAny>>> {
        py.detach(|| self.0.get(path))
            .map_err(native)?
            .map(|member| entry(py, member.metadata()))
            .transpose()
    }

    fn open(&self, py: Python<'_>, path: &str) -> PyResult<Cursor> {
        py.detach(|| {
            let member = required(self.0.get(path).map_err(native)?, path)?;
            let size = file_size(member.metadata())?;
            Ok(Cursor {
                inner: Mutex::new(member.open().map_err(native)?),
                size,
            })
        })
    }

    #[pyo3(signature = (path="", max_depth=None))]
    fn entries(&self, path: &str, max_depth: Option<usize>) -> Entries {
        Entries(Mutex::new(Box::new(bindings::entry_batches(
            &self.0, path, max_depth,
        ))))
    }
}

#[pymethods]
impl AsyncReader {
    fn verify<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let archive = self.0.clone();
        future_into_py(py, async move { archive.verify().await.map_err(native) })
    }

    fn check_snapshot(&self) -> PyResult<()> {
        self.0.check_snapshot().map_err(native)
    }

    fn get<'py>(&self, py: Python<'py>, path: String) -> PyResult<Bound<'py, PyAny>> {
        let archive = self.0.clone();
        future_into_py(py, async move {
            archive
                .get(&path)
                .await
                .map_err(native)?
                .map(|member| Python::attach(|py| entry(py, member.metadata())))
                .transpose()
        })
    }

    fn open<'py>(&self, py: Python<'py>, path: String) -> PyResult<Bound<'py, PyAny>> {
        let archive = self.0.clone();
        future_into_py(py, async move {
            let member = required(archive.get(&path).await.map_err(native)?, &path)?;
            let size = file_size(member.metadata())?;
            Ok(AsyncCursor {
                inner: Arc::new(AsyncMutex::new(member.open().map_err(native)?)),
                size,
            })
        })
    }

    #[pyo3(signature = (path="", max_depth=None))]
    fn entries(&self, path: &str, max_depth: Option<usize>) -> AsyncEntries {
        AsyncEntries(Arc::new(AsyncMutex::new(
            bindings::async_entry_batches(&self.0, path, max_depth)
                .fuse()
                .boxed(),
        )))
    }
}

type Iter = Box<dyn Iterator<Item = bindings::Batch> + Send>;
type Stream = BoxStream<'static, bindings::Batch>;

fn entries(py: Python<'_>, batch: bindings::Batch) -> PyResult<Vec<Py<PyAny>>> {
    batch
        .into_iter()
        .map(|item| match item {
            Ok(metadata) => entry(py, &metadata),
            Err(error) => Ok(native(error).into_value(py).into_any()),
        })
        .collect()
}

#[pyclass(frozen, module = "zstar._native")]
struct Entries(Mutex<Iter>);

#[pymethods]
impl Entries {
    fn next_batch(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        let batch = py.detach(|| {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .next()
                .unwrap_or_default()
        });
        entries(py, batch)
    }
}

#[pyclass(frozen, module = "zstar._native")]
struct AsyncEntries(Arc<AsyncMutex<Stream>>);

#[pymethods]
impl AsyncEntries {
    fn next_batch<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.0);
        future_into_py(py, async move {
            let batch = inner.lock().await.next().await.unwrap_or_default();
            Python::attach(|py| entries(py, batch))
        })
    }
}

// The wrapper retains the logical position (including positions past EOF).
// Seek only when necessary so consecutive reads reuse the decoded frame and
// the native cursor's open external sources.
fn check_read(position: u64, length: usize, size: u64) -> PyResult<()> {
    if length > 1 << 20 || length as u64 > size.saturating_sub(position) {
        return Err(PyValueError::new_err("invalid streaming read"));
    }
    Ok(())
}

#[pyclass(frozen, module = "zstar._native")]
struct Cursor {
    inner: Mutex<EntryReader<Source, Resolver>>,
    #[pyo3(get)]
    size: u64,
}

#[pymethods]
impl Cursor {
    #[pyo3(signature = (position, length, *, one_extent=false))]
    fn read<'py>(
        &self,
        py: Python<'py>,
        position: u64,
        length: usize,
        one_extent: bool,
    ) -> PyResult<Bound<'py, PyBytes>> {
        check_read(position, length, self.size)?;
        let mut filled = length;
        let result = PyBytes::new_with(py, length, |bytes| {
            py.detach(|| -> Result<()> {
                let mut cursor = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                if cursor.position() != position {
                    cursor.seek(SeekFrom::Start(position))?;
                }
                if one_extent {
                    filled = cursor.read(bytes)?;
                } else {
                    cursor.read_exact(bytes)?;
                }
                drop(cursor);
                Ok(())
            })
            .map_err(native)
        })?;
        if filled == length {
            Ok(result)
        } else {
            Ok(PyBytes::new(py, &result.as_bytes()[..filled]))
        }
    }

    fn read_range<'py>(
        &self,
        py: Python<'py>,
        offset: u64,
        length: u64,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let reader = py.detach(|| {
            self.inner
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        });
        let length = reader.checked_read_len(offset, length).map_err(native)?;
        PyBytes::new_with(py, length, |buf| {
            py.detach(|| reader.read_exact_at(buf, offset))
                .map_err(native)
        })
    }
}

#[pyclass(frozen, module = "zstar._native")]
struct AsyncCursor {
    inner: Arc<AsyncMutex<aio::EntryReader<'static, Source, Resolver>>>,
    #[pyo3(get)]
    size: u64,
}

#[pymethods]
impl AsyncCursor {
    #[pyo3(signature = (position, length, *, one_extent=false))]
    fn read<'py>(
        &self,
        py: Python<'py>,
        position: u64,
        length: usize,
        one_extent: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let size = self.size;
        future_into_py(py, async move {
            check_read(position, length, size)?;
            let mut bytes = bindings::read_buffer(length).map_err(native)?;
            let mut cursor = inner.lock().await;
            if cursor.position() != position {
                cursor
                    .seek(SeekFrom::Start(position))
                    .await
                    .map_err(Error::from)
                    .map_err(native)?;
            }
            if one_extent {
                let filled = cursor
                    .read(&mut bytes)
                    .await
                    .map_err(Error::from)
                    .map_err(native)?;
                bytes.truncate(filled);
            } else {
                cursor
                    .read_exact(&mut bytes)
                    .await
                    .map_err(Error::from)
                    .map_err(native)?;
            }
            drop(cursor);
            Ok(bytes)
        })
    }

    fn read_range<'py>(
        &self,
        py: Python<'py>,
        offset: u64,
        length: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        future_into_py(py, async move {
            let reader = inner.lock().await;
            let length = reader.checked_read_len(offset, length).map_err(native)?;
            let mut bytes = bindings::read_buffer(length).map_err(native)?;
            let read = reader.read_exact_at(&mut bytes, offset);
            drop(reader);
            read.await.map_err(native)?;
            Ok(bytes)
        })
    }
}
