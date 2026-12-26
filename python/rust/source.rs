use std::{ops::Range, path::PathBuf, sync::Arc};

use bytes::Bytes;
use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::{get_runtime, into_future};
use zstar::{
    Error, ErrorKind, ExternalResolver, FileSource, Result, Source as BlockingSource, aio,
};

use crate::error::callback;

#[derive(FromPyObject)]
pub(crate) enum Input {
    #[pyo3(transparent)]
    Bytes(Bytes),
    #[pyo3(transparent)]
    Callback((u64, u64, Py<PyAny>)),
    #[pyo3(transparent)]
    Path(PathBuf),
}

pub(crate) enum Source {
    Bytes(Bytes),
    Callback {
        size: u64,
        max_range_bytes: u64,
        read: Py<PyAny>,
    },
    File(Arc<FileSource>),
}

impl Input {
    pub(crate) fn open(self) -> Result<Source> {
        match self {
            Self::Bytes(bytes) => Ok(Source::Bytes(bytes)),
            Self::Callback((size, max_range_bytes, read)) => Ok(Source::Callback {
                size,
                max_range_bytes,
                read,
            }),
            Self::Path(path) => match FileSource::open(&path) {
                Ok(file) => Ok(Source::File(Arc::new(file))),
                Err(_) if path.is_dir() => Err(callback(
                    pyo3::exceptions::PyIsADirectoryError::new_err(path),
                )),
                Err(error) => Err(error),
            },
        }
    }

    pub(crate) async fn open_async(self) -> Result<Source> {
        if matches!(self, Self::Path(_)) {
            worker(move || self.open()).await
        } else {
            self.open()
        }
    }
}

async fn worker<T: Send + 'static>(run: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    get_runtime()
        .spawn_blocking(run)
        .await
        .map_err(|e| Error::with_source(ErrorKind::Transport, "file worker failed", e))?
}

// The core checks each request against the captured source bounds and
// verifies the response length for every adapter in ReadRequest::fetch.
const fn arguments(range: Range<u64>) -> (u64, u64) {
    (range.start, range.end - range.start)
}

impl BlockingSource for Source {
    fn check_valid(&self) -> Result<()> {
        if let Self::File(file) = self {
            file.check_valid()?;
        }
        Ok(())
    }

    fn size(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.size(),
            Self::File(file) => file.size(),
            Self::Callback { size, .. } => *size,
        }
    }

    fn max_range_bytes(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.max_range_bytes(),
            Self::File(file) => file.max_range_bytes(),
            Self::Callback {
                max_range_bytes, ..
            } => *max_range_bytes,
        }
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        match self {
            Self::Bytes(bytes) => BlockingSource::read_range(bytes, range),
            Self::File(file) => file.read_range(range),
            Self::Callback { read, .. } => {
                let args = arguments(range);
                Python::attach(|py| Ok(read.bind(py).call1(args)?.extract()?)).map_err(callback)
            }
        }
    }
}

impl aio::Source for Source {
    fn check_valid(&self) -> Result<()> {
        BlockingSource::check_valid(self)
    }

    fn size(&self) -> u64 {
        BlockingSource::size(self)
    }

    fn max_range_bytes(&self) -> u64 {
        BlockingSource::max_range_bytes(self)
    }

    async fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        match self {
            Self::Bytes(bytes) => BlockingSource::read_range(bytes, range),
            Self::File(file) => {
                let file = Arc::clone(file);
                worker(move || file.read_range(range)).await
            }
            Self::Callback { read, .. } => {
                let args = arguments(range);
                let future = Python::attach(|py| into_future(read.bind(py).call1(args)?))
                    .map_err(callback)?;
                let result = future.await.map_err(callback)?;
                Python::attach(|py| Ok(result.extract(py)?)).map_err(callback)
            }
        }
    }
}

pub(crate) struct Resolver(pub(crate) Option<Py<PyAny>>);

impl Resolver {
    fn get(&self) -> Result<&Py<PyAny>> {
        self.0.as_ref().ok_or_else(|| {
            Error::new(
                ErrorKind::UnsupportedFeature,
                "external content requires a resolver",
            )
        })
    }
}

impl ExternalResolver for Resolver {
    type Source = Source;

    fn open(&self, locator: &str) -> Result<Source> {
        let resolve = self.get()?;
        Python::attach(|py| resolve.bind(py).call1((locator,))?.extract::<Input>())
            .map_err(callback)?
            .open()
    }
}

impl aio::ExternalResolver for Resolver {
    type Source = Source;

    async fn open(&self, locator: &str) -> Result<Source> {
        let resolve = self.get()?;
        let future = Python::attach(|py| into_future(resolve.bind(py).call1((locator,))?))
            .map_err(callback)?;
        let result = future.await.map_err(callback)?;
        let input = Python::attach(|py| result.extract::<Input>(py)).map_err(callback)?;
        input.open_async().await
    }
}
