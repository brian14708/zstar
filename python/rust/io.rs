//! Pull bodies and push frames only as the Rust encoder requests them.

use std::{
    io::{self, Read, Write},
    pin::Pin,
    task::{Context, Poll, ready},
};

use bytes::Bytes;
use futures_util::{
    future::BoxFuture,
    io::{AsyncRead, AsyncWrite},
};
use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::into_future;

#[derive(FromPyObject)]
pub(crate) enum Body {
    #[pyo3(transparent)]
    Buffer(Bytes),
    #[pyo3(transparent)]
    Stream(Py<PyAny>),
}

pub(crate) struct Sink {
    output: Py<PyAny>,
    limit: usize,
}

impl Sink {
    pub(crate) const fn new(output: Py<PyAny>) -> Self {
        Self {
            output,
            limit: usize::MAX,
        }
    }

    fn chunk<'a>(&self, buf: &'a [u8]) -> &'a [u8] {
        &buf[..buf.len().min(self.limit)]
    }

    fn accepted(&mut self, n: usize, offered: usize) -> io::Result<usize> {
        let n = count(n, offered)?;
        // Each Python bytes argument copies the offered slice. On a short
        // write, size retries to the sink's progress instead of repeatedly
        // copying the entire remaining frame. Grow again as it catches up.
        if n < offered || offered == self.limit {
            self.limit = n.saturating_mul(2);
        }
        Ok(n)
    }
}

fn count(n: usize, capacity: usize) -> io::Result<usize> {
    if n > capacity {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid I/O byte count",
        ));
    }
    Ok(n)
}

fn copy(bytes: &Bytes, buf: &mut [u8]) -> io::Result<usize> {
    let n = count(bytes.len(), buf.len())?;
    buf[..n].copy_from_slice(bytes);
    Ok(n)
}

impl Read for Body {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Buffer(bytes) => {
                let n = buf.len().min(bytes.len());
                copy(&bytes.split_to(n), buf)
            }
            Self::Stream(read) => {
                let bytes = Python::attach(|py| -> PyResult<Bytes> {
                    Ok(read.bind(py).call1((buf.len(),))?.extract()?)
                })
                .map_err(io::Error::other)?;
                copy(&bytes, buf)
            }
        }
    }
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let buf = self.chunk(buf);
        let n = Python::attach(|py| -> PyResult<usize> {
            self.output
                .bind(py)
                .call_method1("write", (buf,))?
                .extract()
        })
        .map_err(io::Error::other)?;
        self.accepted(n, buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Python::attach(|py| self.output.bind(py).call_method0("flush").map(|_| ()))
            .map_err(io::Error::other)
    }
}

type Pending = Option<BoxFuture<'static, PyResult<Py<PyAny>>>>;

pub(crate) struct AsyncIo<T>(T, Pending);

impl<T> AsyncIo<T> {
    pub(crate) const fn new(inner: T) -> Self {
        Self(inner, None)
    }
}

// Only the Python coroutine is constructed on the Tokio thread. Its body
// executes on the Python loop captured by future_into_py.
fn poll_call(
    pending: &mut Pending,
    cx: &mut Context<'_>,
    start: impl for<'py> FnOnce(Python<'py>) -> PyResult<Bound<'py, PyAny>>,
) -> Poll<io::Result<Py<PyAny>>> {
    if pending.is_none() {
        let future = Python::attach(|py| into_future(start(py)?)).map_err(io::Error::other)?;
        *pending = Some(Box::pin(future));
    }
    let result = ready!(
        pending
            .as_mut()
            .expect("started callback")
            .as_mut()
            .poll(cx)
    );
    *pending = None;
    Poll::Ready(result.map_err(io::Error::other))
}

impl AsyncRead for AsyncIo<Body> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let Self(body, pending) = self.get_mut();
        let Body::Stream(read) = body else {
            return Poll::Ready(body.read(buf));
        };
        let result = ready!(poll_call(pending, cx, |py| {
            read.bind(py).call1((buf.len(),))
        }))?;
        let bytes = Python::attach(|py| -> PyResult<Bytes> { Ok(result.extract(py)?) })
            .map_err(io::Error::other)?;
        Poll::Ready(copy(&bytes, buf))
    }
}

impl AsyncWrite for AsyncIo<Sink> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let Self(sink, pending) = self.get_mut();
        let buf = sink.chunk(buf);
        let result = ready!(poll_call(pending, cx, |py| {
            sink.output.bind(py).call_method1("write", (buf,))
        }))?;
        let n = Python::attach(|py| -> PyResult<usize> { result.extract(py) })
            .map_err(io::Error::other)?;
        Poll::Ready(sink.accepted(n, buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Self(sink, pending) = self.get_mut();
        ready!(poll_call(pending, cx, |py| {
            sink.output.bind(py).call_method0("flush")
        }))?;
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}
