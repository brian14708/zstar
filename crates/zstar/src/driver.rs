use std::{
    collections::BTreeMap,
    future::{Future, ready},
    ops::Range,
    pin::pin,
    sync::{Arc, Mutex, OnceLock, PoisonError},
    task::{Context, Poll, Waker},
};

use bytes::Bytes;

use crate::{
    Entry, Result,
    core::{Archive, ReadRequest, ReadSource},
    error::{limit, malformed, transport},
    limits::check,
    source::SourceBounds,
};

pub(crate) struct ArchiveState<S, U> {
    pub(crate) source: S,
    pub(crate) resolver: U,
    pub(crate) core: Arc<Archive>,
    pub(crate) max_external_sources: usize,
}

/// A locator identifies one immutable object. Clones share its open handle.
pub(crate) enum ExternalSources<T> {
    Single(Slot<T>),
    Multiple(SourceMap<T>),
}

type Slot<T> = OnceLock<ExternalSource<T>>;

pub(crate) struct ExternalSource<T> {
    source: T,
    bounds: SourceBounds,
}

pub(crate) struct SourceMap<T> {
    slots: Mutex<BTreeMap<String, Arc<Slot<T>>>>,
    maximum: usize,
}

impl<T> SourceMap<T> {
    const fn new(maximum: usize) -> Self {
        Self {
            slots: Mutex::new(BTreeMap::new()),
            maximum,
        }
    }

    // Reserve the locator before calling the resolver. The map lock never
    // spans I/O, and a failed or cancelled open leaves the slot retryable.
    fn slot(&self, locator: &str) -> Result<Arc<Slot<T>>> {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = slots.get(locator) {
            return Ok(Arc::clone(slot));
        }
        if slots.len() >= self.maximum {
            return Err(limit("external source count limit exceeded"));
        }
        let slot = Arc::new(OnceLock::new());
        slots.insert(locator.to_owned(), Arc::clone(&slot));
        drop(slots);
        Ok(slot)
    }
}

impl<T> ExternalSources<T> {
    pub(crate) fn shared(entry: &Entry, maximum: usize) -> Option<Arc<Self>> {
        let mut external = entry.extents.iter().filter(|e| e.is_external());
        let first = external.next()?;
        let sources = if maximum > 0 && external.all(|e| e.source == first.source) {
            Self::Single(OnceLock::new())
        } else {
            Self::Multiple(SourceMap::new(maximum))
        };
        Some(Arc::new(sources))
    }

    /// Positional reads use their own source budget and release handles on return.
    pub(crate) const fn fresh(&self) -> Self {
        match self {
            Self::Single(_) => Self::Single(OnceLock::new()),
            Self::Multiple(map) => Self::Multiple(SourceMap::new(map.maximum)),
        }
    }
}

pub(crate) struct BlockingIo<'a, S, U: crate::ExternalResolver> {
    pub(crate) source: &'a S,
    pub(crate) resolver: &'a U,
    pub(crate) external: Option<&'a ExternalSources<U::Source>>,
}

// Both drivers resolve and validate the same ranges. Only the calls to
// open and read_range can suspend. Keep the blocking path immediately ready.
macro_rules! read_request {
    ($io:expr, $request:expr $(, $wait:ident)?) => {
        match $request {
            ReadRequest::Archive(range) => $io.source.read_range(range)$(.$wait)?,
            ReadRequest::External { locator, range, extent_end } => {
                let shared;
                let slot = match $io.external {
                    Some(ExternalSources::Single(slot)) => slot,
                    Some(ExternalSources::Multiple(map)) => {
                        shared = map.slot(locator)?;
                        &shared
                    }
                    None => return Err(transport("external read in a metadata operation")),
                };
                let handle = if let Some(handle) = slot.get() {
                    handle
                } else {
                    let source = ($io.resolver.open(locator)$(.$wait)?)?;
                    let bounds = SourceBounds::new(source.size(), source.max_range_bytes());
                    slot.get_or_init(|| ExternalSource { source, bounds })
                };
                let source = handle.checked(&range, extent_end)?;
                source.check_valid()?;
                source.read_range(range)$(.$wait)?
            }
        }
    };
}

impl<S: crate::Source, U: crate::ExternalResolver> ReadSource for BlockingIo<'_, S, U> {
    fn check_snapshot(&self) -> Result<()> {
        self.source.check_valid()
    }

    fn read(&self, request: ReadRequest<'_>) -> impl Future<Output = Result<Bytes>> + Send {
        use crate::Source as _;

        let read = || read_request!(self, request);
        ready(read())
    }
}

#[cfg(feature = "async")]
pub(crate) struct AsyncIo<'a, S, U: crate::aio::ExternalResolver> {
    pub(crate) source: &'a S,
    pub(crate) resolver: &'a U,
    pub(crate) external: Option<&'a ExternalSources<U::Source>>,
}

#[cfg(feature = "async")]
impl<S: crate::aio::Source, U: crate::aio::ExternalResolver> ReadSource for AsyncIo<'_, S, U> {
    fn check_snapshot(&self) -> Result<()> {
        self.source.check_valid()
    }

    async fn read(&self, request: ReadRequest<'_>) -> Result<Bytes> {
        use crate::aio::Source as _;

        read_request!(self, request, await)
    }
}

// Only drive core futures backed by immediately-ready blocking I/O.
pub(crate) fn poll_ready<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => Err(transport(
            "archive operation suspended with a blocking adapter",
        )),
    }
}

impl<T> ExternalSource<T> {
    fn checked(&self, range: &Range<u64>, extent_end: u64) -> Result<&T> {
        if extent_end > self.bounds.size {
            return Err(malformed(format!(
                "external extent end {extent_end} exceeds source size {}",
                self.bounds.size
            )));
        }
        check(
            range.end - range.start,
            self.bounds.max_range_bytes,
            "external source range budget exceeded",
        )?;
        Ok(&self.source)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn blocking_bridge_rejects_a_suspended_operation() {
        let error = super::poll_ready(std::future::pending::<crate::Result<()>>()).unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Transport);
    }
}
