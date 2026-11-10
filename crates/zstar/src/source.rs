use std::ops::Range;

use bytes::Bytes;

use crate::{
    Result, Source,
    error::invalid,
    limits::{address, allocate, check},
};

pub(crate) const DEFAULT_MAX_RANGE_BYTES: u64 = 64 << 20;

/// Captured when opening an archive or resolving an external object.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SourceBounds {
    pub(crate) size: u64,
    pub(crate) max_range_bytes: u64,
}

impl SourceBounds {
    pub(crate) const fn new(size: u64, max_range_bytes: u64) -> Self {
        Self {
            size,
            max_range_bytes,
        }
    }

    pub(crate) const fn contains(self, range: &Range<u64>) -> bool {
        let Range { start, end } = *range;
        start <= end && end <= self.size
    }

    pub(crate) fn check(self, range: &Range<u64>) -> Result<()> {
        if !self.contains(range) {
            return Err(invalid("source range is out of bounds"));
        }
        check(
            range.end - range.start,
            self.max_range_bytes,
            "source range budget exceeded",
        )
    }

    pub(crate) fn buffer(self, range: &Range<u64>) -> Result<Vec<u8>> {
        self.check(range)?;
        let length = address(range.end - range.start)?;
        let mut bytes = allocate(length, "source range allocation failed")?;
        bytes.resize(length, 0);
        Ok(bytes)
    }
}

impl Source for Bytes {
    fn size(&self) -> u64 {
        self.len() as u64
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        SourceBounds::new(self.size(), self.max_range_bytes()).check(&range)?;
        Ok(self.slice(address(range.start)?..address(range.end)?))
    }
}

#[cfg(feature = "async")]
impl crate::aio::Source for Bytes {
    fn size(&self) -> u64 {
        Source::size(self)
    }

    fn read_range(&self, range: Range<u64>) -> impl Future<Output = Result<Self>> + Send {
        std::future::ready(Source::read_range(self, range))
    }
}

// Wrapping a source must preserve read limits and invalidation.
macro_rules! forward_source {
    ($wrapper:ty) => {
        impl<T: Source + ?Sized> Source for $wrapper {
            fn size(&self) -> u64 {
                T::size(self)
            }

            fn max_range_bytes(&self) -> u64 {
                T::max_range_bytes(self)
            }

            fn check_valid(&self) -> Result<()> {
                T::check_valid(self)
            }

            fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
                T::read_range(self, range)
            }
        }

        #[cfg(feature = "async")]
        impl<T: crate::aio::Source + ?Sized> crate::aio::Source for $wrapper {
            fn size(&self) -> u64 {
                T::size(self)
            }

            fn max_range_bytes(&self) -> u64 {
                T::max_range_bytes(self)
            }

            fn check_valid(&self) -> Result<()> {
                T::check_valid(self)
            }

            fn read_range(&self, range: Range<u64>) -> impl Future<Output = Result<Bytes>> + Send {
                T::read_range(self, range)
            }
        }
    };
}

forward_source!(&T);
forward_source!(Box<T>);
forward_source!(std::sync::Arc<T>);
