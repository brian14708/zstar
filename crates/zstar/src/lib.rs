#![doc = include_str!("../README.md")]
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

mod blocking;
mod cache;
mod cbor;
mod core;
mod driver;
mod entry;
mod error;
#[cfg(any(unix, windows))]
mod file_source;
mod footer;
mod frame;
mod limits;
mod metadata;
mod source;
mod writer;

#[cfg(feature = "async")]
pub mod aio;
#[cfg(feature = "bindings")]
#[doc(hidden)]
pub mod bindings;

pub use blocking::{
    Archive, EntryReader, ExternalResolver, Member, NoExternalResolver, SeekSource, Source, Writer,
};
pub use bytes::Bytes;
pub use cache::ReaderOptions;
pub use cbor::Value as ExtensionValue;
pub use error::{Error, ErrorKind, Result};
#[cfg(any(unix, windows))]
pub use file_source::FileSource;
pub use limits::Limits;
pub use metadata::{Entry, EntryKind, ExtensionFields, Extent, ExtentSource};
pub use writer::{WriteEntry, WriterOptions};
