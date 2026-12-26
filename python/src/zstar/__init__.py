"""Synchronous and asynchronous access to indexed Zstar archives."""

from ._api import aopen
from ._api import open as open  # noqa: A004
from ._reader import AsyncMemberReader, AsyncReader, MemberReader, Reader
from ._writer import AsyncWriter, Writer
from .types import (
    Entry,
    ErrorKind,
    ExtensionValue,
    Extent,
    Limits,
    ReaderOptions,
    WriterOptions,
    ZstarError,
    destination,
)

__all__ = [
    "AsyncMemberReader",
    "AsyncReader",
    "AsyncWriter",
    "Entry",
    "ErrorKind",
    "ExtensionValue",
    "Extent",
    "Limits",
    "MemberReader",
    "Reader",
    "ReaderOptions",
    "Writer",
    "WriterOptions",
    "ZstarError",
    "aopen",
    "destination",
    "open",
]
