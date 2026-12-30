"""Immutable archive metadata, resource limits, and I/O protocols."""

from __future__ import annotations

import asyncio
import io
import os
import sys
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from dataclasses import KW_ONLY, dataclass, field, fields
from enum import StrEnum
from pathlib import PurePath
from types import MappingProxyType
from typing import TYPE_CHECKING, Generic, Literal, Protocol, Self, TypeAlias, TypeVar, overload

if sys.version_info >= (3, 12):
    from collections.abc import Buffer as Buffer
elif TYPE_CHECKING:
    from typing_extensions import Buffer as Buffer
else:
    # Python 3.11 has no buffer ABC. At runtime memoryview accepts all exporters.
    Buffer: TypeAlias = bytes | bytearray | memoryview

__all__ = [
    "AsyncBody",
    "AsyncDestination",
    "AsyncExternalResolver",
    "AsyncInput",
    "AsyncLocator",
    "AsyncReadable",
    "AsyncResolver",
    "AsyncSeekable",
    "AsyncSource",
    "AsyncWritable",
    "Body",
    "Buffer",
    "Destination",
    "Entry",
    "ErrorKind",
    "ExtensionValue",
    "Extent",
    "ExtentSource",
    "ExternalResolver",
    "Input",
    "Kind",
    "Limits",
    "Locator",
    "MemberPath",
    "Path",
    "Readable",
    "ReaderOptions",
    "Resolver",
    "Seekable",
    "Source",
    "StorageOptions",
    "Writable",
    "WriterOptions",
    "ZstarError",
    "destination",
]

_U64 = (1 << 64) - 1
_USIZE = 2 * sys.maxsize + 1

Kind: TypeAlias = Literal["file", "directory", "symlink"]
MemberPath: TypeAlias = str | os.PathLike[str]
ExtentSource: TypeAlias = Literal["local", "external", "zero"]
ExtensionValue: TypeAlias = (
    int | bool | str | bytes | tuple["ExtensionValue", ...] | Mapping[str, "ExtensionValue"]
)


class ErrorKind(StrEnum):
    """Native error categories that have no more specific Python exception."""

    NOT_ZSTAR = "not_zstar"
    MALFORMED_FOOTER = "malformed_footer"
    MALFORMED_METADATA = "malformed_metadata"
    MALFORMED_FRAME = "malformed_frame"
    UNSUPPORTED_VERSION = "unsupported_version"
    UNSUPPORTED_FEATURE = "unsupported_feature"
    INTEGRITY_FAILURE = "integrity_failure"
    RESOURCE_LIMIT = "resource_limit"
    TRANSPORT = "transport"


class ZstarError(Exception):
    """An archive error with a stable category and an optional underlying cause."""

    kind: ErrorKind

    def __init__(self, kind: ErrorKind | str, message: str):
        self.kind = ErrorKind(kind)
        super().__init__(message)

    def __reduce__(self) -> tuple[type[Self], tuple[ErrorKind, str]]:
        return type(self), (self.kind, str(self))


def _integer(name: str, value: int, low: int = 0, high: int = _U64) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an integer")
    if not low <= value <= high:
        raise ValueError(f"{name} must be in [{low}, {high}]")


def _member_path(path: MemberPath, *, target: bool = False) -> str:
    if isinstance(path, str):
        return path
    if isinstance(path, PurePath):
        if target:
            return path.as_posix()
        if path.drive:
            raise ValueError(f"archive paths must be relative: {path!r}")
        # Keep a leading slash for fsspec. The archive API rejects absolute names.
        return path.as_posix() if path.parts else ""
    name = os.fspath(path)
    if not isinstance(name, str):
        raise TypeError("archive paths must be text")
    return name


@dataclass(frozen=True, slots=True, kw_only=True)
class Limits:
    """Per-frame, per-read, and metadata budgets shared by readers and writers."""

    max_frame_bytes: int = 64 << 20
    max_read_bytes: int = 64 << 20
    max_pages: int = 1_000_000
    max_entries: int = 1_000_000
    max_extents: int = 1_000_000
    max_items: int = 4_000_000
    max_depth: int = 64

    def __post_init__(self) -> None:
        for item in fields(self):
            high = (1 << 32) - 1 if item.name == "max_depth" else _U64
            _integer(item.name, getattr(self, item.name), high=high)


@dataclass(frozen=True, slots=True, kw_only=True)
class ReaderOptions:
    """Limits and snapshot caches used by a reader and its member streams."""

    limits: Limits = Limits()
    footer_prefetch_bytes: int = 128 << 10
    metadata_cache_bytes: int = 64 << 20
    max_cached_frame_bytes: int = 1 << 20
    max_external_sources: int = 4096

    def __post_init__(self) -> None:
        if not isinstance(self.limits, Limits):
            raise TypeError("limits must be a Limits instance")
        _integer("footer_prefetch_bytes", self.footer_prefetch_bytes)
        _integer("metadata_cache_bytes", self.metadata_cache_bytes)
        _integer("max_cached_frame_bytes", self.max_cached_frame_bytes)
        _integer("max_external_sources", self.max_external_sources, high=_USIZE)


@dataclass(frozen=True, slots=True, kw_only=True)
class WriterOptions:
    """Frame, metadata page, compression and staging settings for a new archive."""

    frame_size: int = 1 << 20
    page_size: int = 64 << 10
    compression_level: int = 3
    max_staging_bytes: int = _U64
    limits: Limits = Limits()

    def __post_init__(self) -> None:
        if not isinstance(self.limits, Limits):
            raise TypeError("limits must be a Limits instance")
        _integer("frame_size", self.frame_size, 1, _USIZE)
        _integer("page_size", self.page_size, 1, _USIZE)
        _integer("compression_level", self.compression_level, -5, 9)
        _integer("max_staging_bytes", self.max_staging_bytes)


@dataclass(frozen=True, slots=True)
class Extent:
    """A selection from a decoded frame, a decoded external source, or a hole.

    Pass coordinates by keyword to distinguish encoded frame positions from
    decoded byte ranges.
    """

    source: ExtentSource
    _: KW_ONLY
    offset: int
    length: int
    frame_offset: int | None = None
    frame_size: int | None = None
    locator: str | None = None

    def __post_init__(self) -> None:
        _integer("offset", self.offset)
        _integer("length", self.length, 1)
        if self.source == "local":
            if self.frame_offset is None or self.frame_size is None or self.locator is not None:
                raise ValueError("a local extent requires frame_offset and frame_size")
            _integer("frame_offset", self.frame_offset)
            _integer("frame_size", self.frame_size, 1)
        elif self.frame_offset is not None or self.frame_size is not None:
            raise ValueError("only local extents have frame coordinates")
        elif self.source == "zero":
            if self.offset or self.locator is not None:
                raise ValueError("a zero extent has no locator or offset")
        elif self.source != "external" or not isinstance(self.locator, str) or not self.locator:
            raise ValueError("an external extent requires a nonempty locator")

    @classmethod
    def local(cls, *, frame_offset: int, frame_size: int, offset: int, length: int) -> Self:
        """Select decoded bytes from a frame in this archive."""
        return cls(
            "local", frame_offset=frame_offset, frame_size=frame_size, offset=offset, length=length
        )

    @classmethod
    def external(cls, locator: str, *, offset: int, length: int) -> Self:
        """Select decoded bytes from an immutable object. Changed content needs a new locator."""
        return cls("external", locator=locator, offset=offset, length=length)

    @classmethod
    def zero(cls, length: int) -> Self:
        """Represent a sparse hole of the given length, filled with zeros."""
        return cls("zero", offset=0, length=length)


def _freeze(value: ExtensionValue, depth: int) -> ExtensionValue:
    if depth > 128:
        raise ValueError("extension nesting exceeds 128")
    if isinstance(value, Mapping):
        return _Attributes(value, depth + 1)
    if isinstance(value, tuple):
        return tuple(_freeze(item, depth + 1) for item in value)
    if isinstance(value, int) and not isinstance(value, bool):
        _integer("extension integer", value, -(1 << 63))
    elif not isinstance(value, (str, bytes, bool)):
        raise TypeError("unsupported extension value")
    return value


class _Attributes(Mapping[str, ExtensionValue]):
    """Read-only on an entry, plain dictionaries in dataclasses.asdict and pickle."""

    __slots__ = ("_data",)

    def __init__(self, values: Mapping[str, ExtensionValue], depth: int = 0):
        data: dict[str, ExtensionValue] = {}
        for key, value in values.items():
            if not isinstance(key, str):
                raise TypeError("extension keys must be strings")
            if not depth and not key.startswith("x-"):
                raise ValueError("extension names must start with x-")
            data[key] = _freeze(value, depth)
        self._data = MappingProxyType(data)

    def __getitem__(self, key: str) -> ExtensionValue:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __repr__(self) -> str:
        return repr(dict(self))

    def __reduce__(
        self,
    ) -> tuple[type[dict[str, ExtensionValue]], tuple[dict[str, ExtensionValue]]]:
        return dict, (dict(self._data),)


_EMPTY_ATTRIBUTES = _Attributes({})
_DEFAULT_MODES = {"file": 0o644, "directory": 0o755, "symlink": 0o777}


@dataclass(frozen=True, slots=True, init=False)
class Entry:
    """Immutable member metadata.

    The kind is "file", "directory" or "symlink". Only symlinks have a
    target. Readers also populate extents with the file's stored ranges.
    """

    path: str
    size: int
    _: KW_ONLY
    kind: Kind
    mode: int
    uid: int
    gid: int
    mtime_ns: int
    target: str | None
    optional_attributes: Mapping[str, ExtensionValue] = field(hash=False)
    extents: tuple[Extent, ...] = field(init=False)

    def __new__(
        cls,
        path: MemberPath,
        size: int = 0,
        *,
        kind: Kind = "file",
        mode: int | None = None,
        uid: int = 0,
        gid: int = 0,
        mtime_ns: int = 0,
        target: MemberPath | None = None,
        optional_attributes: Mapping[str, ExtensionValue] = _EMPTY_ATTRIBUTES,
    ) -> Self:
        if kind not in _DEFAULT_MODES:
            raise ValueError("unknown entry kind")
        if (target is not None) != (kind == "symlink"):
            raise ValueError("only symlinks require a target")
        _integer("size", size)
        if size and kind != "file":
            raise ValueError("only regular files can have a nonzero size")
        if mode is None:
            mode = _DEFAULT_MODES[kind]
        _integer("mode", mode, high=0o7777)
        _integer("uid", uid)
        _integer("gid", gid)
        _integer("mtime_ns", mtime_ns, -(1 << 63), (1 << 63) - 1)
        if not isinstance(optional_attributes, Mapping):
            raise TypeError("optional_attributes must be a mapping")
        return cls._from_archive(
            _member_path(path),
            kind,
            mode,
            uid,
            gid,
            mtime_ns,
            size,
            _member_path(target, target=True) if target is not None else None,
            (),
            optional_attributes,
        )

    @classmethod
    def _from_archive(
        cls,
        path: str,
        kind: Kind,
        mode: int,
        uid: int,
        gid: int,
        mtime_ns: int,
        size: int,
        target: str | None,
        extents: tuple[Extent, ...],
        attributes: Mapping[str, ExtensionValue],
    ) -> Self:
        # The native reader has already checked every metadata field.
        entry = object.__new__(cls)
        attrs = _Attributes(attributes) if attributes else _EMPTY_ATTRIBUTES
        object.__setattr__(entry, "path", path)
        object.__setattr__(entry, "size", size)
        object.__setattr__(entry, "kind", kind)
        object.__setattr__(entry, "mode", mode)
        object.__setattr__(entry, "uid", uid)
        object.__setattr__(entry, "gid", gid)
        object.__setattr__(entry, "mtime_ns", mtime_ns)
        object.__setattr__(entry, "target", target)
        object.__setattr__(entry, "optional_attributes", attrs)
        object.__setattr__(entry, "extents", extents)
        return entry

    def __reduce__(self) -> tuple[Callable[..., Self], tuple[object, ...]]:
        # Restore immutable attributes and reader-owned extents after pickling.
        return type(self)._from_archive, (
            self.path,
            self.kind,
            self.mode,
            self.uid,
            self.gid,
            self.mtime_ns,
            self.size,
            self.target,
            self.extents,
            self.optional_attributes,
        )

    @classmethod
    def directory(
        cls,
        path: MemberPath,
        *,
        mode: int | None = None,
        uid: int = 0,
        gid: int = 0,
        mtime_ns: int = 0,
        optional_attributes: Mapping[str, ExtensionValue] = _EMPTY_ATTRIBUTES,
    ) -> Self:
        """Describe a directory with a default mode of 0o755."""
        return cls(
            path,
            kind="directory",
            mode=mode,
            uid=uid,
            gid=gid,
            mtime_ns=mtime_ns,
            optional_attributes=optional_attributes,
        )

    @classmethod
    def symlink(
        cls,
        path: MemberPath,
        target: MemberPath,
        *,
        mode: int | None = None,
        uid: int = 0,
        gid: int = 0,
        mtime_ns: int = 0,
        optional_attributes: Mapping[str, ExtensionValue] = _EMPTY_ATTRIBUTES,
    ) -> Self:
        """Describe a symlink without resolving or requiring its target."""
        return cls(
            path,
            kind="symlink",
            target=target,
            mode=mode,
            uid=uid,
            gid=gid,
            mtime_ns=mtime_ns,
            optional_attributes=optional_attributes,
        )


if sys.version_info >= (3, 14):
    Readable: TypeAlias = io.Reader[bytes]
    Writable: TypeAlias = io.Writer[bytes]
else:

    class Readable(Protocol):
        """Binary stream that supplies bytes on demand."""

        def read(self, size: int = -1, /) -> bytes: ...

    class Writable(Protocol):
        """Binary stream that reports how many bytes it accepted."""

        def write(self, data: bytes, /) -> int: ...


_ReadResult: TypeAlias = bytes | Awaitable[bytes]
_Read = TypeVar("_Read", bound=_ReadResult, covariant=True)


class _SizedReader(Protocol[_Read]):
    """The SDK always passes a size, so read() without arguments is optional."""

    def read(self, size: int, /) -> _Read: ...


AsyncReadable: TypeAlias = _SizedReader[Awaitable[bytes]]


class AsyncWritable(Protocol):
    """An asynchronous output that reports the number of bytes accepted."""

    def write(self, data: bytes, /) -> Awaitable[int]: ...


class Seekable(_SizedReader[bytes], Protocol):
    """A borrowed binary stream with a restorable position."""

    def seek(self, offset: int, whence: int = 0, /) -> int: ...
    def tell(self) -> int: ...


class AsyncSeekable(AsyncReadable, Protocol):
    """An async binary reader. Position operations may be synchronous."""

    def seek(self, offset: int, whence: int = 0, /) -> int | Awaitable[int]: ...
    def tell(self) -> int | Awaitable[int]: ...


class _RangeReader(Protocol[_Read]):
    """A borrowed immutable object with exact reads at byte offsets."""

    @property
    def size(self) -> int: ...
    def read_range(self, offset: int, length: int, /) -> _Read: ...


Source: TypeAlias = _RangeReader[bytes]
AsyncSource: TypeAlias = _RangeReader[Awaitable[bytes]]

_WriteResult: TypeAlias = int | Awaitable[int | None] | None
_Write = TypeVar("_Write", bound=_WriteResult, covariant=True)
_SyncHook: TypeAlias = Callable[[], None]
_Hook: TypeAlias = Callable[[], Awaitable[None] | None]
_Publish: TypeAlias = Callable[[], str | Awaitable[str | None] | None]


@dataclass(frozen=True, slots=True)
class _Destination(Generic[_Write]):
    write: Callable[[bytes], _Write]
    flush: _Hook | None
    publish: _Publish | None
    abort: _Hook | None
    close: _Hook | None


@overload
def destination(
    write: Callable[[bytes], _Write],
    *,
    flush: _SyncHook | None = None,
    publish: Callable[[], str | None] | None = None,
    abort: _SyncHook | None = None,
    close: _SyncHook | None = None,
) -> _Destination[_Write]: ...


@overload
def destination(
    write: Callable[[bytes], _Write],
    *,
    flush: _Hook | None = None,
    publish: _Publish | None = None,
    abort: _Hook | None = None,
    close: _Hook | None = None,
) -> _Destination[_Write | Awaitable[int | None]]: ...


def destination(
    write: Callable[[bytes], _WriteResult],
    *,
    flush: _Hook | None = None,
    publish: _Publish | None = None,
    abort: _Hook | None = None,
    close: _Hook | None = None,
) -> _Destination[_WriteResult]:
    """Adapt a byte consumer, optionally with a staged publication lifecycle.

    write(data) returns a byte count or None for all bytes. finish flushes,
    successful close publishes, and abort discards unpublished output. The
    close callback runs last on either exit. Use aopen for async callbacks.
    """
    if not callable(write):
        raise TypeError("write must be callable")
    for callback in (flush, publish, abort, close):
        if callback is not None and not callable(callback):
            raise TypeError("destination callbacks must be callable")
    return _Destination(write, flush, publish, abort, close)


Path: TypeAlias = str | os.PathLike[str] | os.PathLike[bytes]
_InputHandle: TypeAlias = Seekable | Source
_AsyncInputHandle: TypeAlias = Seekable | AsyncSeekable | _RangeReader[_ReadResult]
Input: TypeAlias = Path | Buffer | _InputHandle | AbstractContextManager[_InputHandle]
AsyncInput: TypeAlias = (
    Path
    | Buffer
    | _AsyncInputHandle
    | AbstractContextManager[_AsyncInputHandle]
    | AbstractAsyncContextManager[_AsyncInputHandle]
)
_Sink: TypeAlias = Writable | _Destination[int | None]
_AsyncSink: TypeAlias = Writable | AsyncWritable | asyncio.StreamWriter | _Destination[_WriteResult]
Destination: TypeAlias = Path | _Sink
AsyncDestination: TypeAlias = Path | _AsyncSink
Body: TypeAlias = Buffer | _SizedReader[bytes]
AsyncBody: TypeAlias = Body | AsyncReadable
StorageOptions: TypeAlias = Mapping[str, object]
Locator: TypeAlias = Callable[[Extent], str]
AsyncLocator: TypeAlias = Callable[[Extent], str | Awaitable[str]]


_S = TypeVar("_S", covariant=True)


class _Opener(Protocol[_S]):
    """Open the same complete decoded object on every resolution of a locator or fail."""

    def open(self, locator: str, /) -> _S: ...


ExternalResolver: TypeAlias = _Opener[Input]
AsyncExternalResolver: TypeAlias = _Opener[AsyncInput | Awaitable[AsyncInput]]
Resolver: TypeAlias = Callable[[str], Input] | ExternalResolver
AsyncResolver: TypeAlias = (
    Callable[[str], AsyncInput | Awaitable[AsyncInput]] | AsyncExternalResolver
)
