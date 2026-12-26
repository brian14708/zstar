"""Storage ownership, staged local publication and the path adapter interface."""

from __future__ import annotations

import os
import tempfile
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, BinaryIO, Protocol, Self, TypeVar, cast
from urllib.parse import unquote, urlsplit

from ._util import capture, drain, immediate, invoke, raise_errors
from .types import AsyncSource, AsyncWritable, Source, StorageOptions, Writable, _Hook

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

Cancelled = Callable[[], bool]


class Stage(Protocol):
    """A destination opened after native validation and cleaned up on every exit."""

    def acquire(self) -> Writable: ...
    def publish(self, cancelled: Cancelled) -> str | None: ...
    def cleanup(self) -> None: ...


class AsyncStage(Protocol):
    async def acquire(self) -> AsyncWritable: ...
    async def publish(self, cancelled: Cancelled) -> str | None: ...
    async def cleanup(self) -> None: ...


class StagedFile:
    """Close the private file before replacing the destination."""

    is_local: bool = True

    def __init__(self, path: str):
        self.path = path
        self.temp = ""
        self.file: BinaryIO

    def acquire(self) -> Writable:
        directory, name = os.path.split(self.path)
        if not name or name in (".", ".."):
            # A trailing separator requires a directory, even if a file exists
            # at the spelling without it. Preserve the OS error for bad paths.
            os.stat(self.path)
            raise IsADirectoryError(self.path)
        # Let the OS traverse the original parent (including symlinks and
        # "..") before tempfile normalizes its argument. Keep the final name
        # intact so replacement operates on the directory entry itself.
        os.stat(os.path.join(directory, "."))
        directory = os.path.realpath(directory or ".", strict=True)
        self.path = os.path.join(directory, name)
        if os.path.isdir(self.path):
            raise IsADirectoryError(self.path)
        handle = tempfile.NamedTemporaryFile(  # noqa: SIM115 - lives until publication
            mode="wb", prefix=".zstar-", dir=directory, delete=False
        )
        self.file = cast(BinaryIO, handle)
        self.temp = os.fsdecode(handle.name)
        return self.file

    def replace(self) -> None:
        os.replace(self.temp, self.path)

    def remove(self) -> None:
        os.unlink(self.temp)

    def publish(self, cancelled: Cancelled) -> None:
        self.file.close()
        if not cancelled():
            self.replace()
            self.temp = ""

    def cleanup(self) -> None:
        if not self.temp:
            return
        errors: list[BaseException] = []
        with capture(errors):
            self.file.close()
        with capture(errors), suppress(FileNotFoundError):
            self.remove()
        raise_errors(errors)


_T = TypeVar("_T")
# Rust calls the resolver in the context of the read or copy that requested it.
external_sources: ContextVar[Snapshot] = ContextVar("external sources")


class Snapshot:
    """Share the archive validator and keep external handles local to a read or member."""

    def __init__(
        self, max_read_bytes: int, *, has_resolver: bool = False, parent: Snapshot | None = None
    ) -> None:
        self.max_read_bytes = max_read_bytes
        self._has_resolver = parent is not None or has_resolver
        self._lock = threading.Lock()
        self._refs = 1
        self.validator: Callable[[], None] | None = parent.validator if parent is not None else None
        self._closers: list[_Hook] = []
        self._clients: dict[str, object] = {}
        self.parent: Snapshot | None = parent.retain() if parent is not None else None
        self.version_id: str | None = None

    def own(self, close: _Hook) -> None:
        self._closers.append(close)

    def check(self) -> None:
        validator = self.validator
        if validator is not None:
            validator()

    def client(self, key: str, create: Callable[[], tuple[_T, _Hook]]) -> _T:
        """Share default external transports across cursors, never their validators."""
        if self.parent is not None:
            return self.parent.client(key, create)
        with self._lock:
            if key not in self._clients:
                client, close = create()
                self._clients[key] = client
                self.own(close)
            return cast(_T, self._clients[key])

    def retain(self) -> Self:
        with self._lock:
            if not self._refs:
                raise ValueError("archive snapshot is closed")
            self._refs += 1
        return self

    def member(self) -> Snapshot:
        """Only a resolver can acquire extra resources for an open member."""
        return Snapshot(self.max_read_bytes, parent=self) if self._has_resolver else self.retain()

    def _drop(self) -> bool:
        with self._lock:
            self._refs -= 1
            if self._refs:
                return False
            self.validator = None
            self._clients.clear()
            return True

    def release(self) -> None:
        if self._drop():
            self._close_sources(final=True)

    def _close_sources(self, *, final: bool = False) -> None:
        errors: list[BaseException] = []
        while self._closers:
            with capture(errors):
                immediate(self._closers.pop()())
        if final and self.parent is not None:
            with capture(errors):
                self.parent.release()
        raise_errors(errors)

    async def arelease(self) -> None:
        if self._drop():
            await self._aclose_sources(final=True)

    async def _aclose_sources(self, *, final: bool = False) -> None:
        errors: list[BaseException] = []
        while self._closers:
            with capture(errors):
                await drain(invoke(self._closers.pop()))
        if final and self.parent is not None:
            with capture(errors):
                await self.parent.arelease()
        raise_errors(errors)

    @contextmanager
    def resolving(self) -> Generator[None, None, None]:
        if not self._has_resolver:
            yield
            return
        token = external_sources.set(self)
        try:
            yield
        finally:
            external_sources.reset(token)

    @contextmanager
    def positional(self) -> Generator[Callable[[], None] | None, None, None]:
        """Bulk copies release each member's external sources before opening the next."""
        if not self._has_resolver:
            yield None
            return
        scope = Snapshot(self.max_read_bytes, parent=self)
        errors: list[BaseException] = []
        with capture(errors), scope.resolving():
            yield scope._close_sources
        with capture(errors):
            scope.release()
        raise_errors(errors)

    @asynccontextmanager
    async def apositional(self) -> AsyncGenerator[Callable[[], Awaitable[None]] | None, None]:
        if not self._has_resolver:
            yield None
            return
        scope = Snapshot(self.max_read_bytes, parent=self)
        errors: list[BaseException] = []
        with capture(errors), scope.resolving():
            yield scope._aclose_sources
        with capture(errors):
            await scope.arelease()
        raise_errors(errors)


@dataclass(frozen=True, slots=True)
class Location:
    """A path with deferred input discovery and output staging."""

    path: str

    def open_source(self, snapshot: Snapshot) -> str | bytes | Source:
        return self.path

    async def aopen_source(self, snapshot: Snapshot) -> str | bytes | AsyncSource:
        return self.path

    def stage(self) -> Stage:
        return StagedFile(self.path)

    def astage(self) -> Stage | AsyncStage:
        return self.stage()


def bind(
    source: _T,
    options: StorageOptions | None = None,
    fs: AbstractFileSystem | None = None,
    protocol: str | None = None,
) -> _T | Location:
    """Route SDK paths, external locators and chained URLs without opening a client."""
    path: str
    if isinstance(source, str):
        path = source
        if "://" in path:
            protocol = path.split("://", 1)[0].lower()
    elif isinstance(source, os.PathLike):
        path = os.fsdecode(source)
    else:
        return source
    if fs is not None:
        supported = fs.protocol
        if isinstance(supported, str):
            supported = (supported,)
        if protocol is None:
            protocol = supported[0]
        elif protocol not in supported:
            raise ValueError("filesystem and storage protocol disagree")
    if protocol is None:
        return Location(path)
    if protocol in ("file", "local"):
        return _local(path)
    if protocol in ("http", "https") and "://" not in path:
        path = f"{protocol}://{path}"
    if protocol == "s3a":
        protocol = "s3"
    if protocol not in ("memory", "http", "https", "s3"):
        raise ValueError(f"unsupported archive protocol {protocol!r}")
    from ._fsspec_storage import FsspecLocation

    return FsspecLocation(path, protocol=protocol, options=options or {}, fs=fs)


def _local(path: str) -> Location:
    if path.lower().startswith("file://"):
        parts = urlsplit(path)
        if parts.netloc not in ("", "localhost"):
            raise ValueError("file URLs must be local")
        path = unquote(parts.path)
        if os.name == "nt" and path.startswith("/") and path[2:3] == ":":
            path = path[1:]
    elif path.lower().startswith("local://"):
        path = path[8:]
    return Location(path)
