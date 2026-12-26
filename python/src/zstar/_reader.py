"""Snapshot-bound archive handles, lazy scans, and independent member cursors."""

from __future__ import annotations

import asyncio
import io
import operator
import os
import threading
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Generator, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Generic, Self, SupportsIndex, TypeVar

from ._io import ReadBuffer
from ._storage import Snapshot
from ._util import (
    Acquisition,
    callback_scope,
    check_reentry,
    cleanup,
    drain,
    join,
    override,
    start,
)
from .types import Buffer, Entry, MemberPath, _integer, _member_path

if TYPE_CHECKING:
    from . import _native

_T = TypeVar("_T")
_CHUNK = 1 << 20


class _Lease(Generic[_T]):
    def __init__(self, native: _T, snapshot: Snapshot):
        self._native: _T | None = native
        self._snapshot = snapshot

    @property
    def closed(self) -> bool:
        return self._native is None

    def _check(self) -> _T:
        if self._native is None:
            raise ValueError("I/O operation on closed archive handle")
        self._snapshot.check()
        return self._native


class _Handle(_Lease[_T]):
    def __init__(self, native: _T, snapshot: Snapshot):
        super().__init__(native, snapshot)
        self._lock = threading.RLock()

    @contextmanager
    def _borrow(self) -> Generator[_T, None, None]:
        # A concurrent close must not release a transport during native I/O.
        with self._lock:
            native = self._check()
            self._snapshot.retain()
        try:
            yield native
        finally:
            self._snapshot.release()

    def close(self) -> None:
        with self._lock:
            if self._native is not None:
                self._native = None
                self._snapshot.release()

    def __enter__(self) -> Self:
        self._check()
        return self

    def __exit__(self, typ: object, exc: BaseException | None, tb: object) -> None:
        with cleanup(exc):
            self.close()

    def __del__(self) -> None:
        if getattr(self, "_native", None) is not None:
            self.close()


class _AsyncHandle(_Lease[_T]):
    def __init__(self, native: _T, snapshot: Snapshot):
        self._loop = asyncio.get_running_loop()
        self._closing: asyncio.Task[None] | None = None
        super().__init__(native, snapshot)

    @override
    def _check(self) -> _T:
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("async archive handles belong to their opening loop")
        return super()._check()

    @asynccontextmanager
    async def _borrow(self) -> AsyncGenerator[_T, None]:
        native = self._check()
        self._snapshot.retain()
        try:
            yield native
        finally:
            await self._snapshot.arelease()

    async def close(self) -> None:
        with callback_scope(self, "reader"):
            if asyncio.get_running_loop() is not self._loop:
                raise RuntimeError("async archive handles belong to their opening loop")
            if self._closing is None:
                self._native = None
                self._closing = start(self._snapshot.arelease())
            await join(self._closing)

    aclose = close

    async def __aenter__(self) -> Self:
        self._check()
        return self

    async def __aexit__(self, typ: object, exc: BaseException | None, tb: object) -> None:
        with cleanup(exc):
            await self.close()

    def __del__(self) -> None:
        if getattr(self, "_native", None) is not None and not self._loop.is_closed():
            snapshot = self._snapshot
            self._loop.call_soon_threadsafe(lambda: start(snapshot.arelease()))


def _next_entry(batch: deque[Entry | BaseException]) -> Entry:
    # A namespace error belongs after the last valid entry in its page.
    value = batch.popleft()
    if isinstance(value, BaseException):
        raise value
    return value


class Entries(_Handle["_native._Entries"], Iterator[Entry]):
    """A lazy metadata scan. Close it to release the snapshot when stopping early."""

    def __init__(self, native: _native._Entries, snapshot: Snapshot):
        super().__init__(native, snapshot)
        self._pending: deque[Entry | BaseException] = deque()

    def __next__(self) -> Entry:
        with self._lock:
            if self.closed:
                raise StopIteration
            try:
                if self._pending:
                    self._check()
                else:
                    with callback_scope(self, "iterator"), self._borrow() as cursor:
                        self._pending.extend(cursor.next_batch())
                if self._pending:
                    return _next_entry(self._pending)
            except BaseException as exc:
                with cleanup(exc):
                    self.close()
                raise
            self.close()
            raise StopIteration


class AsyncEntries(_AsyncHandle["_native._AsyncEntries"], AsyncIterator[Entry]):
    """A lazy async metadata scan. Await aclose() when stopping early."""

    def __init__(self, native: _native._AsyncEntries, snapshot: Snapshot):
        super().__init__(native, snapshot)
        self._reading = asyncio.Lock()
        self._pending: deque[Entry | BaseException] = deque()

    async def __anext__(self) -> Entry:
        if self._reading.locked():
            check_reentry(self, "iterator")
        async with self._reading:
            if self.closed:
                raise StopAsyncIteration
            try:
                if self._pending:
                    self._check()
                else:
                    with callback_scope(self, "iterator"):
                        async with self._borrow() as cursor:
                            self._pending.extend(await drain(cursor.next_batch()))
                if self._pending:
                    return _next_entry(self._pending)
            except BaseException as exc:
                with cleanup(exc):
                    await self.close()
                raise
            await self.close()
            raise StopAsyncIteration


def _writable_view(buffer: Buffer) -> memoryview:
    with memoryview(buffer) as view:
        if view.readonly:
            raise TypeError("readinto requires a writable buffer")
        return view.cast("B")


class _Position:
    """Logical positions can exceed EOF. The native cursor stays in bounds."""

    mode = "rb"

    def __init__(self, name: str, size: int, max_range_bytes: int):
        self.name = name
        self.size = size
        # A nested archive can cap its footer prefetch before calling read_range.
        self.max_range_bytes = max_range_bytes
        self._pos = 0
        self._pending = b""
        self._index = 0

    def _check(self) -> object:
        raise NotImplementedError

    def seekable(self) -> bool:
        self._check()
        return True

    def readable(self) -> bool:
        self._check()
        return True

    def writable(self) -> bool:
        self._check()
        return False

    def tell(self) -> int:
        self._check()
        return self._pos

    def seek(self, offset: SupportsIndex, whence: SupportsIndex = os.SEEK_SET) -> int:
        self._check()
        origin = operator.index(whence)
        if origin not in (os.SEEK_SET, os.SEEK_CUR, os.SEEK_END):
            raise ValueError("invalid whence")
        result = (0, self._pos, self.size)[origin] + operator.index(offset)
        if result < 0:
            raise ValueError("negative seek position")
        self._pending = b""
        self._index = 0
        self._pos = result
        return result

    def _length(self, size: SupportsIndex | None) -> int:
        left = max(self.size - self._pos, 0)
        n = -1 if size is None else operator.index(size)
        return left if n < 0 else min(left, n)

    def _take(self, limit: int) -> bytes:
        # Advance an index instead of copying the rest of the block per line.
        part = self._pending[self._index : self._index + limit]
        self._index += len(part)
        if self._index == len(self._pending):
            self._pending = b""
            self._index = 0
        self._pos += len(part)
        return part

    def _line(self, size: SupportsIndex | None, parts: ReadBuffer) -> Iterator[int]:
        # RawIOBase defaults to a separate read(1) per byte. Only line reads
        # look ahead, and keep the unused suffix for subsequent operations.
        left = self._length(size)
        while left:
            if not self._pending:
                yield min(left, io.DEFAULT_BUFFER_SIZE, _CHUNK)
            newline = self._pending.find(b"\n", self._index, self._index + left)
            if newline >= 0:
                parts.append(self._take(newline + 1 - self._index))
                break
            part = self._take(left)
            parts.append(part)
            left -= len(part)

    def _chunks(self, length: int, output: ReadBuffer | memoryview) -> Iterator[tuple[int, int]]:
        start = 0
        if self._pending and length:
            prefix = self._take(length)
            start = len(prefix)
            if isinstance(output, ReadBuffer):
                output.append(prefix)
            else:
                output[:start] = prefix
        for index in range(start, length, _CHUNK):
            count = min(_CHUNK, length - index)
            yield index, count
            # Advance only after the native read has succeeded.
            self._pos += count


class MemberReader(_Handle["_native._Cursor"], _Position, io.RawIOBase):
    """Unbuffered binary file with a private cursor and a native decoded-frame cache."""

    def __init__(self, name: str, cursor: _native._Cursor, snapshot: Snapshot):
        _Handle.__init__(self, cursor, snapshot)
        _Position.__init__(self, name, cursor.size, snapshot.max_read_bytes)

    @override
    def close(self) -> None:
        check_reentry(self, "member")
        with self._lock:
            try:
                io.RawIOBase.close(self)
            finally:
                super().close()

    @override
    def seek(self, offset: SupportsIndex, whence: SupportsIndex = os.SEEK_SET) -> int:
        check_reentry(self, "member")
        with self._lock:
            return super().seek(offset, whence)

    @contextmanager
    def _stream(self) -> Generator[_native._Cursor, None, None]:
        with callback_scope(self, "member"), self._lock, self._snapshot.resolving():
            yield self._check()

    @override
    def read(self, size: SupportsIndex | None = -1) -> bytes:
        with self._stream() as cursor:
            parts = ReadBuffer()
            for _, count in self._chunks(self._length(size), parts):
                parts.append(cursor.read(self._pos, count))
            return parts.getvalue()

    @override
    def readline(self, size: SupportsIndex | None = -1, /) -> bytes:
        with self._stream() as cursor:
            parts = ReadBuffer()
            for count in self._line(size, parts):
                self._pending = cursor.read(self._pos, count, one_extent=True)
            return parts.getvalue()

    @override
    def readinto(self, buffer: Buffer, /) -> int:
        with _writable_view(buffer) as view, self._stream() as cursor:
            length = self._length(len(view))
            for start, count in self._chunks(length, view):
                view[start : start + count] = cursor.read(self._pos, count)
            return length

    @override
    def write(self, b: Buffer, /) -> int:
        self._check()
        raise io.UnsupportedOperation("member is not writable")

    def read_range(self, offset: int, length: int) -> bytes:
        """Read an exact in-bounds range without moving this cursor."""
        _integer("offset", offset)
        _integer("length", length)
        with callback_scope(self, "member"), self._borrow() as cursor, self._snapshot.positional():
            return cursor.read_range(offset, length)


class AsyncMemberReader(_AsyncHandle["_native._AsyncCursor"], _Position):
    """Awaitable reads with synchronous position-only operations."""

    def __init__(self, name: str, cursor: _native._AsyncCursor, snapshot: Snapshot):
        _AsyncHandle.__init__(self, cursor, snapshot)
        _Position.__init__(self, name, cursor.size, snapshot.max_read_bytes)
        self._reading = asyncio.Lock()

    @override
    def seek(self, offset: SupportsIndex, whence: SupportsIndex = os.SEEK_SET) -> int:
        if self._reading.locked():
            raise RuntimeError("cannot seek during an active read")
        return super().seek(offset, whence)

    @asynccontextmanager
    async def _stream(self) -> AsyncGenerator[_native._AsyncCursor, None]:
        with callback_scope(self, "member"), self._snapshot.resolving():
            async with self._reading, self._borrow() as cursor:
                yield cursor

    async def read(self, size: SupportsIndex | None = -1) -> bytes:
        async with self._stream() as cursor:
            parts = ReadBuffer()
            for _, count in self._chunks(self._length(size), parts):
                parts.append(await drain(cursor.read(self._pos, count)))
            return parts.getvalue()

    async def readline(self, size: SupportsIndex | None = -1, /) -> bytes:
        async with self._stream() as cursor:
            parts = ReadBuffer()
            for count in self._line(size, parts):
                self._pending = await drain(cursor.read(self._pos, count, one_extent=True))
            return parts.getvalue()

    async def __aiter__(self) -> AsyncGenerator[bytes, None]:
        while line := await self.readline():
            yield line

    async def readinto(self, buffer: Buffer, /) -> int:
        with _writable_view(buffer) as view:
            async with self._stream() as cursor:
                length = self._length(len(view))
                for start, count in self._chunks(length, view):
                    view[start : start + count] = await drain(cursor.read(self._pos, count))
                return length

    async def read_range(self, offset: int, length: int) -> bytes:
        """Read an exact in-bounds range without moving this cursor."""
        _integer("offset", offset)
        _integer("length", length)
        with callback_scope(self, "member"):
            async with self._borrow() as cursor, self._snapshot.apositional():
                return await drain(cursor.read_range(offset, length))


class Reader(_Handle["_native._Reader"]):
    """An immutable archive snapshot returned by zstar.open(source)."""

    @property
    def version_id(self) -> str | None:
        return self._snapshot.version_id

    def verify(self) -> None:
        """Check all frames and the physical tar against the manifest, without external I/O."""
        with self._borrow() as archive:
            archive.verify()

    def get(self, path: MemberPath) -> Entry | None:
        """Return the entry without following symlinks, or None if absent."""
        with self._borrow() as archive:
            return archive.get(_member_path(path))

    def entries(self, path: MemberPath = "", *, max_depth: int | None = None) -> Entries:
        """Scan descendants in UTF-8 order. Use max_depth=1 for direct children."""
        if max_depth is not None:
            _integer("max_depth", max_depth, 1)
        with self._borrow() as archive:
            return Entries(archive.entries(_member_path(path), max_depth), self._snapshot.retain())

    __iter__ = entries

    def open(self, path: MemberPath) -> MemberReader:
        """Open a regular file with its own seekable binary cursor."""
        with self._borrow() as archive:
            name = _member_path(path)
            return MemberReader(name, archive.open(name), self._snapshot.member())

    def read(
        self, path: MemberPath, size: SupportsIndex | None = -1, *, offset: SupportsIndex = 0
    ) -> bytes:
        """Read up to size bytes at offset, or through EOF if size is negative or None."""
        with self.open(path) as stream:
            if start := operator.index(offset):
                stream.seek(start)
            return stream.read(size)


class AsyncReader(_AsyncHandle["_native._AsyncReader"]):
    """An archive snapshot bound to the event loop that awaited zstar.aopen(source)."""

    @property
    def version_id(self) -> str | None:
        return self._snapshot.version_id

    async def verify(self) -> None:
        """Check all frames and the physical tar against the manifest, without external I/O."""
        async with self._borrow() as archive:
            await drain(archive.verify())

    async def get(self, path: MemberPath) -> Entry | None:
        """Return the entry without following symlinks, or None if absent."""
        async with self._borrow() as archive:
            return await drain(archive.get(_member_path(path)))

    def entries(self, path: MemberPath = "", *, max_depth: int | None = None) -> AsyncEntries:
        """Scan descendants in UTF-8 order. Use max_depth=1 for direct children."""
        if max_depth is not None:
            _integer("max_depth", max_depth, 1)
        return AsyncEntries(
            self._check().entries(_member_path(path), max_depth), self._snapshot.retain()
        )

    __aiter__ = entries

    def open(self, path: MemberPath) -> Acquisition[AsyncMemberReader]:
        """Open a regular file with its own cursor. Use async with or await the stream."""

        async def acquire() -> AsyncMemberReader:
            async with self._borrow() as archive:
                name = _member_path(path)
                cursor = await drain(archive.open(name))
                return AsyncMemberReader(name, cursor, self._snapshot.member())

        return Acquisition(acquire)

    async def read(
        self, path: MemberPath, size: SupportsIndex | None = -1, *, offset: SupportsIndex = 0
    ) -> bytes:
        """Read up to size bytes at offset, or through EOF if size is negative or None."""
        async with self.open(path) as stream:
            if start := operator.index(offset):
                stream.seek(start)
            return await stream.read(size)
