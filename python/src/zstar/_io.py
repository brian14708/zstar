"""Translate binary streams and range sources for the native readers and writers."""

from __future__ import annotations

import asyncio
import inspect
import io
import os
import threading
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Iterator
from concurrent.futures import Future
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    ExitStack,
    asynccontextmanager,
    closing,
    contextmanager,
)
from contextvars import copy_context
from typing import TYPE_CHECKING, Protocol, TypeGuard, TypeVar, cast

from ._storage import AsyncStage, Cancelled, Location, Snapshot, Stage
from ._util import (
    callback_scope,
    capture,
    cleanup,
    drain,
    immediate,
    inherit_callbacks,
    invoke,
    join,
    raise_errors,
    require_sync,
)
from .types import (
    _U64,
    AsyncInput,
    AsyncSeekable,
    Buffer,
    Input,
    Seekable,
    _AsyncSink,
    _Destination,
    _Hook,
    _integer,
    _RangeReader,
    _ReadResult,
    _Sink,
    _WriteResult,
)

if TYPE_CHECKING:
    from . import _native


_T = TypeVar("_T")
_waiters: dict[int, deque[Future[None]]] = {}
_lock = threading.Lock()


@contextmanager
def _turn(stream: object) -> Generator[Future[None] | None, None, None]:
    """Serialize borrowed cursor access across handles, threads and event loops."""
    with callback_scope(stream, "borrowed stream"):
        key = id(stream)
        waiter: Future[None] | None = None
        with _lock:
            queue = _waiters.get(key)
            if queue is None:
                queue = _waiters[key] = deque()
            else:
                # Only contended reads need a cross-thread future.
                waiter = Future()
                queue.append(waiter)
        try:
            yield waiter
        finally:
            with _lock:
                following = queue.popleft() if queue else None
                if following is None:
                    del _waiters[key]
            if following is not None:
                following.set_result(None)


def buffer_bytes(value: Buffer) -> bytes:
    """Retain immutable bytes and snapshot other buffers in logical byte order."""
    if isinstance(value, bytes):
        return value
    with memoryview(value) as view:
        return view.tobytes()


def stream_bytes(part: Buffer | None) -> bytes:
    """RawIOBase signals a nonblocking read with None, including at the EOF check."""
    if part is None:
        raise BlockingIOError("binary input would block")
    return buffer_bytes(part)


class ReadBuffer:
    """Return single reads directly and coalesce short reads as they arrive."""

    __slots__ = ("_data",)

    def __init__(self) -> None:
        self._data: bytes | io.BytesIO = b""

    def append(self, chunk: bytes) -> None:
        if isinstance(self._data, bytes):
            if not self._data:
                self._data = chunk
                return
            first = self._data
            self._data = io.BytesIO()
            self._data.write(first)
        self._data.write(chunk)

    def getvalue(self) -> bytes:
        data = self._data
        return data if isinstance(data, bytes) else data.getvalue()

    def consume(self, part: Buffer | None, remaining: int) -> int:
        """Append a bounded stream read and return the outstanding byte count."""
        data = stream_bytes(part)
        if not data:
            raise EOFError("unexpected end of archive input")
        if len(data) > remaining:
            raise OSError("input returned more bytes than requested")
        self.append(data)
        return remaining - len(data)


def _methods(stream: object) -> list[object]:
    methods: list[object] = [getattr(stream, name, None) for name in ("read", "seek", "tell")]
    if isinstance(stream, io.TextIOBase) or not all(map(callable, methods)):
        raise TypeError("expected a path, bytes, range source, or seekable binary input")
    return methods


@contextmanager
def _positioned(
    stream: Seekable, offset: int, whence: int = os.SEEK_SET
) -> Generator[None, None, None]:
    with _turn(stream) as ready:
        if ready is not None:
            ready.result()
        original = immediate(stream.tell())
        try:
            immediate(stream.seek(offset, whence))
            yield
        finally:
            immediate(stream.seek(original))


@asynccontextmanager
async def _apositioned(
    stream: AsyncSeekable, offset: int, whence: int = os.SEEK_SET
) -> AsyncGenerator[None, None]:
    with _turn(stream) as ready:
        if ready is not None:
            await drain(asyncio.wrap_future(ready))
        original = await invoke(stream.tell)
        try:
            await invoke(stream.seek, offset, whence)
            yield
        finally:
            await invoke(stream.seek, original)


def _borrowed(stream: Seekable) -> tuple[int, Callable[[int, int], bytes]]:
    with _positioned(stream, 0, os.SEEK_END):
        length = immediate(stream.tell())
        _integer("source size", length)

    def read(offset: int, count: int) -> bytes:
        with _positioned(stream, offset):
            parts = ReadBuffer()
            while count:
                count = parts.consume(immediate(stream.read(count)), count)
            return parts.getvalue()

    return length, read


async def _async_borrowed(
    stream: AsyncSeekable,
) -> tuple[int, Callable[[int, int], Awaitable[bytes]]]:
    async with _apositioned(stream, 0, os.SEEK_END):
        length = await invoke(stream.tell)
        _integer("source size", length)

    async def read(offset: int, count: int) -> bytes:
        async with _apositioned(stream, offset):
            parts = ReadBuffer()
            while count:
                count = parts.consume(await invoke(stream.read, count), count)
            return parts.getvalue()

    return length, read


def _ranges(source: object) -> tuple[int, int, Callable[[int, int], _ReadResult]]:
    reader = cast(_RangeReader[_ReadResult], source)
    try:
        size = reader.size
    except AttributeError as exc:
        raise TypeError("a range source requires an integer size") from exc
    limit = getattr(reader, "max_range_bytes", _U64)
    _integer("source size", size)
    _integer("max_range_bytes", limit)
    read = reader.read_range
    if not callable(read):
        raise TypeError("read_range must be callable")
    return size, limit, read


def _borrowed_input(source: object) -> bool:
    # Files, member readers and memoryviews can be context managers themselves.
    return hasattr(source, "read") or hasattr(source, "read_range") or isinstance(source, Buffer)


def _enter(manager: AbstractContextManager[_T]) -> tuple[_T, Callable[[], None]]:
    # The final handle can close in a different thread. ContextVar tokens
    # must be reset in the exact Context that created them.
    context = copy_context()
    stack = ExitStack()
    source = context.run(stack.enter_context, manager)
    if isinstance(manager, closing):
        require_sync(getattr(source, "close", None))

    def close() -> None:
        inherit_callbacks(context)
        context.run(stack.close)

    return source, close


async def _aenter(manager: AbstractAsyncContextManager[_T]) -> tuple[_T, _Hook]:
    """Keep both sides of async with in one task until the last handle closes."""
    opened: asyncio.Future[_T] = asyncio.get_running_loop().create_future()
    release = asyncio.Event()

    async def manage() -> None:
        async with manager as handle:
            opened.set_result(handle)
            await release.wait()

    context = copy_context()
    owner = asyncio.create_task(manage(), context=context)

    async def close() -> None:
        inherit_callbacks(context)
        release.set()
        await join(owner)

    try:
        await asyncio.wait((opened, owner), return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError as exc:
        with cleanup(exc):
            await close()
        raise
    if owner.done():
        owner.result()  # Propagate a failed __aenter__.
    return opened.result(), close


def prepare(source: Input | Location, snapshot: Snapshot) -> _native.Input:
    if isinstance(source, bytes):
        return source
    if isinstance(source, Location):
        source = source.open_source(snapshot)
    elif isinstance(source, AbstractContextManager) and not _borrowed_input(source):
        handle, close = _enter(source)
        # Release an invalid source before the next open attempt.
        try:
            data = _input(handle)
        except BaseException as exc:
            with cleanup(exc):
                close()
            raise
        snapshot.own(close)
        return data
    elif isinstance(source, AbstractAsyncContextManager) and not _borrowed_input(source):
        raise TypeError("use zstar.aopen with an async source context manager")
    return _input(source)


def _input(source: object) -> _native.Input:
    if isinstance(source, str):
        return source
    if hasattr(source, "read_range"):
        size, limit, read = _ranges(source)
        require_sync(read)
        return size, limit, lambda offset, n: immediate(read(offset, n))
    if not hasattr(source, "read"):
        return buffer_bytes(cast(Buffer, source))
    require_sync(*_methods(source))
    size, read = _borrowed(cast(Seekable, source))
    return size, _U64, read


async def aprepare(source: AsyncInput | Location, snapshot: Snapshot) -> _native.AsyncInput:
    if isinstance(source, bytes):
        return source
    if isinstance(source, Location):
        return await _ainput(await source.aopen_source(snapshot))
    close: _Hook
    if isinstance(source, AbstractAsyncContextManager) and not _borrowed_input(source):
        handle, close = await _aenter(source)
    elif isinstance(source, AbstractContextManager) and not _borrowed_input(source):
        handle, close = await asyncio.to_thread(_enter, source)
    else:
        return await _ainput(source)
    try:
        data = await _ainput(handle)
    except BaseException as exc:
        with cleanup(exc):
            await drain(invoke(close))
        raise
    snapshot.own(close)
    return data


async def _ainput(source: object) -> _native.AsyncInput:
    if isinstance(source, str):
        return source
    if hasattr(source, "read_range"):
        size, limit, read = _ranges(source)
        return size, limit, lambda offset, n: invoke(read, offset, n)
    if not hasattr(source, "read"):
        return buffer_bytes(cast(Buffer, source))
    # Standard binary streams can do the whole transaction in one worker.
    # A custom method may return an awaitable even without an async def.
    if all(map(inspect.isbuiltin, _methods(source))):
        size, read = await asyncio.to_thread(_borrowed, cast(Seekable, source))
        return size, _U64, lambda offset, n: asyncio.to_thread(read, offset, n)
    size, async_read = await _async_borrowed(cast(AsyncSeekable, source))
    return size, _U64, async_read


def check_binary(stream: object, method: str) -> None:
    if isinstance(stream, io.TextIOBase) or not callable(getattr(stream, method, None)):
        raise TypeError(f"expected a binary stream with a {method}() method")


class _Rewritable(Protocol):
    def seek(self, offset: int, whence: int = 0, /) -> int | Awaitable[int]: ...
    def truncate(self, size: int, /) -> int | Awaitable[int]: ...


def _rewritable(stream: object) -> TypeGuard[_Rewritable]:
    # Buffered writers delegate truncation. Codecs such as gzip report
    # seekable() but inherit IOBase's unsupported truncate method.
    while isinstance(stream, (io.BufferedWriter, io.BufferedRandom)):
        stream = stream.raw
    return (
        callable(getattr(stream, "seek", None))
        and callable(getattr(stream, "truncate", None))
        and getattr(type(stream), "truncate", None) is not io.IOBase.truncate
    )


class _Output:
    """Only explicit adapters delegate publication or cleanup to the SDK."""

    stage: Stage | AsyncStage | None = None
    stream: _AsyncSink
    _custom: _Destination[_WriteResult] | None = None
    _reset: _Rewritable | None = None
    _published = False

    def __init__(self, *, reset_stream: bool = True) -> None:
        self._reset_stream = reset_stream

    def _bind(self, target: _AsyncSink, *, blocking: bool) -> None:
        check_binary(target, "write")
        # StreamWriter has no public get_loop(). A synchronous fsspec facade
        # would otherwise write on its background event loop.
        if isinstance(target, asyncio.StreamWriter) and (
            blocking or getattr(target, "_loop", None) is not asyncio.get_running_loop()
        ):
            raise TypeError("use zstar.aopen on the asyncio.StreamWriter's event loop")
        if blocking:
            require_sync(target.write, getattr(target, "flush", None))
        self.stream = target
        if isinstance(target, _Destination):
            if blocking:
                require_sync(target.publish, target.abort, target.close)
            self._custom = target
        elif self._reset_stream and _rewritable(target):
            # Defer replacement until the first write so preflight and early
            # aborts leave the caller's buffer and cursor untouched.
            self._reset = target
            if blocking:
                require_sync(target.seek, target.truncate, getattr(target, "seekable", None))

    def _write_sync(self, data: bytes) -> int:
        if self._reset is not None:
            stream = self._reset
            seekable = getattr(stream, "seekable", None)
            # Seeking to the end also rewinds an empty stream positioned past
            # EOF. Some empty devices accept seeks but cannot be truncated.
            can_seek = seekable is None or immediate(seekable())
            if can_seek and immediate(stream.seek(0, os.SEEK_END)) != 0:
                immediate(stream.seek(0))
                immediate(stream.truncate(0))
            self._reset = None
        return self._count(data, immediate(self.stream.write(data)))

    def _count(self, data: bytes, count: int | None) -> int:
        if count is None:
            if self._custom is not None:
                return len(data)
            raise BlockingIOError("binary output would block")
        if not isinstance(count, int) or isinstance(count, bool):
            raise TypeError("write must return a byte count")
        if not 0 <= count <= len(data):
            raise OSError("invalid output byte count")
        return count

    def _commit(self, version: str | None) -> str | None:
        self._published = True
        if version is not None and not isinstance(version, str):
            raise TypeError("publish must return a version string or None")
        return version

    def _cleanup(self) -> Iterator[_Hook]:
        if self.stage is not None:
            yield self.stage.cleanup
        if self._custom is not None:
            if not self._published and self._custom.abort is not None:
                yield self._custom.abort
            if self._custom.close is not None:
                yield self._custom.close


class Output(_Output):
    def acquire(self, target: _Sink | Location) -> None:
        if isinstance(target, Location):
            self.stage = target.stage()
            self.stream = self.stage.acquire()
        else:
            self._bind(target, blocking=True)

    write = _Output._write_sync

    def flush(self) -> None:
        if (flush := getattr(self.stream, "flush", None)) is not None:
            immediate(flush())

    def publish(self) -> str | None:
        if self.stage is not None:
            return immediate(self.stage.publish(lambda: False))
        if self._custom is not None and self._custom.publish is not None:
            return self._commit(immediate(self._custom.publish()))
        return self._commit(None)

    def cleanup(self) -> None:
        errors: list[BaseException] = []
        for callback in self._cleanup():
            with capture(errors):
                immediate(callback())
        raise_errors(errors)


class AsyncOutput(_Output):
    async def acquire(self, target: _AsyncSink | Location) -> None:
        if isinstance(target, Location):
            self.stage = target.astage()
            acquire: Callable[[], _AsyncSink | Awaitable[_AsyncSink]] = self.stage.acquire
            self.stream = await invoke(acquire)
        else:
            self._bind(target, blocking=False)

    async def write(self, data: bytes) -> int:
        if isinstance(self.stream, asyncio.StreamWriter):
            self.stream.write(data)
            await self.stream.drain()
            return len(data)
        if self._reset is not None:
            stream = self._reset
            seekable = getattr(stream, "seekable", None)
            # Reset standard files and perform the first write in one worker call.
            methods = (stream.seek, stream.truncate, seekable, self.stream.write)
            if all(map(inspect.isbuiltin, methods)):
                return await asyncio.to_thread(self._write_sync, data)
            can_seek = seekable is None or await invoke(seekable)
            if can_seek and await invoke(stream.seek, 0, os.SEEK_END) != 0:
                await invoke(stream.seek, 0)
                await invoke(stream.truncate, 0)
            self._reset = None
        return self._count(data, await invoke(self.stream.write, data))

    async def flush(self) -> None:
        if (flush := getattr(self.stream, "flush", None)) is not None:
            await invoke(flush)

    async def publish(self, cancelled: Cancelled) -> str | None:
        if self.stage is not None:
            return await invoke(self.stage.publish, cancelled)
        if self._custom is not None and self._custom.publish is not None:
            return self._commit(await invoke(self._custom.publish))
        return self._commit(None)

    async def cleanup(self) -> None:
        errors: list[BaseException] = []
        for callback in self._cleanup():
            with capture(errors):
                await invoke(callback)
        raise_errors(errors)
