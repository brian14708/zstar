"""Member file facades. Only unknown-length writes are buffered by Python."""

from __future__ import annotations

import asyncio
import io
import os
import tempfile
from collections.abc import Callable, Coroutine, Generator
from contextlib import contextmanager, suppress
from types import TracebackType
from typing import TYPE_CHECKING, ParamSpec, Self, SupportsIndex, TypeVar, cast

from fsspec.asyn import sync

from ._reader import AsyncMemberReader
from ._util import check_reentry, cleanup, drain, join, override, start
from .types import Buffer

if TYPE_CHECKING:
    from .fsspec import ZstarFileSystem


_P = ParamSpec("_P")
_T = TypeVar("_T")


class AsyncWritableFile:
    """A seekable staged member, submitted to the archive on successful close."""

    mode = "wb"

    def __init__(self, fs: ZstarFileSystem, path: str):
        self.name = path
        self._fs = fs
        self._file = tempfile.SpooledTemporaryFile(  # noqa: SIM115 - closes on submit or discard
            max_size=8 << 20, mode="w+b"
        )
        self._lock = asyncio.Lock()
        self._closing: asyncio.Task[None] | None = None

    @property
    def closed(self) -> bool:
        return self._file.closed

    def _check(self) -> None:
        self._fs._check_loop()
        if self.closed or self._closing is not None:
            raise ValueError("I/O operation on a closed member")

    def tell(self) -> int:
        self._check()
        return self._file.tell()

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        self._check()
        if self._lock.locked():
            raise RuntimeError("cannot seek during an active write")
        return self._file.seek(offset, whence)

    async def _mutate(self, fn: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> _T:
        try:
            async with self._lock:
                self._check()
                return await drain(asyncio.to_thread(fn, *args, **kwargs))
        except (OSError, asyncio.CancelledError):
            self._fs._request_abort()
            await self._fs._abort()
            raise

    async def write(self, data: Buffer) -> int:
        return await self._mutate(self._file.write, data)

    async def flush(self) -> None:
        await self._mutate(self._file.flush)

    async def _submit(self) -> None:
        def rewind() -> int:
            size = self._file.seek(0, os.SEEK_END)
            self._file.seek(0)
            return size

        try:
            async with self._lock:
                size = await asyncio.to_thread(rewind)
            # _closing prevents further writes. Never wait for the archive
            # lock while holding the member lock needed by a rollback.
            await self._fs._submit_member(self, self._file, size)
        finally:
            async with self._lock:
                await asyncio.to_thread(self._file.close)

    async def close(self) -> None:
        self._fs._check_loop()
        check_reentry(self._fs)
        if self._closing is None:
            if self.closed:
                return
            self._closing = start(self._submit())
        try:
            await join(self._closing, self._fs._request_abort)
        except asyncio.CancelledError:
            await self._fs._abort()
            raise

    async def _discard(self) -> None:
        async with self._lock:
            await asyncio.to_thread(self._file.close)

    async def discard(self) -> None:
        if not self.closed:
            await self._fs._discard_member(self)

    async def __aenter__(self) -> Self:
        self._check()
        return self

    async def __aexit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        if exc is None:
            await self.close()
        else:
            with cleanup(exc):
                await self.discard()


class SyncFile(io.RawIOBase):
    """Blocking facade over a member on the filesystem loop, without readahead."""

    def __init__(
        self, loop: asyncio.AbstractEventLoop, stream: AsyncMemberReader | AsyncWritableFile
    ):
        self._loop = loop
        self._stream = stream
        self.name: str = stream.name
        self.mode: str = stream.mode
        self.size: int | None = stream.size if isinstance(stream, AsyncMemberReader) else None
        self._closing = False
        self._wrapped = False
        self._discard = False

    def _call(self, fn: Callable[..., Coroutine[object, object, _T]], *args: object) -> _T:
        return cast(_T, sync(self._loop, fn, *args))

    @override
    def readable(self) -> bool:
        return isinstance(self._stream, AsyncMemberReader)

    @override
    def writable(self) -> bool:
        return isinstance(self._stream, AsyncWritableFile)

    @override
    def seekable(self) -> bool:
        return True

    @override
    def tell(self) -> int:
        return self._call(self._position)

    @override
    def seek(self, offset: SupportsIndex, whence: SupportsIndex = os.SEEK_SET) -> int:
        return self._call(self._position, offset, whence)

    async def _position(self, *args: int) -> int:
        return self._stream.seek(*args) if args else self._stream.tell()

    def _reader(self) -> AsyncMemberReader:
        if not isinstance(self._stream, AsyncMemberReader):
            raise io.UnsupportedOperation("member is not readable")
        return self._stream

    @override
    def read(self, size: SupportsIndex | None = -1) -> bytes:
        return self._call(self._reader().read, size)

    @override
    def readline(self, size: SupportsIndex | None = -1, /) -> bytes:
        return self._call(self._reader().readline, size)

    @override
    def readinto(self, buffer: Buffer, /) -> int:
        return self._call(self._reader().readinto, buffer)

    @override
    def write(self, b: Buffer, /) -> int:
        if not isinstance(self._stream, AsyncWritableFile):
            raise io.UnsupportedOperation("member is not writable")
        return self._call(self._stream.write, b)

    @override
    def flush(self) -> None:
        if self.closed:
            raise ValueError("I/O operation on a closed member")
        if not self._closing and isinstance(self._stream, AsyncWritableFile):
            self._call(self._stream.flush)

    @override
    def close(self) -> None:
        if not self.closed and not self._wrapped:
            self._closing = True
            try:
                if self._discard and isinstance(self._stream, AsyncWritableFile):
                    self._call(self._stream.discard)
                else:
                    self._call(self._stream.close)
            finally:
                super().close()

    @override
    def __del__(self) -> None:
        # IOBase calls close() on collection. Only an explicit close may
        # submit a write. The filesystem owns and discards any pending spool.
        if isinstance(getattr(self, "_stream", None), AsyncMemberReader):
            self.close()

    @override
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._discard |= exc_val is not None
        with cleanup(exc_val):
            self.close()

    @contextmanager
    def complete_wrapper(self) -> Generator[None, None, None]:
        # Some codecs close the supplied file and some leave it open. Only
        # submit after all text and compression buffers flushed successfully.
        try:
            yield
        except BaseException as exc:
            self._wrapped = False
            self._discard = True
            with cleanup(exc):
                self.close()
            raise
        self._wrapped = False
        self.close()


class _WriterGuard(io.IOBase):
    """Keep wrapper failures and implicit IOBase closes from committing a member."""

    member: SyncFile

    @override
    def __del__(self) -> None:
        # Close only the codec layer. Keep the raw member active so the
        # filesystem reports an unclosed writer and discards its spool.
        with suppress(OSError, ValueError, RuntimeError):
            super().close()

    @override
    def close(self) -> None:
        with self.member.complete_wrapper():
            super().close()

    @override
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.member._discard |= exc_val is not None
        with cleanup(exc_val):
            self.close()


class TextWriter(_WriterGuard, io.TextIOWrapper):
    """Preserve the context outcome through the text and optional codec layers."""


class CompressedWriter(_WriterGuard, io.BufferedWriter):
    """Own the codec and its underlying archive member."""
