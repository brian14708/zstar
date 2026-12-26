"""Serialized archive construction with separate finalization and publication."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Awaitable, Callable, Generator, Iterable
from contextlib import closing, contextmanager, nullcontext
from types import TracebackType
from typing import Generic, Self, TypeVar, cast, overload

from . import _native
from ._io import AsyncOutput, Output, buffer_bytes, check_binary, stream_bytes
from ._local import local_entries
from ._reader import AsyncReader, Reader
from ._storage import Location
from ._util import (
    AsyncSession,
    callback_scope,
    capture,
    check_reentry,
    cleanup,
    drain,
    immediate,
    invoke,
    join,
    override,
    raise_errors,
    require_sync,
    start,
)
from .types import (
    AsyncBody,
    AsyncLocator,
    Body,
    Buffer,
    Entry,
    Extent,
    Locator,
    MemberPath,
    Path,
    WriterOptions,
    _AsyncSink,
    _integer,
    _member_path,
    _ReadResult,
    _Sink,
    _SizedReader,
)


def _path_data(
    data: AsyncBody | None, ranges: Iterable[tuple[int, int]] | None, check_eof: bool
) -> bytes:
    if ranges is not None or not check_eof:
        raise TypeError("ranges and check_eof require an Entry")
    if isinstance(data, bytes):
        return data
    try:
        return buffer_bytes(cast(Buffer, data))
    except TypeError as exc:
        raise TypeError(
            "a path requires bytes-like data. For a stream use add(Entry(path, size), stream)"
        ) from exc


def _extents(entry: Entry, extents: Iterable[Extent]) -> tuple[Extent, ...]:
    if not isinstance(entry, Entry):
        raise TypeError("add_extents requires an Entry")
    parts = tuple(extents)
    if not all(isinstance(part, Extent) for part in parts):
        raise TypeError("extents must contain Extent values")
    return parts


def _ranges(ranges: Iterable[tuple[int, int]] | None) -> _native.Ranges:
    if ranges is None:
        return None
    result: list[tuple[int, int]] = []
    for begin, end in ranges:
        _integer("range start", begin)
        _integer("range end", end)
        result.append((begin, end))
    return result


def _body(
    entry: Entry, body: AsyncBody | None, ranges: _native.Ranges
) -> bytes | Callable[[int], _ReadResult] | None:
    if entry.kind != "file":
        if body is not None or ranges is not None:
            raise ValueError("only regular files accept a body or sparse ranges")
        return None
    if body is None:
        if entry.size or ranges is not None:
            raise ValueError("a nonempty or sparse file requires a body")
        return b""
    if hasattr(body, "read"):
        check_binary(body, "read")
        return cast(_SizedReader[_ReadResult], body).read
    buf = buffer_bytes(cast(Buffer, body))
    expected = entry.size if ranges is None else sum(end - begin for begin, end in ranges)
    if len(buf) != expected:
        raise ValueError("body length does not match declared size")
    return buf


def _locator(source: Reader, locate: Locator) -> Locator:
    if not callable(locate):
        raise TypeError("locate must be callable")
    require_sync(locate)

    def resolve(extent: Extent) -> str:
        value = immediate(locate(extent))
        # HTTP and other Python adapters own their snapshot validators.
        source._snapshot.check()
        return value

    return resolve


def _async_locator(source: AsyncReader, locate: AsyncLocator) -> Callable[[Extent], Awaitable[str]]:
    if not callable(locate):
        raise TypeError("locate must be callable")

    async def resolve(extent: Extent) -> str:
        value = await invoke(locate, extent)
        source._snapshot.check()
        return value

    return resolve


_Encoder = TypeVar("_Encoder", _native.Writer, _native.AsyncWriter)
_Output = TypeVar("_Output", Output, AsyncOutput)
_T = TypeVar("_T")


class _State(Generic[_Encoder, _Output]):
    def __init__(self, encoder: _Encoder, output: _Output):
        self._native: _Encoder = encoder
        self._output: _Output = output
        self._finished = False
        self._failure: BaseException | None = None
        self._version_id: str | None = None

    @property
    def finished(self) -> bool:
        """Whether archive finalization and the final flush succeeded."""
        return self._finished

    @property
    def poisoned(self) -> bool:
        """Whether an earlier failure prevents further writes or publication."""
        return self._failure is not None

    @property
    def version_id(self) -> str | None:
        """Version returned at publication by S3 or a custom destination."""
        return self._version_id

    @contextmanager
    def _operation(self, *, finishing: bool = False) -> Generator[None, None, None]:
        if self._failure is not None:
            raise ValueError("writer is poisoned by an earlier failure") from self._failure
        if self._finished and not finishing:
            raise ValueError("archive is already finalized")
        # The native writer reports None for interrupted I/O. A change in
        # member count also catches partial bulk copies and Python failures
        # after a successful write, such as an EOF or source cleanup error.
        before = self._native.checkpoint
        try:
            yield
        except BaseException as exc:
            if not self._finished and self._native.checkpoint != before:
                self._failure = exc
            raise

    def _release(self) -> None:
        del self._native, self._output


class Writer(_State[_native.Writer, Output]):
    """Create with zstar.open(target, "w"). Close publishes the archive."""

    def __init__(self, target: _Sink | Location, options: WriterOptions):
        self._lock = threading.RLock()
        self._closed = True
        self._terminal_error: BaseException | None = None
        output = Output()
        super().__init__(_native.Writer(output, options), output)
        try:
            self._output.acquire(target)
        except BaseException as exc:
            with cleanup(exc):
                self._output.cleanup()
            raise
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    @contextmanager
    def _mutation(self, *, finishing: bool = False) -> Generator[None, None, None]:
        with callback_scope(self), self._lock:
            if self._closed:
                raise ValueError("writer is closed")
            with self._operation(finishing=finishing):
                yield

    @overload
    def add(self, path: MemberPath, data: Buffer) -> None: ...

    @overload
    def add(
        self,
        path: Entry,
        data: Body | None = None,
        *,
        ranges: Iterable[tuple[int, int]] | None = None,
        check_eof: bool = True,
    ) -> None: ...

    def add(
        self,
        path: MemberPath | Entry,
        data: Body | None = None,
        *,
        ranges: Iterable[tuple[int, int]] | None = None,
        check_eof: bool = True,
    ) -> None:
        """Add a member by archive path or explicit entry.

        A path takes bytes-like data and creates missing parents. An Entry
        takes a buffer or binary stream. Omit data for directories, symlinks
        and empty files. Use add_extents for an explicit list of extents.

        For sparse files, supply the concatenated bytes of the ordered, disjoint
        half-open ranges. After merging adjacent ranges, each run except the
        last must have a length divisible by 512. Set check_eof=False to leave
        a stream suffix unread.
        """
        with self._mutation():
            if not isinstance(path, Entry):
                self._native.add(_member_path(path), _path_data(data, ranges, check_eof))
                return
            self._add_entry(path, data, _ranges(ranges), check_eof)

    def _add_entry(
        self,
        entry: Entry,
        data: Body | None,
        ranges: _native.Ranges = None,
        check_eof: bool = True,
        *,
        parents: bool = False,
    ) -> None:
        source = _body(entry, data, ranges)
        if source is None or isinstance(source, bytes):
            self._native.add_entry(entry, source, ranges, parents)
            return
        require_sync(source)

        def read(n: int) -> bytes:
            return stream_bytes(immediate(source(n)))

        self._native.add_entry(entry, read, ranges, parents)
        if check_eof and read(1) != b"":
            raise ValueError("body exceeds declared size")

    def add_path(self, path: Path, arcname: MemberPath | None = None) -> None:
        """Import a local file or tree under its basename or arcname, preserving symlinks."""
        with self._mutation(), closing(local_entries(path, arcname, self._output)) as entries:
            for i, (entry, body) in enumerate(entries):
                self._add_entry(entry, body, parents=i == 0 and "/" in entry.path)

    def add_extents(self, entry: Entry, extents: Iterable[Extent]) -> None:
        """Join extents into a file. At least one must be external. Size is inferred or checked."""
        with self._mutation():
            self._native.add_extents(entry, _extents(entry, extents))

    def flush_entry(self, path: MemberPath) -> tuple[Extent, ...]:
        """Emit any pending frame for path and return its final extent coordinates."""
        with self._mutation():
            return tuple(self._native.flush_entry(_member_path(path)))

    def materialize_entry(self, source_archive: Reader, path: MemberPath) -> None:
        """Copy a member and its extension fields, materializing external data."""
        self._copy(source_archive, path, None)

    def reference_entry(self, source_archive: Reader, path: MemberPath, locate: Locator) -> None:
        """Copy metadata. locate(extent) supplies an immutable ID for each decoded frame."""
        self._copy(source_archive, path, _locator(source_archive, locate))

    def _copy(self, source: Reader, path: MemberPath, locate: Locator | None) -> None:
        sources = source._snapshot.positional() if locate is None else nullcontext()
        with self._mutation(), source._borrow() as archive, sources:
            self._native.copy(archive, _member_path(path), locate)

    def materialize_archive(self, source_archive: Reader) -> None:
        """Copy all entries with one metadata scan, preserving archive extensions."""
        self._copy_archive(source_archive, None)

    def reference_archive(self, source_archive: Reader, locate: Locator) -> None:
        """Copy all entries by reference with one metadata scan."""
        self._copy_archive(source_archive, _locator(source_archive, locate))

    def _copy_archive(self, source: Reader, locate: Locator | None) -> None:
        sources = source._snapshot.positional() if locate is None else nullcontext()
        with self._mutation(), source._borrow() as archive, sources as release:
            self._native.copy_archive(archive, locate, release)

    def copy_archive_extensions(self, source_archive: Reader) -> None:
        """Copy archive-level extension fields without copying any members."""
        with self._mutation(), source_archive._borrow() as archive:
            self._native.copy_archive_extensions(archive)

    def _finish(self) -> None:
        if not self._finished:
            self._native.finish()
            self._finished = True

    def finish(self) -> None:
        """Finalize and flush while leaving the destination unpublished."""
        with self._mutation(finishing=True):
            self._finish()

    def _end(self, publish: bool) -> None:
        with callback_scope(self), self._lock:
            if self._closed:
                if self._terminal_error is not None:
                    raise self._terminal_error
                return
            errors: list[BaseException] = []
            if publish:
                with capture(errors), self._operation(finishing=True):
                    self._finish()
                    self._version_id = self._output.publish()
            with capture(errors):
                self._output.cleanup()
            self._closed = True
            self._release()
            try:
                raise_errors(errors)
            except BaseException as exc:
                self._terminal_error = exc
                raise

    def close(self) -> None:
        """Finalize and publish once, then release owned resources."""
        self._end(True)

    def abort(self) -> None:
        """Discard unpublished output. Bytes sent to borrowed streams remain."""
        self._end(False)

    def __enter__(self) -> Self:
        if self.closed:
            raise ValueError("writer is closed")
        return self

    def __exit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        with cleanup(exc):
            self._end(exc is None)

    def __del__(self) -> None:
        if not getattr(self, "_closed", True):
            self.abort()


class AsyncWriter(_State[_native.AsyncWriter, AsyncOutput], AsyncSession):
    """Create with zstar.aopen(target, "w"). Writes run one at a time and drain on cancellation."""

    def __init__(self, output: AsyncOutput, options: WriterOptions):
        if not isinstance(output, AsyncOutput):
            raise TypeError('use zstar.aopen(target, "w") to create an AsyncWriter')
        self._owner_loop = asyncio.get_running_loop()
        self._lock = asyncio.Lock()
        super().__init__(_native.AsyncWriter(output, options), output)

    @classmethod
    async def _acquire(cls, target: _AsyncSink | Location, options: WriterOptions) -> Self:
        writer = cls(AsyncOutput(), options)
        try:
            await drain(writer._output.acquire(target))
        except BaseException as exc:
            with cleanup(exc):
                await writer.abort()
            raise
        return writer

    async def _mutate(
        self,
        action: Callable[[], Awaitable[_T]],
        *,
        finishing: bool = False,
    ) -> _T:
        self._check_loop()
        check_reentry(self)
        if self.closed:
            raise ValueError("writer is closed")

        async def run() -> _T:
            async with self._lock:
                if self._aborting:
                    raise ValueError("writer is aborting")
                with callback_scope(self), self._operation(finishing=finishing):
                    return await action()

        try:
            return await join(start(run()), self._request_abort)
        except asyncio.CancelledError as cancelled:
            self._request_abort()
            try:
                await self.abort()
            except BaseException as cleanup:
                raise cancelled from cleanup
            raise

    @overload
    async def add(self, path: MemberPath, data: Buffer) -> None: ...

    @overload
    async def add(
        self,
        path: Entry,
        data: AsyncBody | None = None,
        *,
        ranges: Iterable[tuple[int, int]] | None = None,
        check_eof: bool = True,
    ) -> None: ...

    async def add(
        self,
        path: MemberPath | Entry,
        data: AsyncBody | None = None,
        *,
        ranges: Iterable[tuple[int, int]] | None = None,
        check_eof: bool = True,
    ) -> None:
        """Add a member by archive path or explicit entry.

        A path takes bytes-like data and creates missing parents. An Entry
        takes a buffer or binary stream. Omit data for directories, symlinks
        and empty files. Use add_extents for an explicit list of extents.

        For sparse files, supply the concatenated bytes of the ordered, disjoint
        half-open ranges. After merging adjacent ranges, each run except the
        last must have a length divisible by 512. Set check_eof=False to leave
        a stream suffix unread.
        """
        if isinstance(path, Entry):
            await self._mutate(lambda: self._add_entry(path, data, _ranges(ranges), check_eof))
        else:
            await self._mutate(
                lambda: self._native.add(_member_path(path), _path_data(data, ranges, check_eof))
            )

    async def _add_entry(
        self,
        entry: Entry,
        data: AsyncBody | None,
        ranges: _native.Ranges = None,
        check_eof: bool = True,
        *,
        parents: bool = False,
    ) -> None:
        source = _body(entry, data, ranges)
        if source is None or isinstance(source, bytes):
            await self._native.add_entry(entry, source, ranges, parents)
            return

        async def read(n: int) -> bytes:
            return stream_bytes(await invoke(source, n))

        await self._native.add_entry(entry, read, ranges, parents)
        if check_eof and await read(1) != b"":
            raise ValueError("body exceeds declared size")

    async def _add_with_parents(self, entry: Entry, data: Body | None) -> None:
        await self._mutate(lambda: self._add_entry(entry, data, parents=True))

    async def add_path(self, path: Path, arcname: MemberPath | None = None) -> None:
        """Import a local file or tree under its basename or arcname, preserving symlinks."""
        await self._mutate(lambda: self._add_path(path, arcname))

    async def _add_path(self, path: Path, arcname: MemberPath | None) -> None:
        entries = local_entries(path, arcname, self._output)
        try:
            first = True
            while not self._aborting:
                item = await asyncio.to_thread(next, entries, None)
                if item is None or self._aborting:
                    break
                entry, body = item
                await self._add_entry(entry, body, parents=first and "/" in entry.path)
                first = False
        finally:
            await asyncio.to_thread(entries.close)

    async def add_extents(self, entry: Entry, extents: Iterable[Extent]) -> None:
        """Join extents into a file. At least one must be external. Size is inferred or checked."""
        await self._mutate(lambda: self._native.add_extents(entry, _extents(entry, extents)))

    async def flush_entry(self, path: MemberPath) -> tuple[Extent, ...]:
        """Emit any pending frame for path and return its final extent coordinates."""
        return tuple(await self._mutate(lambda: self._native.flush_entry(_member_path(path))))

    async def materialize_entry(self, source_archive: AsyncReader, path: MemberPath) -> None:
        """Copy a member and its extension fields, materializing external data."""
        await self._mutate(lambda: self._copy(source_archive, path, None))

    async def reference_entry(
        self, source_archive: AsyncReader, path: MemberPath, locate: AsyncLocator
    ) -> None:
        """Copy metadata. Supply an immutable ID for each decoded frame, optionally async."""
        resolve = _async_locator(source_archive, locate)
        await self._mutate(lambda: self._copy(source_archive, path, resolve))

    async def _copy(
        self,
        source: AsyncReader,
        path: MemberPath,
        locate: Callable[[Extent], Awaitable[str]] | None,
    ) -> None:
        sources = source._snapshot.apositional() if locate is None else nullcontext()
        async with source._borrow() as archive, sources:
            await self._native.copy(archive, _member_path(path), locate)

    async def materialize_archive(self, source_archive: AsyncReader) -> None:
        """Copy all entries with one metadata scan, preserving archive extensions."""
        await self._mutate(lambda: self._copy_archive(source_archive, None))

    async def reference_archive(self, source_archive: AsyncReader, locate: AsyncLocator) -> None:
        """Copy all entries by reference with one metadata scan."""
        resolve = _async_locator(source_archive, locate)
        await self._mutate(lambda: self._copy_archive(source_archive, resolve))

    async def _copy_archive(
        self, source: AsyncReader, locate: Callable[[Extent], Awaitable[str]] | None
    ) -> None:
        sources = source._snapshot.apositional() if locate is None else nullcontext()
        async with source._borrow() as archive, sources as release:
            await self._native.copy_archive(archive, locate, release)

    async def copy_archive_extensions(self, source_archive: AsyncReader) -> None:
        """Copy archive-level extension fields without copying any members."""

        async def copy() -> None:
            async with source_archive._borrow() as archive:
                await self._native.copy_archive_extensions(archive)

        await self._mutate(copy)

    async def _finish(self) -> None:
        if not self._finished:
            await self._native.finish()
            self._finished = True

    async def finish(self) -> None:
        """Finalize and flush while leaving the destination unpublished."""
        await self._mutate(self._finish, finishing=True)

    @override
    async def _end(self) -> None:
        async with self._lock:
            errors: list[BaseException] = []
            if not self._aborting:
                with capture(errors), self._operation(finishing=True):
                    await self._finish()
                    # Cancellation can arrive during the final flush.
                    if not self._aborting:
                        self._version_id = await self._output.publish(lambda: self._aborting)
            with capture(errors):
                await self._output.cleanup()
            self._release()
            raise_errors(errors)

    async def close(self) -> None:
        """Finalize and publish once, joining any terminal operation already running."""
        await self._terminate(False)

    async def abort(self) -> None:
        """Discard unpublished output or join the existing terminal operation."""
        await self._terminate(True)

    async def __aenter__(self) -> Self:
        self._check_loop()
        if self.closed:
            raise ValueError("writer is closed")
        return self

    def __del__(self) -> None:
        if getattr(self, "_native", None) is not None and not self.closed:
            loop = self._owner_loop
            if loop is not None and not loop.is_closed():
                loop.call_soon_threadsafe(self._request_abort)
