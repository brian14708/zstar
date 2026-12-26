"""Archive acquisition and lazy URL dispatch for the public API."""

from __future__ import annotations

from typing import Literal, cast, overload

from . import _native
from ._io import aprepare, prepare
from ._reader import AsyncMemberReader, AsyncReader, MemberReader, Reader
from ._storage import Location, Snapshot, bind, external_sources
from ._util import Acquisition, cleanup, drain, immediate, invoke, require_sync
from ._writer import AsyncWriter, Writer
from .types import (
    AsyncDestination,
    AsyncInput,
    AsyncResolver,
    Destination,
    Input,
    ReaderOptions,
    Resolver,
    StorageOptions,
    WriterOptions,
    _AsyncSink,
    _Sink,
)


def _resolver_snapshot(resolver: object, source: object) -> Snapshot:
    scope = external_sources.get()
    # An archive used as a resolver opens a private member for this read.
    # A member supplied by an application callback remains borrowed.
    if isinstance(resolver, (Reader, AsyncReader)) and isinstance(
        source, (MemberReader, AsyncMemberReader)
    ):
        scope.own(source.close)
    return scope


def _open_reader(
    source: Input | Location,
    options: ReaderOptions,
    resolver: Resolver | None,
) -> Reader:
    callback = None
    if resolver is not None:
        lookup = resolver if callable(resolver) else resolver.open
        require_sync(lookup)

        def resolve(locator: str) -> _native.Input:
            handle = immediate(lookup(locator))
            return prepare(bind(handle), _resolver_snapshot(resolver, handle))

        callback = resolve

    snapshot = Snapshot(options.limits.max_read_bytes, has_resolver=resolver is not None)
    try:
        data = prepare(source, snapshot)
        native = _native.open_reader(data, options, callback)
        if isinstance(data, str):
            snapshot.validator = native.check_snapshot
        return Reader(native, snapshot)
    except BaseException as exc:
        with cleanup(exc):
            snapshot.release()
        raise


async def _open_async_reader(
    source: AsyncInput | Location,
    options: ReaderOptions,
    resolver: AsyncResolver | None,
) -> AsyncReader:
    callback = None
    if resolver is not None:
        lookup = resolver if callable(resolver) else resolver.open

        async def resolve(locator: str) -> _native.AsyncInput:
            handle = await invoke(lookup, locator)
            return await aprepare(bind(handle), _resolver_snapshot(resolver, handle))

        callback = resolve

    snapshot = Snapshot(options.limits.max_read_bytes, has_resolver=resolver is not None)
    try:
        data = await drain(aprepare(source, snapshot))
        native = await drain(_native.open_async_reader(data, options, callback))
        if isinstance(data, str):
            snapshot.validator = native.check_snapshot
        return AsyncReader(native, snapshot)
    except BaseException as exc:
        with cleanup(exc):
            await drain(snapshot.arelease())
        raise


def _options(
    mode: str, options: ReaderOptions | WriterOptions | None, resolver: object
) -> ReaderOptions | WriterOptions:
    if mode == "r":
        if options is not None and not isinstance(options, ReaderOptions):
            raise TypeError("reading requires ReaderOptions")
        if resolver is not None and not (
            callable(resolver) or callable(getattr(resolver, "open", None))
        ):
            raise TypeError("resolver must be callable or expose open(locator)")
        return options or ReaderOptions()
    if mode == "w":
        if options is not None and not isinstance(options, WriterOptions):
            raise TypeError("writing requires WriterOptions")
        if resolver is not None:
            raise ValueError("a resolver can only be used for reading")
        return options or WriterOptions()
    raise ValueError("archive mode must be 'r' or 'w'")


@overload
def open(  # noqa: A001
    source: Input,
    mode: Literal["r"] = "r",
    *,
    options: ReaderOptions | None = None,
    storage_options: StorageOptions | None = None,
    resolver: Resolver | None = None,
) -> Reader: ...


@overload
def open(  # noqa: A001
    source: Destination,
    mode: Literal["w"],
    *,
    options: WriterOptions | None = None,
    storage_options: StorageOptions | None = None,
    resolver: None = None,
) -> Writer: ...


def open(  # noqa: A001
    source: Input | Destination,
    mode: Literal["r", "w"] = "r",
    *,
    options: ReaderOptions | WriterOptions | None = None,
    storage_options: StorageOptions | None = None,
    resolver: Resolver | None = None,
) -> Reader | Writer:
    """Open an archive snapshot ('r') or build a whole replacement ('w').

    Readers and external resolvers accept the same sources. Pass a path,
    URL, buffer, seekable file or object with size and read_range(offset,
    length). Files and range sources are borrowed. Pass a context manager
    such as contextlib.closing(file) to delegate cleanup.

    For external members, pass a callable or an object with open(locator)
    that returns a decoded source on demand. Each locator must always yield
    the same length and bytes, even across archive reopens, or raise an error.
    Use a context manager to publish on success and abort on failure.
    """
    config = _options(mode, options, resolver)
    target = bind(source, storage_options)
    if isinstance(config, ReaderOptions):
        return _open_reader(cast(Input | Location, target), config, resolver)
    return Writer(cast(_Sink | Location, target), config)


async def _acquire(
    target: AsyncInput | AsyncDestination | Location,
    config: ReaderOptions | WriterOptions,
    resolver: AsyncResolver | None,
) -> AsyncReader | AsyncWriter:
    if isinstance(config, ReaderOptions):
        return await _open_async_reader(cast(AsyncInput | Location, target), config, resolver)
    return await AsyncWriter._acquire(cast(_AsyncSink | Location, target), config)


@overload
def aopen(
    source: AsyncInput,
    mode: Literal["r"] = "r",
    *,
    options: ReaderOptions | None = None,
    storage_options: StorageOptions | None = None,
    resolver: AsyncResolver | None = None,
) -> Acquisition[AsyncReader]: ...


@overload
def aopen(
    source: AsyncDestination,
    mode: Literal["w"],
    *,
    options: WriterOptions | None = None,
    storage_options: StorageOptions | None = None,
    resolver: None = None,
) -> Acquisition[AsyncWriter]: ...


def aopen(
    source: AsyncInput | AsyncDestination,
    mode: Literal["r", "w"] = "r",
    *,
    options: ReaderOptions | WriterOptions | None = None,
    storage_options: StorageOptions | None = None,
    resolver: AsyncResolver | None = None,
) -> Acquisition[AsyncReader | AsyncWriter]:
    """Open an archive with async with, or await acquisition once.

    Also accepts async streams, including asyncio.StreamWriter, and callbacks.
    The resolver callable, its open(locator) method and read_range may be
    async. Each locator must always yield the same decoded length and bytes
    or raise an error. Use contextlib.aclosing(source) to delegate async cleanup.
    Await the handle's close() if managing its lifetime manually.
    """
    config = _options(mode, options, resolver)
    return Acquisition(lambda: _acquire(bind(source, storage_options), config, resolver))
