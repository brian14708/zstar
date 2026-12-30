"""Callback and task lifetime helpers shared by the SDK and fsspec."""

from __future__ import annotations

import asyncio
import inspect
import sys
from collections.abc import Awaitable, Callable, Coroutine, Generator
from contextlib import AbstractAsyncContextManager, contextmanager
from contextvars import Context, ContextVar
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, ParamSpec, Protocol, TypeVar

from . import _native

_P = ParamSpec("_P")
_T = TypeVar("_T")

if sys.version_info >= (3, 12):
    from typing import override as override
elif TYPE_CHECKING:
    from typing_extensions import override as override
else:

    def override(method: _T) -> _T:
        return method


def validate_path(path: str) -> None:
    if not _native.valid_path(path):
        raise ValueError(f"invalid archive path {path!r}")


def require_sync(*callbacks: object) -> None:
    """Reject coroutine callbacks before the blocking encoder can consume input."""
    for fn in callbacks:
        if fn is None or inspect.isbuiltin(fn):
            continue
        if inspect.iscoroutinefunction(fn) or (
            callable(fn) and inspect.iscoroutinefunction(fn.__call__)
        ):
            raise TypeError("use zstar.aopen with asynchronous callbacks")


def immediate(value: _T | Awaitable[_T]) -> _T:
    """Catch regular functions that return coroutines in the blocking API."""
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise TypeError("use zstar.aopen with asynchronous callbacks")
    return value


@contextmanager
def capture(errors: list[BaseException]) -> Generator[None, None, None]:
    """Defer an error until the remaining cleanup steps have run."""
    try:
        yield
    except BaseException as exc:  # noqa: BLE001 - raise_errors re-raises after cleanup
        errors.append(exc)


def raise_errors(errors: list[BaseException]) -> None:
    if len(errors) > 1:
        raise BaseExceptionGroup("archive operation and cleanup failed", errors)
    if errors:
        raise errors[0]


@contextmanager
def cleanup(original: BaseException | None) -> Generator[None, None, None]:
    """Keep both failures when releasing a resource after an error."""
    try:
        yield
    except BaseException as failure:
        if original is not None and original is not failure:
            raise_errors([original, failure])
        raise


async def invoke(
    fn: Callable[_P, _T | Awaitable[_T]], /, *args: _P.args, **kwargs: _P.kwargs
) -> _T:
    """Run coroutines on their loop and blocking callbacks in its bounded executor."""
    value: _T | Awaitable[_T]
    if inspect.iscoroutinefunction(fn):
        value = fn(*args, **kwargs)
    else:
        value = await asyncio.to_thread(fn, *args, **kwargs)
    if inspect.isawaitable(value):
        return await value
    return value


# The event loop holds weak references. Keep terminal operations alive even
# when a waiter is cancelled or a stream is dropped without an explicit close.
_tasks: set[asyncio.Task[object]] = set()


def start(coro: Coroutine[object, object, _T]) -> asyncio.Task[_T]:
    task = asyncio.create_task(coro)
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
    return task


async def join(task: asyncio.Future[_T], on_cancel: Callable[[], None] | None = None) -> _T:
    """Drain an operation before delivering cancellation, including repeated cancels."""
    cancelled = None
    while not task.done():
        try:
            # Cancelling wait leaves its input running. Read the result once
            # below, including an exception raised after cancellation.
            await asyncio.wait((task,))
        except asyncio.CancelledError as exc:
            if cancelled is None:
                cancelled = exc
                if on_cancel is not None:
                    on_cancel()
    if cancelled is not None:
        try:
            task.result()
        except BaseException as exc:
            raise cancelled from exc
        raise cancelled
    return task.result()


async def drain(awaitable: Awaitable[_T]) -> _T:
    return await join(asyncio.ensure_future(awaitable))


@dataclass(slots=True)
class _Call:
    owner: object | None


_calls: ContextVar[tuple[_Call, ...]] = ContextVar("zstar callbacks", default=())


def inherit_callbacks(context: Context) -> None:
    """Run finalizers in their original context with the closing call's reentry guards."""
    context.run(_calls.set, _calls.get())


def check_reentry(owner: object, kind: str = "writer") -> None:
    if any(call.owner is owner for call in _calls.get()):
        raise RuntimeError(f"reentrant {kind} operation")


@contextmanager
def callback_scope(owner: object, kind: str = "writer") -> Generator[None, None, None]:
    """Independent callers can queue. A callback waiting on itself cannot."""
    check_reentry(owner, kind)
    call = _Call(owner)
    # Both the native bridge and asyncio.to_thread propagate this context.
    token = _calls.set((*_calls.get(), call))
    try:
        yield
    finally:
        # Tasks spawned by a callback may outlive the original call.
        call.owner = None
        _calls.reset(token)


class AsyncSession:
    """A writer or filesystem runs a single terminal operation for all waiters."""

    _owner_loop: asyncio.AbstractEventLoop | None = None
    _terminal: asyncio.Task[None] | None = None
    _aborting = False

    def _check_loop(self) -> None:
        # fsspec sessions can be constructed before the first running loop.
        # Its synchronous facade acquires the archive on its own I/O loop.
        loop = asyncio.get_running_loop()
        if self._owner_loop is None:
            self._owner_loop = loop
        elif loop is not self._owner_loop:
            raise RuntimeError("async archive handles belong to their opening loop")

    @property
    def closed(self) -> bool:
        return self._terminal is not None

    async def _end(self) -> None:
        raise NotImplementedError

    async def _run_end(self) -> None:
        with callback_scope(self):
            await self._end()

    def _request_abort(self) -> None:
        self._aborting = True
        if self._terminal is None:
            self._terminal = start(self._run_end())

    async def _terminate(self, abort: bool) -> None:
        self._check_loop()
        check_reentry(self)
        if self._terminal is None:
            self._aborting = abort
            self._terminal = start(self._run_end())
        await join(self._terminal, self._request_abort)

    async def __aexit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        with cleanup(exc):
            await self._terminate(exc is not None)


class _AsyncResource(AbstractAsyncContextManager[object, None], Protocol):
    """A context manager whose exit never suppresses the caller's exception."""


_A = TypeVar("_A", bound=_AsyncResource, covariant=True)


class Acquisition(Coroutine[object, None, _A]):
    """Single-use coroutine for direct awaits, task groups and async with."""

    __slots__ = ("_driver", "_factory", "_handle")

    def __init__(self, factory: Callable[[], Coroutine[object, object, _A]]):
        self._factory: Callable[[], Coroutine[object, object, _A]] | None = factory
        self._handle: _A | None = None
        self._driver: Generator[object, None, _A] | None = None

    @override
    def __await__(self) -> Generator[object, None, _A]:
        if self._factory is None:
            raise RuntimeError("acquisition was already used")
        factory, self._factory = self._factory, None
        return factory().__await__()

    # asyncio tasks drive a coroutine through send/throw instead of __await__.
    # Defer creating the underlying coroutine until acquisition actually starts.
    def _iterator(self) -> Generator[object, None, _A]:
        if self._driver is None:
            self._driver = self.__await__()
        return self._driver

    @override
    def send(self, value: None, /) -> object:
        return self._iterator().send(value)

    @override
    def throw(
        self,
        typ: type[BaseException] | BaseException,
        val: object = None,
        tb: TracebackType | None = None,
        /,
    ) -> object:
        if isinstance(typ, BaseException) or (val is None and tb is None):
            return self._iterator().throw(typ)
        return self._iterator().throw(typ, val, tb)

    @override
    def close(self) -> None:
        self._factory = None
        if self._driver is not None:
            self._driver.close()

    async def __aenter__(self) -> _A:
        self._handle = await self
        return self._handle

    async def __aexit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        if self._handle is not None:
            handle, self._handle = self._handle, None
            await handle.__aexit__(typ, exc, tb)
