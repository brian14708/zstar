"""Installed-wheel tests."""

import asyncio
import threading
from collections.abc import Callable, Coroutine, Iterator
from contextlib import contextmanager
from functools import wraps
from http.server import HTTPServer
from typing import ParamSpec

import pytest

_P = ParamSpec("_P")


def async_test(test: Callable[_P, Coroutine[object, object, None]]) -> Callable[_P, None]:
    @wraps(test)
    def run(*args: _P.args, **fixtures: _P.kwargs) -> None:
        asyncio.run(test(*args, **fixtures))

    return run


class BlockedIO:
    """Pause a callback and check that cancellation waits for it to finish."""

    def __init__(self) -> None:
        self._entered = asyncio.Event()
        self._resume = asyncio.Event()

    async def wait(self) -> None:
        self._entered.set()
        await self._resume.wait()

    async def cancel_during(self, operation: Coroutine[object, object, object]) -> None:
        async with asyncio.timeout(15):
            task = asyncio.create_task(operation)
            try:
                await self._entered.wait()
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
            finally:
                self._resume.set()
            with pytest.raises(asyncio.CancelledError):
                await task


@contextmanager
def serve(server: HTTPServer) -> Iterator[str]:
    with server:
        host, port = server.server_address[:2]
        assert isinstance(host, str)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://{host}:{port}"
        finally:
            server.shutdown()
            thread.join()
