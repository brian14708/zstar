"""Keep a transaction's bodies out of the forward-only archive until commit."""

from __future__ import annotations

import asyncio
import tempfile
from types import TracebackType
from typing import TYPE_CHECKING, Self, cast

from fsspec.asyn import sync
from fsspec.transaction import Transaction

from ._util import cleanup, drain, override
from .types import Entry, Readable

if TYPE_CHECKING:
    from ._writer import AsyncWriter
    from .fsspec import ZstarFileSystem


class Pending:
    """One bounded spool for the whole batch, including stream and put inputs."""

    def __init__(self) -> None:
        self.entries: dict[str, Entry] = {}
        self._data = tempfile.SpooledTemporaryFile(  # noqa: SIM115 - owned by the transaction
            mode="w+b", max_size=8 << 20
        )
        self.failed = False

    def add(self, entry: Entry, body: Readable | bytes) -> None:
        try:
            if isinstance(body, bytes):
                self._data.write(body)
            else:
                remaining = entry.size
                while remaining:
                    data = body.read(min(1 << 20, remaining))
                    if not data or len(data) > remaining:
                        raise OSError("transaction input length changed")
                    self._data.write(data)
                    remaining -= len(data)
                if body.read(1):
                    raise OSError("transaction input length changed")
            self.entries[entry.path] = entry
        except BaseException:
            self.failed = True
            raise

    async def commit(self, writer: AsyncWriter) -> None:
        await drain(asyncio.to_thread(self._data.seek, 0))
        # File bodies are adjacent in the spool. Leave the next one untouched.
        for entry in self.entries.values():
            body = self._data if entry.kind == "file" else None
            await writer.add(entry, body, check_eof=False)

    def close(self) -> None:
        self._data.close()


class ArchiveTransaction(Transaction):
    """Commit to the open writer. Publication still belongs to the filesystem."""

    def _owner(self) -> ZstarFileSystem:
        if self.fs is None:
            raise ValueError("transaction has ended")
        return cast("ZstarFileSystem", self.fs)

    @override
    def start(self) -> None:
        fs = self._owner()
        if fs.asynchronous:
            raise RuntimeError("use async with for an asynchronous transaction")
        sync(fs.loop, fs._begin_transaction, self)

    @override
    def complete(self, commit: bool = True) -> None:
        fs = self._owner()
        if fs.asynchronous:
            raise RuntimeError("use async with for an asynchronous transaction")
        sync(fs.loop, fs._finish_transaction, self, commit)

    async def __aenter__(self) -> Self:
        await self._owner()._begin_transaction(self)
        return self

    async def __aexit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        # A cancelled write aborts the session and discards its transaction.
        if self.fs is None and isinstance(exc, asyncio.CancelledError):
            return
        with cleanup(exc):
            await self._owner()._finish_transaction(self, exc is None)
