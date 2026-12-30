"""fsspec access to members of a single Zstar archive."""

from __future__ import annotations

import asyncio
import inspect
import io
import os
import threading
from collections import defaultdict
from collections.abc import AsyncGenerator, Coroutine, Mapping, Sequence
from contextlib import ExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from glob import has_magic
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Literal, Self, TypedDict, TypeVar, cast, overload
from uuid import uuid4

from fsspec import AbstractFileSystem, asyn
from fsspec.asyn import AsyncFileSystem, sync
from fsspec.callbacks import DEFAULT_CALLBACK, Callback
from fsspec.compression import compr
from fsspec.config import apply_config
from fsspec.core import get_compression
from fsspec.implementations.local import trailing_sep
from fsspec.spec import _Cached
from fsspec.utils import tokenize

from ._api import _acquire, _options
from ._fsspec_file import AsyncWritableFile, CompressedWriter, SyncFile, TextWriter
from ._fsspec_paths import LocalPaths, download_paths, local_tree
from ._fsspec_transaction import ArchiveTransaction, Pending
from ._io import AsyncOutput, buffer_bytes
from ._local import OutputFiles
from ._reader import AsyncMemberReader, AsyncReader
from ._storage import Location, bind
from ._util import (
    Acquisition,
    AsyncSession,
    callback_scope,
    capture,
    cleanup,
    drain,
    join,
    override,
    raise_errors,
    start,
    validate_path,
)
from ._writer import AsyncWriter
from .types import (
    AsyncDestination,
    AsyncInput,
    AsyncResolver,
    Buffer,
    Entry,
    MemberPath,
    Readable,
    ReaderOptions,
    StorageOptions,
    Writable,
    WriterOptions,
    _member_path,
)

__all__ = ["ZstarFileSystem"]


class _LinkFields(TypedDict, total=False):
    islink: bool
    target: str
    destination: str
    external: bool


class _Info(_LinkFields):
    name: str
    type: Literal["file", "directory", "link"]
    size: int
    mode: int
    uid: int
    gid: int
    mtime_ns: int
    mtime: float


_Matches = dict[str, _Info] | list[str]
_MemberPaths = MemberPath | Sequence[MemberPath]
_FS = TypeVar("_FS")


def _member_paths(paths: _MemberPaths) -> str | list[str]:
    if isinstance(paths, (str, os.PathLike)):
        return _member_path(paths)
    return [_member_path(path) for path in paths]


def _metadata(entry: Entry) -> _Info:
    info: _Info = {
        "name": entry.path,
        "type": "link" if entry.kind == "symlink" else entry.kind,
        "size": entry.size,
        "mode": entry.mode,
        "uid": entry.uid,
        "gid": entry.gid,
        "mtime_ns": entry.mtime_ns,
        "mtime": entry.mtime_ns / 1_000_000_000,
    }
    if entry.kind == "symlink":
        assert entry.target is not None
        info["islink"] = True
        info["target"] = info["destination"] = entry.target
    if any(x.source == "external" for x in entry.extents):
        info["external"] = True
    return info


class _Index:
    def __init__(self) -> None:
        self.info: dict[str, _Info] = {"": _metadata(Entry.directory(""))}
        self.children: defaultdict[str, list[str]] = defaultdict(list)

    def add(self, entry: Entry) -> None:
        self.info[entry.path] = _metadata(entry)
        self.children[entry.path.rpartition("/")[0]].append(entry.path)

    def lookup(self, path: str) -> _Info:
        if path not in self.info:
            raise FileNotFoundError(path)
        return self.info[path].copy()


class _SessionMeta(_Cached):
    """An archive session has its own identity, even for the same path."""

    @property
    def __signature__(cls: type[_FS]) -> inspect.Signature:
        # Show the filesystem options in help() instead of the metaclass call.
        signature = inspect.signature(cls.__init__)
        return signature.replace(parameters=list(signature.parameters.values())[1:])

    @override
    def __call__(cls: type[_FS], *args: object, **kwargs: object) -> _FS:
        # fsspec computes a token from repr(args) even with cachable=False.
        # That can copy entire buffers and invoke arbitrary stream reprs.
        # Keep fsspec configuration and reconstruction without inspecting I/O.
        options = apply_config(cls, kwargs)
        options.pop("skip_instance_cache", None)
        fs = type.__call__(cls, *args, **options)
        fs._fs_token_ = uuid4().hex
        fs.storage_args = args
        fs.storage_options = options
        return cast(_FS, fs)


class ZstarFileSystem(AsyncSession, AsyncFileSystem, metaclass=_SessionMeta):
    """One archive snapshot or one replacement session."""

    protocol = "zstar"
    root_marker = ""
    cachable = False
    mirror_sync_methods = False
    transaction_type = ArchiveTransaction

    @staticmethod
    @override
    def _get_kwargs_from_urls(path: str) -> dict[str, bool]:
        # fsspec.open closes only the member, even on an exceptional exit.
        # URL writers need an explicit archive context for safe publication.
        return {"_from_url": True}

    def __init__(
        self,
        fo: AsyncInput | AsyncDestination,
        mode: Literal["r", "w"] = "r",
        *,
        options: ReaderOptions | WriterOptions | None = None,
        storage_options: StorageOptions | None = None,
        fs: AbstractFileSystem | None = None,
        resolver: AsyncResolver | None = None,
        target_protocol: str | None = None,
        target_options: StorageOptions | None = None,
        asynchronous: bool = False,
        loop: asyncio.AbstractEventLoop | None = None,
        **kwargs: object,
    ):
        self._needs_context = bool(kwargs.pop("_from_url", False)) and mode == "w"
        super().__init__(asynchronous=asynchronous, loop=loop, **kwargs)
        self.fo = fo
        self.mode = mode
        config = _options(mode, options, resolver)
        storage = {**(target_options or {}), **(storage_options or {})}
        self._acquire = partial(_acquire, bind(fo, storage, fs, target_protocol), config, resolver)
        self._archive: AsyncReader | AsyncWriter | None = None
        self._index = _Index() if mode == "w" else None
        self._acquiring = asyncio.Lock()
        self._scanning = asyncio.Lock()
        self._writes = asyncio.Lock()
        self._active: AsyncWritableFile | None = None
        self._pending: Pending | None = None
        if not asynchronous and not self._needs_context:
            sync(self.loop, self._ensure)

    @classmethod
    @override
    def _strip_protocol(cls, path: MemberPath) -> str:
        return _member_path(path).removeprefix("zstar://").strip("/")

    @classmethod
    def _path(cls, path: MemberPath) -> str:
        name = cls._strip_protocol(path)
        if name:
            validate_path(name)
        return name

    @property
    def version_id(self) -> str | None:
        return self._archive.version_id if self._archive is not None else None

    async def _load(self) -> AsyncReader | AsyncWriter:
        async with self._acquiring:
            if self._archive is None:
                self._archive = await self._acquire()
            return self._archive

    async def _ensure(self) -> AsyncReader | AsyncWriter:
        self._check_loop()
        if self.closed:
            raise ValueError("filesystem is closed")
        if self._needs_context:
            raise io.UnsupportedOperation(
                "archive writes require a filesystem context: use "
                "fs, path = fsspec.core.url_to_fs(url, zstar={'mode': 'w'}) "
                "and 'with fs, fs.open(path, \"wb\") as member:'"
            )
        archive = await self._load()
        if isinstance(archive, AsyncReader):
            archive._check()
        return archive

    async def _writer(self, member: AsyncWritableFile | None = None) -> AsyncWriter:
        archive = await self._ensure()
        if not isinstance(archive, AsyncWriter):
            raise io.UnsupportedOperation("filesystem is read-only")
        if self._active is not None and member is not self._active:
            raise RuntimeError("another writable archive member is open")
        return archive

    @asynccontextmanager
    async def _writing(self) -> AsyncGenerator[AsyncWriter, None]:
        self._check_loop()
        try:
            with callback_scope(self):
                async with self._writes:
                    yield await self._writer()
        except asyncio.CancelledError:
            # Also abort when cancelled while waiting for the session lock.
            self._request_abort()
            await self._abort()
            raise

    @override
    def start_transaction(self) -> ArchiveTransaction:
        transaction = cast(ArchiveTransaction, self.transaction)
        transaction.start()
        return transaction

    async def _begin_transaction(self, transaction: ArchiveTransaction) -> None:
        async with self._writing():
            if self._pending is not None:
                raise RuntimeError("an archive transaction is already active")
            self._pending = Pending()
            self._transaction = transaction
            self._intrans = True

    def _detach_transaction(self) -> Pending:
        assert self._pending is not None
        pending, self._pending = self._pending, None
        transaction = cast(ArchiveTransaction, self._transaction)
        transaction.files.clear()
        transaction.fs = None
        self._transaction = None
        self._intrans = False
        return pending

    async def _finish_transaction(self, transaction: ArchiveTransaction, commit: bool) -> None:
        self._check_loop()
        pending = None
        committing = False
        try:
            with callback_scope(self):
                async with self._writes:
                    if transaction is not self._transaction or self._pending is None:
                        raise RuntimeError("no active transaction")
                    pending = self._detach_transaction()
                    if self._active is not None:
                        member, self._active = self._active, None
                        await drain(member._discard())
                        if commit:
                            raise RuntimeError("cannot commit with an open writable member")
                    if commit:
                        if pending.failed:
                            raise ValueError("a transaction write failed")
                        writer = await self._writer()
                        committing = True
                        await pending.commit(writer)
                        assert self._index is not None
                        for entry in pending.entries.values():
                            self._index.add(entry)
        except BaseException as exc:
            if committing or isinstance(exc, asyncio.CancelledError):
                # The encoder cannot undo earlier members of a partial commit.
                self._request_abort()
                with cleanup(exc):
                    await self._abort()
            raise
        finally:
            if pending is not None:
                await drain(asyncio.to_thread(pending.close))

    async def _listing(self, path: str, maxdepth: int | None) -> _Index:
        archive = await self._ensure()
        if self._index is None and (path or maxdepth is not None):
            assert isinstance(archive, AsyncReader)
            # Only an unbounded scan from the root can populate the shared index.
            index = _Index()
            if path:
                root = await archive.get(path)
                if root is None:
                    return index
                index.add(root)
                if root.kind != "directory":
                    return index
            async with archive.entries(path, max_depth=maxdepth) as entries:
                async for entry in entries:
                    index.add(entry)
            return index
        async with self._scanning:
            if self._index is None:
                assert isinstance(archive, AsyncReader)
                index = _Index()
                async with archive.entries() as entries:
                    async for entry in entries:
                        index.add(entry)
                # No partial index is visible on corruption or cancellation.
                self._index = index
            return self._index

    @override
    async def _info(self, path: MemberPath, **kwargs: object) -> _Info:
        path = self._path(path)
        archive = await self._ensure()
        if self._index is not None:
            return self._index.lookup(path)
        if not path:
            return _metadata(Entry.directory(""))
        assert isinstance(archive, AsyncReader)
        item = await archive.get(path)
        if item is None:
            raise FileNotFoundError(path)
        return _metadata(item)

    @override
    def ukey(self, path: MemberPath) -> str:
        """External locators and local frames both have stable content within a session."""
        return tokenize(self._fs_token, self.info(path)["name"])

    @override
    def checksum(self, path: MemberPath) -> int:
        return int(self.ukey(path), 16)

    @override
    def modified(self, path: MemberPath) -> datetime:
        """Return the UTC modification time, truncated to microseconds."""
        ns = self.info(path)["mtime_ns"]
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=ns // 1000)

    def readlink(self, path: MemberPath) -> str:
        """Return a stored target without resolving it."""
        info = self.info(path)
        if info["type"] != "link" or "target" not in info:
            raise ValueError(f"{path!r} is not a symlink")
        return info["target"]

    # fsspec's _exists delegates to _info. Its type predicates also catch
    # validation or I/O failures, so only treat missing entries as absent.
    async def _kind(self, path: MemberPath) -> str | None:
        try:
            return (await self._info(path))["type"]
        except FileNotFoundError:
            return None

    # fsspec has no type stubs. Pyrefly infers Literal[False] or Never from
    # its abstract fallbacks and infers AbstractBufferedFile for all opens.
    @override
    async def _isfile(self, path: MemberPath) -> bool:  # pyrefly: ignore [bad-override]
        return await self._kind(path) == "file"

    @override
    async def _isdir(self, path: MemberPath) -> bool:  # pyrefly: ignore [bad-override]
        return await self._kind(path) == "directory"

    @override
    async def _ls(
        self, path: MemberPath, detail: bool = True, **kwargs: object
    ) -> list[_Info] | list[str]:
        path = self._path(path)
        index = await self._listing(path, 1)
        item = index.lookup(path)
        if item["type"] != "directory":
            return [item] if detail else [path]
        names = sorted(index.children.get(path, ()))
        return [index.lookup(name) for name in names] if detail else names

    async def _walk_index(
        self, path: MemberPath, maxdepth: int | None, withdirs: bool
    ) -> tuple[_Index, list[str]]:
        path = self._path(path)
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        index = await self._listing(path, maxdepth)
        found: list[str] = []
        if path in index.info:
            pending = [(path, 0)]
            while pending:
                name, depth = pending.pop()
                directory = index.info[name]["type"] == "directory"
                if withdirs or not directory:
                    found.append(name)
                if directory and (maxdepth is None or depth < maxdepth):
                    pending.extend((item, depth + 1) for item in index.children.get(name, ()))
        found.sort()
        return index, found

    @override
    async def _find(  # pyrefly: ignore [bad-override]
        self,
        path: MemberPath,
        maxdepth: int | None = None,
        withdirs: bool = False,
        detail: bool = False,
        **kwargs: object,
    ) -> _Matches:
        index, found = await self._walk_index(path, maxdepth, withdirs)
        if found and not found[0]:
            found.pop(0)  # find excludes the implicit root.
        return {name: index.lookup(name) for name in found} if detail else found

    async def _tree(self, path: str | list[str], maxdepth: int | None = None) -> dict[str, str]:
        # A scoped scan already knows every type. Keep its root for relative
        # naming even if a depth limit leaves only one file.
        if isinstance(path, str) and not has_magic(path):
            index, names = await self._walk_index(path, maxdepth, withdirs=True)
            if not names:
                raise FileNotFoundError(path)
            return {name: index.info[name]["type"] for name in names}
        names = await self._expand_path(path, recursive=True, maxdepth=maxdepth)
        return {name: (await self._info(name))["type"] for name in names}

    @override
    async def _glob(
        self, path: MemberPath, maxdepth: int | None = None, **kwargs: object
    ) -> _Matches:
        # fsspec's glob handles ** and directory suffixes and uses our indexed find.
        path = _member_path(path)
        self._path(path)
        return cast(_Matches, await super()._glob(path, maxdepth=maxdepth, **kwargs))

    @override
    async def _expand_path(
        self,
        path: _MemberPaths,
        recursive: bool = False,
        maxdepth: int | None = None,
        # Forward assume_literal only when newer versions of fsspec supply it.
        *args: bool,
        **kwargs: bool,
    ) -> list[str]:
        # fsspec treats every non-string as a collection of paths.
        if isinstance(path, os.PathLike):
            path = _member_path(path)
        return cast(
            list[str], await super()._expand_path(path, recursive, maxdepth, *args, **kwargs)
        )

    @override
    async def _cat_file(
        self, path: MemberPath, start: int | None = None, end: int | None = None, **kwargs: object
    ) -> bytes:
        member = await self._open_reader(path)
        async with member:
            first, stop, _ = slice(start, end).indices(member.size)
            member.seek(first)
            return await member.read(max(0, stop - first))

    # Type checkers infer None for file contents from fsspec's untyped _cat_file.
    @override
    # pyrefly: ignore [bad-override]
    async def _cat(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        path: _MemberPaths,
        recursive: bool = False,
        on_error: str = "raise",
        batch_size: int | None = None,
        *,
        start: int | None = None,
        end: int | None = None,
        **kwargs: object,
    ) -> bytes | dict[str, bytes | BaseException]:
        path = _member_paths(path)
        if not recursive:
            return cast(
                bytes | dict[str, bytes | BaseException],
                await super()._cat(
                    path, recursive, on_error, batch_size, start=start, end=end, **kwargs
                ),
            )
        # The expanded tree includes directory and symlink metadata. Read
        # regular files once, keeping literal glob characters in their names.
        tree = await self._tree(path)
        names = [name for name, kind in tree.items() if kind == "file"]
        if not names:
            return {}
        values = cast(
            list[bytes | BaseException],
            await asyn._run_coros_in_chunks(
                [self._cat_file(p, start, end, **kwargs) for p in names],
                batch_size=batch_size or self.batch_size,
                nofiles=True,
                return_exceptions=True,
            ),
        )
        result: dict[str, bytes | BaseException] = {}
        for name, value in zip(names, values, strict=True):
            if isinstance(value, BaseException):
                if on_error == "raise":
                    raise value
                if on_error == "omit":
                    continue
            result[name] = value
        return result

    @override
    async def _get(
        self,
        rpath: _MemberPaths,
        lpath: LocalPaths,
        recursive: bool = False,
        callback: Callback = DEFAULT_CALLBACK,
        maxdepth: int | None = None,
        **kwargs: object,
    ) -> None:
        """Download files in bounded batches, draining all workers on cancellation."""
        rpath = _member_paths(rpath)
        paths = rpath if isinstance(rpath, list) and isinstance(lpath, list) else None
        if recursive and paths is None:
            kinds = await self._tree(rpath, maxdepth)
            paths = list(kinds)
        else:
            if paths is None:
                paths = await self._expand_path(rpath, maxdepth=maxdepth)
            kinds = {name: (await self._info(name))["type"] for name in paths}
        if not recursive:
            if isinstance(rpath, str):
                paths = [name for name in paths if kinds[name] != "directory"]
            if "link" in kinds.values():
                raise io.UnsupportedOperation("symlinks cannot be opened")
        if not paths:
            return
        plan = await asyncio.to_thread(download_paths, paths, rpath, lpath, kinds)
        batch = cast(int, kwargs.pop("batch_size", None) or self.batch_size or 16)
        if batch == -1:
            batch = max(1, len(plan))
        if batch < 1:
            raise ValueError("batch_size must be positive or -1")
        callback.set_size(len(plan))
        queue = iter(plan)

        async def worker() -> None:
            for source, target, kind in queue:
                with cast(Callback, callback.branched(source, target, **kwargs)) as child:
                    await self._download(source, target, child, kind)
                callback.relative_update(1)

        tasks = [asyncio.create_task(worker()) for _ in range(min(len(plan), batch))]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                task.cancel()
            await drain(asyncio.gather(*tasks, return_exceptions=True))
            raise

    @override
    async def _get_file(
        self,
        rpath: MemberPath,
        lpath: str | os.PathLike[str] | Writable | None = None,
        callback: Callback = DEFAULT_CALLBACK,
        outfile: Writable | None = None,
        **kwargs: object,
    ) -> None:
        """Stream to a caller-owned file or atomically replace one local file."""
        if outfile is None and not isinstance(lpath, (str, os.PathLike)):
            outfile = lpath
        if outfile is not None:
            await self._download(rpath, outfile, callback)
        elif isinstance(lpath, (str, os.PathLike)):
            await self._download(rpath, os.fspath(lpath), callback, await self._kind(rpath))
        else:
            raise TypeError("get_file requires a local path or writable stream")

    async def _download(
        self, rpath: MemberPath, local: str | Writable, callback: Callback, kind: str | None = None
    ) -> None:
        target: Writable | Location
        if isinstance(local, str):
            if kind == "directory":
                await drain(asyncio.to_thread(os.makedirs, local, exist_ok=True))
                return
            target = Location(local)
        else:
            target = local
        output = AsyncOutput(reset_stream=False)
        try:
            async with await self._open_reader(rpath) as member:
                if isinstance(target, Location):
                    parent = os.path.dirname(target.path) or "."
                    await drain(asyncio.to_thread(os.makedirs, parent, exist_ok=True))
                await drain(output.acquire(target))
                await drain(asyncio.to_thread(callback.set_size, member.size))
                while chunk := await member.read(1 << 20):
                    sent, step = 0, len(chunk)
                    while sent < len(chunk):
                        count = await drain(output.write(chunk[sent : sent + step]))
                        if not count:
                            raise OSError("download made no progress")
                        sent += count
                        step = count
                    await drain(asyncio.to_thread(callback.relative_update, sent))
            cancelled = threading.Event()
            await join(start(output.publish(cancelled.is_set)), cancelled.set)
        finally:
            await drain(output.cleanup())

    @classmethod
    def _file_path(cls, path: MemberPath) -> str:
        name = cls._path(path)
        if not name:
            raise IsADirectoryError(path)
        return name

    async def _open_reader(self, path: MemberPath) -> AsyncMemberReader:
        archive = await self._ensure()
        if not isinstance(archive, AsyncReader):
            raise io.UnsupportedOperation("reopen the published archive to read members")
        return await archive.open(self._file_path(path))

    def _written_kind(self, path: str) -> str | None:
        assert self._index is not None
        if self._pending is not None and path in self._pending.entries:
            return self._pending.entries[path].kind
        info = self._index.info.get(path)
        return info["type"] if info else None

    def _parents(self, path: str) -> list[str]:
        """Find missing directories using the session index and staged writes."""
        if self._written_kind(path) is not None:
            raise FileExistsError(path)
        missing = []
        parent = path.rpartition("/")[0]
        while parent:
            kind = self._written_kind(parent)
            if kind == "directory":
                # Filesystem writes always create every ancestor.
                break
            if kind is not None:
                raise NotADirectoryError(parent)
            missing.append(parent)
            parent = parent.rpartition("/")[0]
        missing.reverse()
        return missing

    async def _write_entry(
        self, writer: AsyncWriter, parents: list[str], entry: Entry, body: Readable | bytes | None
    ) -> None:
        if self._pending is not None:
            for path in parents:
                self._pending.entries[path] = Entry.directory(path)
            if body is None:
                self._pending.entries[entry.path] = entry
            else:
                await drain(asyncio.to_thread(self._pending.add, entry, body))
            return
        # Check the whole group before emitting parents or updating the index.
        if parents:
            await writer._add_with_parents(entry, body)
        else:
            await writer.add(entry, body)
        assert self._index is not None
        for path in parents:
            self._index.add(Entry.directory(path))
        self._index.add(entry)

    @override
    async def _mkdir(self, path: MemberPath, create_parents: bool = True, **kwargs: object) -> None:
        path = self._path(path)
        async with self._writing() as writer:
            await self._make_directory(writer, path, create_parents, bool(kwargs.get("exist_ok")))

    async def _make_directory(
        self, writer: AsyncWriter, path: str, create_parents: bool, exist_ok: bool
    ) -> None:
        if exist_ok and self._written_kind(path) == "directory":
            return
        parents = self._parents(path)
        if not create_parents and parents:
            raise FileNotFoundError(parents[-1])
        await self._write_entry(writer, parents, Entry.directory(path), None)

    @override
    async def _makedirs(self, path: MemberPath, exist_ok: bool = False) -> None:
        await self._mkdir(path, exist_ok=exist_ok)

    @override
    async def _pipe(
        self,
        path: MemberPath | Mapping[MemberPath, Buffer],
        value: Buffer | None = None,
        batch_size: int | None = None,
        *,
        mode: str = "overwrite",
        **kwargs: object,
    ) -> list[None]:
        if isinstance(path, (str, os.PathLike)):
            if value is None:
                raise TypeError("pipe requires a value for a single path")
            path = {_member_path(path): value}
        # One encoder serializes writes. Await each directly so cancellation
        # reaches the active write and leaves no queued tasks to publish.
        return [await self._pipe_file(name, data, mode, **kwargs) for name, data in path.items()]

    @override
    async def _pipe_file(
        self, path: MemberPath, value: Buffer, mode: str = "overwrite", **kwargs: object
    ) -> None:
        path = self._file_path(path)
        async with self._writing() as writer:
            data = buffer_bytes(value)
            await self._write_entry(writer, self._parents(path), Entry(path, len(data)), data)

    # fsspec's synchronous put methods have different positional parameters
    # from their coroutine counterparts. Forward those arguments by name.
    @override
    def put(
        self,
        lpath: LocalPaths,
        rpath: _MemberPaths,
        recursive: bool = False,
        callback: Callback = DEFAULT_CALLBACK,
        maxdepth: int | None = None,
        **kwargs: object,
    ) -> None:
        sync(self.loop, self._put, lpath, rpath, recursive, callback, maxdepth=maxdepth, **kwargs)

    @override
    async def _put(
        self,
        lpath: LocalPaths,
        rpath: _MemberPaths,
        recursive: bool = False,
        callback: Callback = DEFAULT_CALLBACK,
        batch_size: int | None = None,
        maxdepth: int | None = None,
        **kwargs: object,
    ) -> None:
        # One encoder consumes files sequentially. Keep the write lock for
        # the full transfer, with no queued file tasks left on cancellation.
        local = lpath if isinstance(lpath, list) else os.fspath(lpath)
        rpath = _member_paths(rpath)
        async with self._writing() as writer:
            directory = isinstance(rpath, str) and (trailing_sep(rpath) or await self._isdir(rpath))
            target = self._path(rpath) if isinstance(rpath, str) else rpath
            items = await drain(
                asyncio.to_thread(
                    local_tree, local, target, directory, recursive, maxdepth, writer._output
                )
            )
            count = sum(not is_dir for _, _, is_dir in items)
            await drain(asyncio.to_thread(callback.set_size, count))
            for source, name, is_dir in items:
                path = self._path(name) if is_dir else self._file_path(name)
                if is_dir:
                    await self._make_directory(writer, path, create_parents=True, exist_ok=True)
                else:
                    with cast(Callback, callback.branched(source, path, **kwargs)) as child:
                        await self._put_local(writer, source, path, child, output_checked=True)
                    await drain(asyncio.to_thread(callback.relative_update, 1))

    @override
    def put_file(
        self,
        lpath: str | os.PathLike[str],
        rpath: MemberPath,
        callback: Callback = DEFAULT_CALLBACK,
        mode: str = "overwrite",
        **kwargs: object,
    ) -> None:
        sync(self.loop, self._put_file, os.fspath(lpath), rpath, mode, callback=callback, **kwargs)

    @override
    async def _put_file(
        self, lpath: str, rpath: MemberPath, mode: str = "overwrite", **kwargs: object
    ) -> None:
        path = self._file_path(rpath)
        callback = cast(Callback, kwargs.get("callback", DEFAULT_CALLBACK))
        async with self._writing() as writer:
            await self._put_local(writer, lpath, path, callback)

    async def _put_local(
        self,
        writer: AsyncWriter,
        lpath: str,
        path: str,
        callback: Callback,
        *,
        output_checked: bool = False,
    ) -> None:
        parents = self._parents(path)
        files = ExitStack()

        def local_file() -> tuple[Readable, int]:
            if not output_checked:
                OutputFiles(writer._output).excludes(Path(lpath), explicit=True)
            file = files.enter_context(open(lpath, "rb"))  # noqa: SIM115
            return file, os.fstat(file.fileno()).st_size

        try:
            file, size = await drain(asyncio.to_thread(local_file))
            await drain(asyncio.to_thread(callback.set_size, size))
            await self._write_entry(writer, parents, Entry(path, size), file)
            await drain(asyncio.to_thread(callback.relative_update, size))
        finally:
            await drain(asyncio.to_thread(files.close))

    # fsspec's untyped abstract implementation raises unconditionally, so
    # some checkers infer a coroutine that can only return Never.
    @overload
    def open_async(  # pyrefly: ignore [bad-override]
        self, path: MemberPath, mode: Literal["rb"] = "rb", **kwargs: object
    ) -> Acquisition[AsyncMemberReader]: ...

    @overload
    def open_async(
        self, path: MemberPath, mode: Literal["wb", "xb"], **kwargs: object
    ) -> Acquisition[AsyncWritableFile]: ...

    @override
    def open_async(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, path: MemberPath, mode: str = "rb", **kwargs: object
    ) -> Acquisition[AsyncMemberReader | AsyncWritableFile]:
        """Await a member or use it directly in an async with statement."""
        return Acquisition(lambda: self._open_member(path, mode, **kwargs))

    async def _open_member(
        self, path: MemberPath, mode: str, **kwargs: object
    ) -> AsyncMemberReader | AsyncWritableFile:
        if kwargs.get("compression"):
            raise io.UnsupportedOperation("async member compression wrappers are unsupported")
        if mode == "rb":
            return await self._open_reader(path)
        if mode not in ("wb", "xb"):
            raise ValueError("use 'rb', 'wb', or 'xb' for binary members")
        if kwargs.get("autocommit") is False and not self._intrans:
            raise io.UnsupportedOperation("use fs.transaction for deferred writes")
        name = self._file_path(path)
        async with self._writing():
            self._parents(name)
            self._active = AsyncWritableFile(self, name)
            return self._active

    async def _submit_member(self, member: AsyncWritableFile, file: Readable, size: int) -> None:
        with callback_scope(self):
            async with self._writes:
                if self._active is not member:
                    raise ValueError("writable member has been discarded")
                try:
                    writer = await self._writer(member)
                    await self._write_entry(
                        writer, self._parents(member.name), Entry(member.name, size), file
                    )
                finally:
                    self._active = None

    async def _discard_member(self, member: AsyncWritableFile) -> None:
        async with self._writes:
            if self._active is not member:
                return
            if self._pending is not None:
                self._active = None
                self._pending.failed = True
                await drain(member._discard())
                return
        await self._abort()

    @override
    # pyrefly: ignore [bad-override]
    def _open(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        path: str,
        mode: str = "rb",
        *_args: object,
        **_kwargs: object,
    ) -> SyncFile:
        if self.asynchronous:
            raise RuntimeError("use await fs.open_async() with asynchronous=True")
        assert self.loop is not None
        member = cast(
            AsyncMemberReader | AsyncWritableFile, sync(self.loop, self._open_member, path, mode)
        )
        return SyncFile(self.loop, member)

    @override
    def _request_abort(self) -> None:
        if isinstance(self._archive, AsyncWriter):
            self._archive._request_abort()
        super()._request_abort()

    @override
    async def _end(self) -> None:
        if self._needs_context:
            return
        errors: list[BaseException] = []
        async with self._writes:
            if self._pending is not None:
                if not self._aborting:
                    errors.append(RuntimeError("cannot close with an active transaction"))
                    self._aborting = True
                with capture(errors):
                    await drain(asyncio.to_thread(self._detach_transaction().close))
            if self._archive is None and self.mode == "w" and not self._aborting:
                await self._load()
            async with self._acquiring:
                archive = self._archive
            member, self._active = self._active, None
            if member is not None and not self._aborting:
                errors.append(RuntimeError("cannot close filesystem with an open writable member"))
                self._aborting = True
            with capture(errors):
                if isinstance(archive, AsyncWriter) and self._aborting:
                    await archive.abort()
                elif archive is not None:
                    await archive.close()
        if member is not None:
            with capture(errors):
                await member._discard()
        raise_errors(errors)

    async def _close(self) -> None:
        await self._terminate(False)

    aclose = _close

    async def _abort(self) -> None:
        await self._terminate(True)

    def close(self) -> Coroutine[object, object, None] | None:
        if self.asynchronous:
            return self._close()
        sync(self.loop, self._close)
        return None

    def abort(self) -> Coroutine[object, object, None] | None:
        if self.asynchronous:
            return self._abort()
        sync(self.loop, self._abort)
        return None

    def __enter__(self) -> Self:
        if self.asynchronous:
            raise RuntimeError("use async with for an asynchronous filesystem")
        if self.closed:
            raise ValueError("filesystem is closed")
        if self._needs_context:
            sync(self.loop, self.__aenter__)
        return self

    def __exit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        with cleanup(exc):
            sync(self.loop, self._terminate, exc is not None)

    async def __aenter__(self) -> Self:
        self._needs_context = False
        await self._ensure()
        return self

    if TYPE_CHECKING:
        # fsspec has no type stubs, and static checkers cannot see the methods
        # installed below. Keep the coroutine methods as the only implementations.
        @override
        def info(self, path: MemberPath, **kwargs: object) -> _Info: ...  # pyrefly: ignore [bad-override]
        @override
        def exists(self, path: MemberPath, **kwargs: object) -> bool: ...
        @override
        def isfile(self, path: MemberPath) -> bool: ...
        @override
        def isdir(self, path: MemberPath) -> bool: ...
        @overload
        def ls(
            self, path: MemberPath, detail: Literal[True] = True, **kwargs: object
        ) -> list[_Info]: ...
        @overload
        def ls(self, path: MemberPath, detail: Literal[False], **kwargs: object) -> list[str]: ...
        @overload
        def ls(
            self, path: MemberPath, detail: bool = True, **kwargs: object
        ) -> list[str] | list[_Info]: ...
        @override
        def ls(
            self, path: MemberPath, detail: bool = True, **kwargs: object
        ) -> list[str] | list[_Info]: ...
        @overload
        def find(  # pyrefly: ignore [bad-override]
            self,
            path: MemberPath,
            maxdepth: int | None = None,
            withdirs: bool = False,
            detail: Literal[False] = False,
            **kwargs: object,
        ) -> list[str]: ...
        @overload
        def find(
            self,
            path: MemberPath,
            maxdepth: int | None = None,
            withdirs: bool = False,
            *,
            detail: Literal[True],
            **kwargs: object,
        ) -> dict[str, _Info]: ...
        @overload
        def find(
            self,
            path: MemberPath,
            maxdepth: int | None,
            withdirs: bool,
            detail: Literal[True],
            **kwargs: object,
        ) -> dict[str, _Info]: ...
        @overload
        def find(
            self,
            path: MemberPath,
            maxdepth: int | None = None,
            withdirs: bool = False,
            detail: bool = False,
            **kwargs: object,
        ) -> _Matches: ...
        @override
        def find(self, path: MemberPath, *args: object, **kwargs: object) -> _Matches: ...
        @overload
        def glob(
            self,
            path: MemberPath,
            maxdepth: int | None = None,
            *,
            detail: Literal[False] = False,
            **kwargs: object,
        ) -> list[str]: ...
        @overload
        def glob(
            self,
            path: MemberPath,
            maxdepth: int | None = None,
            *,
            detail: Literal[True],
            **kwargs: object,
        ) -> dict[str, _Info]: ...
        @overload
        def glob(
            self, path: MemberPath, maxdepth: int | None = None, *, detail: bool, **kwargs: object
        ) -> _Matches: ...
        @override
        def glob(
            self, path: MemberPath, maxdepth: int | None = None, **kwargs: object
        ) -> _Matches: ...
        @override
        def cat_file(
            self,
            path: MemberPath,
            start: int | None = None,
            end: int | None = None,
            **kwargs: object,
        ) -> bytes: ...
        @override
        def pipe_file(
            self, path: MemberPath, value: Buffer, mode: str = "overwrite", **kwargs: object
        ) -> None: ...
        @override
        def mkdir(
            self, path: MemberPath, create_parents: bool = True, **kwargs: object
        ) -> None: ...
        @override
        def makedirs(self, path: MemberPath, exist_ok: bool = False) -> None: ...

    @overload
    def open(
        self,
        path: MemberPath,
        mode: Literal["rb", "wb", "xb"] = "rb",
        block_size: int | None = None,
        cache_options: Mapping[str, object] | None = None,
        compression: None = None,
        **kwargs: object,
    ) -> SyncFile: ...

    @overload
    def open(
        self,
        path: MemberPath,
        mode: Literal["r", "w", "x", "rt", "wt", "xt"],
        block_size: int | None = None,
        cache_options: Mapping[str, object] | None = None,
        compression: str | None = None,
        **kwargs: object,
    ) -> io.TextIOBase: ...

    @overload
    def open(
        self,
        path: MemberPath,
        mode: str = "rb",
        block_size: int | None = None,
        cache_options: Mapping[str, object] | None = None,
        compression: str | None = None,
        **kwargs: object,
    ) -> io.IOBase: ...

    @override
    def open(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        path: MemberPath,
        mode: str = "rb",
        block_size: int | None = None,
        cache_options: Mapping[str, object] | None = None,
        compression: str | None = None,
        **kwargs: object,
    ) -> io.IOBase:
        """Open a member, preserving exceptional exits through writable wrappers."""
        if mode not in ("w", "x", "wt", "xt", "wb", "xb"):
            return super().open(path, mode, block_size, cache_options, compression, **kwargs)
        if kwargs.get("autocommit") is False and not self._intrans:
            raise io.UnsupportedOperation("use fs.transaction for deferred writes")
        name = self._file_path(path)
        codec = get_compression(name, compression)
        raw = self._open(name, mode[0] + "b")
        if "b" in mode and not codec:
            return raw
        raw._wrapped = True
        buffer = raw
        try:
            if codec:
                buffer = compr[codec](raw, mode="w")
            if "b" in mode:
                wrapper = CompressedWriter(buffer)
            else:
                wrapper = TextWriter(
                    buffer,
                    encoding=cast(str | None, kwargs.get("encoding")),
                    errors=cast(str | None, kwargs.get("errors")),
                    newline=cast(str | None, kwargs.get("newline")),
                )
            wrapper.member = raw
            return wrapper
        except BaseException as exc:
            try:
                if buffer is not raw:
                    with cleanup(exc):
                        buffer.close()
            finally:
                raw._wrapped = False
                raw.__exit__(type(exc), exc, exc.__traceback__)
            raise


def _install_sync_methods() -> None:
    # fsspec's per-instance wrappers hold bound methods, keeping each archive
    # alive until cyclic GC. Class descriptors bind only for the duration of a call.
    for method in vars(AsyncFileSystem):
        name = method.removeprefix("_")
        if name == method or name in vars(ZstarFileSystem) or name not in vars(AbstractFileSystem):
            continue
        fn = getattr(ZstarFileSystem, method)
        if inspect.iscoroutinefunction(fn):
            setattr(ZstarFileSystem, name, asyn.sync_wrapper(fn))
        elif inspect.isasyncgenfunction(fn) and hasattr(asyn, "async_gen_wrapper"):
            setattr(ZstarFileSystem, name, asyn.async_gen_wrapper(fn))


_install_sync_methods()
