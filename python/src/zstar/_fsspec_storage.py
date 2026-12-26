"""fsspec storage for direct and chained URLs, including external sources."""

from __future__ import annotations

import asyncio
import io
import re
import uuid
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, BinaryIO, Generic, ParamSpec, Self, TypeVar, cast
from urllib.parse import unquote

import fsspec
from fsspec import AbstractFileSystem
from fsspec.asyn import get_loop, sync

from ._storage import AsyncStage, Cancelled, Location, Snapshot, Stage, StagedFile
from ._util import capture, override, raise_errors
from .types import (
    AsyncSource,
    ErrorKind,
    Source,
    StorageOptions,
    Writable,
    ZstarError,
    _Hook,
)

if TYPE_CHECKING:
    from fsspec.implementations.http import HTTPFileSystem
    from s3fs import S3FileSystem

_P = ParamSpec("_P")
_T = TypeVar("_T")
_PART = 8 << 20
_MAX_PARTS = 10_000
_ETAG = re.compile(r'"[!#-~\x80-\xff]*"')


def _transport(message: str) -> ZstarError:
    return ZstarError(ErrorKind.TRANSPORT, message)


def _version(value: object) -> str:
    if not isinstance(value, str) or not value or value == "null":
        raise ValueError("S3 requires a non-null VersionId")
    return value


@dataclass(slots=True)
class _RemoteRanges(Generic[_T]):
    size: int
    read_range: Callable[[int, int], _T]


@dataclass(frozen=True, slots=True, kw_only=True)
class FsspecLocation(Location):
    protocol: str
    options: StorageOptions
    fs: AbstractFileSystem | None

    def memory(self) -> AbstractFileSystem:
        if self.fs is not None:
            return self.fs
        return fsspec.filesystem("memory", **{**self.options, "skip_instance_cache": True})

    def _source(self, snapshot: Snapshot, *, asynchronous: bool) -> _RemoteSource:
        # External URLs have their own discovery and validators, but can
        # reuse default connections without inheriting archive credentials.
        if snapshot.parent is not None and self.fs is None and not self.options:

            def create() -> tuple[AbstractFileSystem, _Hook]:
                remote = _RemoteSource(self)
                return remote.fs, remote.aclose if asynchronous else remote.close

            fs = snapshot.client(self.protocol, create)
            return _RemoteSource(replace(self, fs=fs))
        source = _RemoteSource(self)
        if source.owned:
            snapshot.own(source.aclose if asynchronous else source.close)
        return source

    @override
    def open_source(self, snapshot: Snapshot) -> bytes | Source:
        if self.protocol == "memory":
            return cast(bytes, self.memory().cat_file(self.path))
        source = self._source(snapshot, asynchronous=False)
        size = source.sync(source.discover, snapshot)
        return _RemoteRanges(size, source.read)

    @override
    async def aopen_source(self, snapshot: Snapshot) -> bytes | AsyncSource:
        if self.protocol == "memory":
            return cast(bytes, await asyncio.to_thread(self.memory().cat_file, self.path))
        source = self._source(snapshot, asynchronous=True)
        size = await source.run(source.discover, snapshot)
        return _RemoteRanges(size, source.aread)

    @override
    def stage(self) -> Stage:
        if self.protocol == "memory":
            return _MemoryStage(self)
        if self.protocol == "s3":
            return _SyncUpload(_MultipartUpload(self))
        raise io.UnsupportedOperation("HTTP archives are read-only")

    @override
    def astage(self) -> Stage | AsyncStage:
        if self.protocol == "s3":
            return _MultipartUpload(self)
        return self.stage()


class _MemoryStage(StagedFile):
    is_local = False

    def __init__(self, loc: FsspecLocation):
        super().__init__(loc.path)
        self.fs = loc.memory()

    @override
    def acquire(self) -> Writable:
        self.path = cast(str, self.fs._strip_protocol(self.path))
        if self.fs.isdir(self.path):
            raise IsADirectoryError(self.path)
        temp = f"{self.path}.zstar-{uuid.uuid4().hex}"
        self.file = cast(BinaryIO, self.fs.open(temp, "xb"))
        self.temp = temp
        return self.file

    @override
    def replace(self) -> None:
        # mv expands globs, including metacharacters in the private key.
        # MemoryFileSystem.cp_file replaces the literal key in one assignment.
        self.fs.cp_file(self.temp, self.path)
        self.remove()

    @override
    def remove(self) -> None:
        self.fs.rm_file(self.temp)


class _Remote:
    def __init__(self, loc: FsspecLocation):
        self.path = loc.path
        options = dict(loc.options)
        self.owned = loc.fs is None
        self.version_id: str | None = None
        self.bucket: str | None = None
        self.key: str | None = None
        if loc.protocol == "s3":
            options.pop("part_size", None)  # Zstar's multipart encoder owns this option.
            path, sep, version = self.path.partition("?versionId=")
            if sep:
                self.path = path
                self.version_id = _version(unquote(version))
            for name in ("version_id", "VersionId", "versionId"):
                if name in options:
                    explicit = _version(options.pop(name))
                    if self.version_id is not None and explicit != self.version_id:
                        raise ValueError("conflicting S3 versions")
                    self.version_id = explicit
            options["version_aware"] = True
        options.update(asynchronous=True, skip_instance_cache=True)
        self.fs = loc.fs if loc.fs is not None else fsspec.filesystem(loc.protocol, **options)
        self.loop = getattr(self.fs, "loop", None)
        if loc.protocol == "s3":
            self.bucket, self.key, _ = self.s3fs.split_path(self.path)
            if not self.bucket or not self.key:
                raise ValueError("S3 requires a bucket and key")

    @property
    def http(self) -> HTTPFileSystem:
        return cast("HTTPFileSystem", self.fs)

    @property
    def s3fs(self) -> S3FileSystem:
        return cast("S3FileSystem", self.fs)

    def sync(
        self, fn: Callable[_P, Coroutine[object, object, _T]], *args: _P.args, **kwargs: _P.kwargs
    ) -> _T:
        return cast(_T, sync(self.loop or get_loop(), fn, *args, **kwargs))

    async def run(
        self, fn: Callable[_P, Coroutine[object, object, _T]], *args: _P.args, **kwargs: _P.kwargs
    ) -> _T:
        # A borrowed synchronous filesystem may already own an open client
        # on fsspec's I/O loop. Do not migrate that client to the caller's loop.
        if self.loop is not None and self.loop is not asyncio.get_running_loop():
            result = asyncio.run_coroutine_threadsafe(fn(*args, **kwargs), self.loop)
            return await asyncio.wrap_future(result)
        return await fn(*args, **kwargs)

    async def _close(self) -> None:
        if not self.owned:
            return
        if self.bucket is not None:
            creator = getattr(self.fs, "_s3creator", None)
            if creator is not None:
                await creator.__aexit__(None, None, None)
        else:
            session = getattr(self.fs, "_session", None)
            if session is not None:
                await session.close()

    async def call(self, method: str, **kwargs: object) -> dict[str, object]:
        return await self.run(
            self.s3fs._call_s3, method, Bucket=self.bucket, Key=self.key, **kwargs
        )


class _RemoteSource(_Remote):
    _invalid = False
    _effective_url: str
    _etag: str
    _size: int

    def close(self) -> None:
        self.sync(self._close)

    async def aclose(self) -> None:
        await self.run(self._close)

    def check(self) -> None:
        if self._invalid:
            raise _transport("HTTP source snapshot is no longer valid")

    def _http_options(self) -> dict[str, Any]:
        options = dict(self.http.kwargs)
        headers = {
            name: value
            for name, value in options.pop("headers", {}).items()
            if name.lower() not in ("range", "if-match", "accept-encoding")
        }
        headers["Accept-Encoding"] = "identity"
        options.update(headers=headers, auto_decompress=False, raise_for_status=False)
        options.setdefault("allow_redirects", True)
        return options

    async def discover(self, snapshot: Snapshot) -> int:
        if self.bucket is not None:
            pinned = {} if self.version_id is None else {"VersionId": self.version_id}
            info = await self.call("head_object", **pinned)
            version = _version(info.get("VersionId"))
            if self.version_id is not None and self.version_id != version:
                raise _transport("S3 returned a different version")
            self.version_id = snapshot.version_id = version
            return cast(int, info["ContentLength"])

        session = await self.http.set_session()
        async with session.head(
            self.http.encode_url(self.path), **self._http_options()
        ) as response:
            if response.status == 404:
                raise FileNotFoundError(self.path)
            if response.status in (401, 403):
                raise PermissionError(self.path)
            if response.status != 200 or response.content_length is None:
                raise _transport("HTTP discovery requires a successful HEAD with Content-Length")
            validators = response.headers.getall("ETag", list[str]())
            if len(validators) != 1 or _ETAG.fullmatch(validators[0]) is None:
                raise _transport("HTTP discovery requires a strong ETag")
            if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                raise _transport("HTTP server did not return the identity representation")
            self._effective_url = str(response.url)
            self._etag = validators[0]
            self._size = response.content_length
            # Only the archive backs shared caches. Each external handle
            # checks its own validator when that locator is read.
            if snapshot.parent is None:
                snapshot.validator = self.check
            return self._size

    def read(self, offset: int, length: int) -> bytes:
        return self.sync(self._read, offset, length)

    async def aread(self, offset: int, length: int) -> bytes:
        return await self.run(self._read, offset, length)

    async def _read(self, offset: int, length: int) -> bytes:
        self.check()
        if not length:
            return b""
        end = offset + length
        if self.bucket is not None:
            return await self.s3fs._cat_file(
                self.path, start=offset, end=end, version_id=self.version_id
            )

        options = self._http_options()
        headers = cast(dict[str, str], options["headers"])
        headers.update({"If-Match": self._etag, "Range": f"bytes={offset}-{end - 1}"})
        session = await self.http.set_session()
        async with session.get(self.http.encode_url(self.path), **options) as response:
            # Strong validators are scoped to the resource that issued them.
            if str(response.url) != self._effective_url:
                self._invalid = True
                raise _transport("HTTP redirect target changed")
            if response.status == 412 or response.headers.getall("ETag", list[str]()) != [
                self._etag
            ]:
                self._invalid = True
                raise _transport("HTTP archive validator changed or disappeared")
            if response.status != 206:
                raise _transport(f"expected HTTP 206, received {response.status}")
            if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                raise _transport("HTTP range response must use identity encoding")
            expected = f"bytes {offset}-{end - 1}/{self._size}"
            if response.headers.getall("Content-Range", list[str]()) != [expected]:
                raise _transport("invalid HTTP Content-Range")
            if response.content_length is not None and response.content_length != length:
                raise _transport("invalid HTTP range length")
            # Bound the body even for a chunked, misbehaving server.
            data = await response.content.readexactly(length)
            if await response.content.read(1):
                raise _transport("oversized HTTP range body")
            self.check()
            return data


class _MultipartUpload(_Remote):
    def __init__(self, loc: FsspecLocation):
        part_size = loc.options.get("part_size", _PART)
        if not isinstance(part_size, int) or not (5 << 20) <= part_size <= (5 << 30):
            raise ValueError("S3 part_size must be between 5 MiB and 5 GiB")
        self._part_size = part_size
        super().__init__(loc)
        if self.version_id is not None:
            raise ValueError("an S3 destination must name a key without a version")
        self.upload_id: str | None = None
        self._buffer = bytearray()
        self._parts: list[dict[str, object]] = []

    async def acquire(self) -> Self:
        status = await self.run(self.s3fs._call_s3, "get_bucket_versioning", Bucket=self.bucket)
        if status.get("Status") != "Enabled":
            raise ValueError("S3 archive destinations require bucket versioning")
        upload = await self.call("create_multipart_upload")
        self.upload_id = cast(str, upload["UploadId"])
        return self

    async def _part(self) -> None:
        number = len(self._parts) + 1
        if number > _MAX_PARTS:
            raise ZstarError(
                ErrorKind.RESOURCE_LIMIT,
                f"S3 upload exceeds {_MAX_PARTS} parts. Increase storage_options['part_size']",
            )
        response = await self.call(
            "upload_part", UploadId=self.upload_id, PartNumber=number, Body=bytes(self._buffer)
        )
        self._parts.append({"PartNumber": number, "ETag": response["ETag"]})
        self._buffer.clear()

    async def write(self, data: bytes) -> int:
        view = memoryview(data)
        while view:
            chunk = view[: self._part_size - len(self._buffer)]
            self._buffer.extend(chunk)
            view = view[len(chunk) :]
            if len(self._buffer) == self._part_size:
                await self._part()
        return len(data)

    async def flush(self) -> None:
        # The encoder only flushes at the end of a successful finish.
        if self._buffer:
            await self._part()

    async def publish(self, cancelled: Cancelled) -> str | None:
        return await self.run(self._complete, cancelled)

    async def _complete(self, cancelled: Cancelled) -> str | None:
        if cancelled():
            return None
        result = await self.call(
            "complete_multipart_upload",
            UploadId=self.upload_id,
            MultipartUpload={"Parts": self._parts},
        )
        self.upload_id = None
        self.fs.invalidate_cache(self.path)
        return _version(result.get("VersionId"))

    async def cleanup(self) -> None:
        errors: list[BaseException] = []
        if self.upload_id is not None:
            with capture(errors):
                await self.call("abort_multipart_upload", UploadId=self.upload_id)
                self.upload_id = None
        self._buffer.clear()
        with capture(errors):
            await self.run(self._close)
        raise_errors(errors)


class _SyncUpload:
    """Run the same multipart session on fsspec's loop for blocking writers."""

    def __init__(self, upload: _MultipartUpload):
        self.upload = upload

    def acquire(self) -> Self:
        self.upload.sync(self.upload.acquire)
        return self

    def write(self, data: bytes) -> int:
        return self.upload.sync(self.upload.write, data)

    def flush(self) -> None:
        self.upload.sync(self.upload.flush)

    def publish(self, cancelled: Cancelled) -> str | None:
        return self.upload.sync(self.upload.publish, cancelled)

    def cleanup(self) -> None:
        self.upload.sync(self.upload.cleanup)
