"""Static consumer checks against the installed package. Run with just lint."""

import asyncio
import sys
from array import array
from collections.abc import Mapping
from contextlib import aclosing, closing
from datetime import datetime
from io import BytesIO, IOBase
from pathlib import Path
from typing import BinaryIO, assert_type

import zstar
from zstar.fsspec import ZstarFileSystem
from zstar.types import AsyncInput, AsyncSource, Input, Source

if sys.version_info >= (3, 14):
    from io import Reader, Writer

    Readable = Reader[bytes]
    Writable = Writer[bytes]
else:
    from zstar.types import Readable, Writable


class SizedReads:
    def __init__(self, data: bytes):
        self.data = BytesIO(data)

    def read(self, size: int, /) -> bytes:
        return self.data.read(size)


def standard_io(file: BinaryIO, body: Readable, output: Writable) -> None:
    buf = array("B", b"1234")
    with zstar.open(file, resolver=lambda _: buf) as reader, zstar.open(output, "w") as writer:
        writer.add(path=Path("array"), data=buf)
        writer.add(zstar.Entry.directory(Path("docs")))
        writer.add(zstar.Entry("body", 1), body, check_eof=False)
        assert_type(writer.flush_entry(Path("body")), tuple[zstar.Extent, ...])
        entry = zstar.Entry(Path("docs") / "custom", 4)
        assert_type(entry.path, str)
        assert_type(entry.extents, tuple[zstar.Extent, ...])
        writer.add(path=entry, data=SizedReads(b"ab"), ranges=[(1, 3)])
        writer.add_path(Path("reports"), arcname=Path("archive/reports"))
        with reader.open(Path("f")) as member:
            assert_type(member.name, str)
            assert_type(member.readinto(buf), int)
            readable: Readable = member
            assert_type(readable.read(), bytes)
    with zstar.open(buf) as reader, zstar.open(file, "w") as writer:
        writer.add("f", reader.read("f"))


def filesystem(data: bytes) -> None:
    with ZstarFileSystem(data) as fs:
        assert_type(fs.info(Path("f"))["size"], int)
        assert_type(fs.info("f")["mtime"], float)
        assert_type(fs.exists("f"), bool)
        assert_type(fs.ls("")[0]["name"], str)
        assert_type(fs.ls("", detail=False), list[str])
        assert_type(fs.find(""), list[str])
        assert_type(fs.find("", detail=True)["f"]["mode"], int)
        assert_type(fs.find("", None, True, True)["f"]["uid"], int)
        assert_type(fs.glob("**"), list[str])
        assert_type(fs.glob("**", detail=True)["f"]["mtime_ns"], int)
        assert_type(fs.cat_file("f", -2), bytes)
        assert_type(fs.modified("f"), datetime)
        assert_type(fs.readlink("link"), str)
        with fs.open("f", "rb", 4096, {}, "gzip") as compressed:
            assert_type(compressed, IOBase)
        with fs.open(Path("f")) as binary, fs.open("f", "rt", 4096) as text:
            assert_type(binary.name, str)
            assert_type(binary.mode, str)
            assert_type(binary.size, int | None)
            assert_type(binary.read(), bytes)
            assert_type(text.read(), str)
    with ZstarFileSystem(BytesIO(), "w") as fs:
        fs.pipe_file("f", array("B", data))
        with fs.open("g", "wb", 4096) as output:
            assert_type(output.write(data), int)


async def standard_async_io(body: asyncio.StreamReader, output: asyncio.StreamWriter) -> None:
    async with asyncio.TaskGroup() as group:
        task = group.create_task(zstar.aopen(output, "w"))
    async with task.result() as writer:
        assert_type(writer, zstar.AsyncWriter)
        await writer.add(zstar.Entry.symlink(Path("link"), Path("body")))
        await writer.add(path=zstar.Entry("body", 2), data=body, check_eof=False)
        await writer.add(zstar.Entry("sparse", 3), body, ranges=[(1, 2)])
        await writer.add_extents(
            zstar.Entry(Path("ref")), [zstar.Extent.external("id", offset=0, length=1)]
        )
        await writer.add_path(Path("local"))
        assert_type(await writer.flush_entry("body"), tuple[zstar.Extent, ...])


async def standard_tasks(data: bytes) -> None:
    task = asyncio.create_task(zstar.aopen(data))
    async with await task as reader:
        assert_type(reader, zstar.AsyncReader)
        async with await asyncio.create_task(reader.open("f")) as member:
            assert_type(member, zstar.AsyncMemberReader)


def blocking(data: bytes, output: BytesIO) -> None:
    class Ranges:
        size = len(data)
        max_range_bytes = 8 << 20

        def read_range(self, start: int, count: int) -> bytes:
            return data[start : start + count]

    borrowed: Source = Ranges()
    assert_type(borrowed.read_range(0, 1), bytes)
    dest = zstar.destination(output.write, flush=output.flush, publish=lambda: "version")
    with (
        zstar.open(borrowed, resolver=lambda _: closing(BytesIO(data))) as reader,
        zstar.open(dest, "w") as writer,
    ):
        assert_type(reader, zstar.Reader)
        assert_type(writer, zstar.Writer)
        assert_type(reader.get(Path("f")), zstar.Entry | None)
        assert_type(reader.read(Path("f"), 2, offset=1), bytes)
        with zstar.open(closing(BytesIO(data)), resolver=reader) as linked:
            assert_type(linked.read("ref"), bytes)
        reader.verify()
        for item in reader.entries(Path("docs"), max_depth=1):
            assert_type(item, zstar.Entry)
            assert_type(item.optional_attributes, Mapping[str, zstar.ExtensionValue])
        writer.materialize_archive(reader)
        with reader.open("f") as member:
            assert_type(member, zstar.MemberReader)
            assert_type(member.readinto(bytearray(2)), int)
            assert_type(member.read_range(0, 2), bytes)
    assert_type(writer.version_id, str | None)


def extent_constructors() -> None:
    assert_type(zstar.Extent("zero", offset=0, length=3), zstar.Extent)
    assert_type(zstar.Extent.zero(3), zstar.Extent)
    assert_type(zstar.Extent.external("id", offset=1, length=3), zstar.Extent)
    assert_type(zstar.Extent.local(frame_offset=0, frame_size=40, offset=1, length=3), zstar.Extent)


def attributes(data: bytes) -> None:
    attrs: Mapping[str, zstar.ExtensionValue] = {"x-user": {"flags": (True, 1, b"v")}}
    with zstar.open(BytesIO(), "w") as writer:
        writer.add(zstar.Entry("f", len(data), optional_attributes=attrs), data)
        extents = [zstar.Extent.external("source", offset=0, length=1)]
        writer.add_extents(zstar.Entry("ref", optional_attributes=attrs), extents)


async def asynchronous(data: bytes, external: Input) -> None:
    class Ranges:
        size = len(data)

        async def read_range(self, offset: int, length: int) -> bytes:
            return data[offset : offset + length]

        async def aclose(self) -> None:
            pass

    async def resolve(key: str) -> AsyncInput:
        return external

    def managed(key: str) -> AsyncInput:
        return aclosing(Ranges())

    async def write(chunk: bytes) -> int:
        return len(chunk)

    async def close() -> None:
        pass

    async def locate(extent: zstar.Extent) -> str:
        return f"frame-{extent.frame_offset}"

    source: AsyncSource = Ranges()
    dest = zstar.destination(write, abort=close, close=close)
    reader = await zstar.aopen(source, resolver=resolve)
    assert_type(reader, zstar.AsyncReader)
    async with reader, zstar.aopen(dest, "w") as writer:
        assert_type(writer, zstar.AsyncWriter)
        async with zstar.aopen(data, resolver=reader) as linked:
            assert_type(await linked.read("ref", offset=1), bytes)
        await reader.verify()
        async for item in reader.entries(max_depth=2):
            assert_type(item, zstar.Entry)
        async with reader.open(Path("f")) as member:
            assert_type(member, zstar.AsyncMemberReader)
            assert_type(await member.read(), bytes)
            assert_type(member.tell(), int)
        await writer.reference_archive(reader, locate)
    async with ZstarFileSystem(aclosing(Ranges()), resolver=managed, asynchronous=True) as fs:
        async with fs.open_async(Path("f")) as stream:
            assert_type(stream, zstar.AsyncMemberReader)
        acquired = await fs.open_async("f")
        assert_type(acquired, zstar.AsyncMemberReader)
        await acquired.close()
    async with (
        ZstarFileSystem(BytesIO(), "w", asynchronous=True) as files,
        files.open_async("f", "wb") as out,
    ):
        assert_type(await out.write(b"x"), int)
