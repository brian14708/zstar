"""Exercise public archive operations using the installed wheel."""

import asyncio
import io
import os
import subprocess
import sys
from array import array
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from pathlib import Path, PureWindowsPath

import pytest
import zstar
from zstar import Entry, ErrorKind, Extent, Limits, ReaderOptions, WriterOptions

from . import async_test


class ShortReads(io.BytesIO):
    def read(self, size=-1):
        return super().read(min(size, 17))


@pytest.fixture(scope="module")
def example() -> bytes:
    buffer = io.BytesIO()
    with zstar.open(buffer, "w", options=WriterOptions(frame_size=257, page_size=1)) as writer:
        writer.add("docs/readme.txt", b"hello\nworld!\n")
        writer.add(
            Entry("data", 3, uid=4, gid=2, mode=0o600, mtime_ns=-123456789),
            io.BytesIO(b"foo"),
        )
        writer.add(Entry.symlink("link", "../docs/readme.txt"))
        writer.add_extents(Entry("ref"), [Extent.external("foo", offset=1, length=3)])
        writer.add(Entry("sparse", 20), b"abc", ranges=[(5, 8)])
    assert not buffer.closed
    return buffer.getvalue()


@async_test
async def test_line_reads_reuse_ranges_without_changing_other_cursor_operations():
    data = b"first\nnext\n" + b"a" * (2 * io.DEFAULT_BUFFER_SIZE) + b"\nend"
    archive = io.BytesIO()
    with zstar.open(archive, "w") as writer:
        writer.add_extents(Entry("log"), [Extent.external("key", offset=0, length=len(data))])

    calls = []

    class Log:
        size = len(data)

        def read_range(self, offset, length):
            calls.append((offset, length))
            return data[offset : offset + length]

    def resolve(locator):
        assert locator == "key"
        return Log()

    with zstar.open(archive, resolver=resolve) as reader, reader.open("log") as member:
        assert member.readline(0) == b""
        assert next(member) == b"first\n"
        assert member.tell() == 6
        assert member.readline(2) == b"ne"
        assert member.read(1) == b"x"
        buf = bytearray(2)
        assert member.readinto(buf) == 2 and buf == b"t\n"
        assert calls == [(0, min(io.DEFAULT_BUFFER_SIZE, len(data)))]
        assert member.read_range(0, 1) == b"f"
        assert member.tell() == 11
        assert member.readline() == data[11:-3]
        assert member.seek(0) == 0
        assert list(member) == data.splitlines(keepends=True)
        assert member.seek(7, 2) == len(data) + 7 and member.readline() == b""
        with pytest.raises(io.UnsupportedOperation):
            member.write(b"x")
    calls.clear()
    async with zstar.aopen(archive, resolver=resolve) as reader, reader.open("log") as member:
        assert await member.readline() == b"first\n"
        assert await member.readinto(buf) == 2 and buf == b"ne"
        assert await member.read(2) == b"xt"
        assert await member.readline() == b"\n"
        assert len(calls) == 1
        assert member.seek(-3, 2) == len(data) - 3
        assert await member.readline() == b"end"
        assert await member.readline() == b""
        member.seek(0)
        assert [line async for line in member] == data.splitlines(keepends=True)


@async_test
async def test_large_read_after_a_buffered_line_and_short_input_reads():
    tail = b"0123456789" * 250_000 + b"end"
    buf = io.BytesIO()
    with zstar.open(buf, "w") as writer:
        writer.add("log", b"start\n" + tail)

    source = ShortReads(buf.getvalue())
    source.seek(7)
    with zstar.open(source) as reader, reader.open("log") as member:
        assert member.readline() == b"start\n"
        assert member.read() == tail
        assert member.tell() == member.size
        assert member.read() == b""
    async with zstar.aopen(source) as reader, reader.open("log") as member:
        assert await member.readline() == b"start\n"
        assert await member.read() == tail
        assert member.tell() == member.size
        assert await member.read() == b""
    assert source.tell() == 7


@async_test
async def test_readline_stops_before_an_unavailable_extent():
    output = io.BytesIO()
    with zstar.open(output, "w") as writer:
        writer.add_extents(
            Entry("log"),
            [
                Extent.external("ok", offset=0, length=5),
                Extent.external("missing", offset=0, length=3),
            ],
        )

    def resolve(locator):
        if locator == "ok":
            return b"line\n"
        raise FileNotFoundError(locator)

    with zstar.open(output, resolver=resolve) as reader, reader.open("log") as member:
        assert member.readline() == b"line\n"
        with pytest.raises(FileNotFoundError, match="missing"):
            member.readline()
    async with zstar.aopen(output, resolver=resolve) as reader, reader.open("log") as member:
        assert await member.readline() == b"line\n"
        with pytest.raises(FileNotFoundError, match="missing"):
            await member.readline()


def test_base_package_is_independent_of_fsspec(tmp_path):
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            """
import asyncio, io, sys, sysconfig, zstar
from pathlib import Path
from typing import get_type_hints

if sysconfig.get_config_var("Py_GIL_DISABLED"):
    assert not sys._is_gil_enabled()
for member in (zstar.MemberReader, zstar.AsyncMemberReader):
    assert get_type_hints(member.readinto)["return"] is int

b = io.BytesIO()
with zstar.open(b, "w") as writer:
    writer.add("f", b"yes")
with zstar.open(b.getvalue()) as reader:
    assert reader.read("f") == b"yes"

async def check_local():
    path = Path("local archive.tar.zst").resolve()
    async with zstar.aopen(path.as_uri(), "w") as writer:
        await writer.add("f", b"local")
    async with zstar.aopen(path) as reader:
        assert await reader.read("f") == b"local"
    with zstar.open("local://" + str(path)) as reader:
        assert reader.read("f") == b"local"

asyncio.run(check_local())
assert "zstar._fsspec_storage" not in sys.modules
assert "fsspec" not in sys.modules
assert "s3fs" not in sys.modules
""",
        ],
        cwd=tmp_path,
        check=True,
    )


@async_test
@pytest.mark.parametrize("whence", [os.SEEK_SET, os.SEEK_END])
async def test_borrowed_io_keeps_control_of_its_lifecycle(example, whence):
    class Store(io.BytesIO):
        def unexpected(self, *args):
            pytest.fail("the SDK took ownership of caller-provided I/O")

        acquire = publish = cleanup = abort = check = aclose = unexpected

        @property
        def size(self):
            return len(self.getvalue())

        def read_range(self, offset, length):
            return self.getvalue()[offset : offset + length]

    with Store(example) as stream:
        original = stream.seek(0, whence)
        zstar.open(stream, "w").abort()
        assert stream.tell() == original and stream.getvalue() == example
        with zstar.open(stream, "w") as writer:
            writer.add("old", b"previous")
            writer.add("f", b"yes")
        async with zstar.aopen(stream) as reader:
            await reader.verify()
            assert await reader.get("link") is None
            assert await reader.read("f") == b"yes"
        stream.seek(0, whence)
        async with zstar.aopen(stream, "w") as writer:
            await writer.add("f", b"again")
        with zstar.open(stream) as reader:
            reader.verify()
            assert reader.get("old") is None
            assert reader.read("f") == b"again"
        assert not stream.closed


def test_defaults_and_options():
    assert WriterOptions() == WriterOptions(
        compression_level=3,
        frame_size=1 << 20,
        page_size=64 << 10,
        max_staging_bytes=2**64 - 1,
    )
    assert ReaderOptions() == ReaderOptions(
        max_external_sources=4096, footer_prefetch_bytes=128 << 10, metadata_cache_bytes=64 << 20
    )
    with pytest.raises(FrozenInstanceError):
        ReaderOptions().footer_prefetch_bytes = 0
    with pytest.raises(TypeError):
        WriterOptions(123)
    with pytest.raises(ValueError, match="compression_level"):
        WriterOptions(compression_level=10)
    with pytest.raises(ValueError, match="max_read_bytes"):
        Limits(max_read_bytes=-1)
    with pytest.raises(ValueError, match="archive mode"):
        zstar.open(b"", "x")
    with pytest.raises(TypeError):
        zstar.open(b"", options=WriterOptions())
    with pytest.raises(TypeError):
        zstar.open(io.StringIO("text"))


def test_entry_metadata_defaults_and_validation():
    assert Entry("file").mode == 0o644
    assert Entry("d", kind="directory") == Entry.directory("d")
    assert Entry("l", kind="symlink", target="f") == Entry.symlink("l", "f")
    assert Entry.directory("private", mode=0).mode == 0
    with pytest.raises(ValueError, match="size"):
        Entry("d", 1, kind="directory")
    with pytest.raises(TypeError):
        Entry("f", 4, 0o640)
    with pytest.raises(TypeError):
        Entry("ref", extents=[Extent.external("id", offset=0, length=4)])


def test_extent_coordinates_are_keyword_only():
    assert Extent.local(frame_offset=20, frame_size=50, offset=3, length=7) == Extent(
        "local", offset=3, length=7, frame_offset=20, frame_size=50
    )
    assert Extent.external("id", offset=3, length=7) == Extent(
        "external", offset=3, length=7, locator="id"
    )
    assert Extent.zero(7) == Extent("zero", offset=0, length=7)
    with pytest.raises(TypeError):
        Extent("zero", 0, 7)
    with pytest.raises(TypeError):
        Extent.local(20, 50, 3, 7)
    with pytest.raises(TypeError):
        Extent.external("id", 3, 7)


def test_extent_validation():
    with pytest.raises(ValueError, match="length"):
        Extent.zero(0)
    with pytest.raises(ValueError, match="frame_size"):
        Extent.local(frame_offset=0, frame_size=0, offset=0, length=1)
    with pytest.raises(ValueError, match="locator"):
        Extent.external("", offset=0, length=1)


def test_metadata_only_entries_preserve_custom_fields():
    directory = Entry.directory("dir", mode=0, uid=23, gid=45, mtime_ns=-1)
    link = Entry.symlink("link", "./dir", mode=0o740, uid=7, gid=8, mtime_ns=9)
    output = io.BytesIO()
    with zstar.open(output, "w") as writer:
        writer.add(directory)
        writer.add(link)
    with zstar.open(output) as reader:
        assert reader.get("dir") == directory
        assert reader.get("link") == link


def test_reader_entries_can_be_reused_with_new_content(example):
    with zstar.open(example) as source:
        local = source.get("data")
        external = source.get("ref")
    output = io.BytesIO()
    with zstar.open(output, "w") as writer:
        writer.add(local, b"new")
        writer.add_extents(external, external.extents)
    with zstar.open(output, resolver=lambda _: b"abcd") as copy:
        assert copy.read(local.path) == b"new"
        assert copy.get(local.path).mode == local.mode
        assert copy.get(external.path) == external
        assert copy.read(external.path) == b"bcd"


@async_test
async def test_add_validates_inputs_before_writing():
    directory = Entry.directory(Path("docs"))
    empty = Entry(Path("docs/empty"))
    link = Entry.symlink(Path("latest"), PureWindowsPath(r"docs\empty"))
    external = Entry(Path("ref"))
    extents = [Extent.external("key", offset=0, length=1)]
    stream = io.BytesIO(b"unused")
    sync, asynchronous = io.BytesIO(), io.BytesIO()
    with zstar.open(sync, "w") as writer:
        with pytest.raises(TypeError, match="bytes-like"):
            writer.add("docs")
        with pytest.raises(TypeError, match="Entry"):
            writer.add("docs", stream)
        with pytest.raises(TypeError, match="ranges"):
            writer.add("docs", b"", ranges=[])
        with pytest.raises(TypeError, match="Entry"):
            writer.add_extents("ref", extents)
        with pytest.raises(ValueError, match="regular file"):
            writer.add_extents(directory, extents)
        with pytest.raises(ValueError, match="size"):
            writer.add_extents(Entry("ref", 2), extents)
        with pytest.raises(ValueError, match="body"):
            writer.add(Entry(empty.path, 1))
        with pytest.raises(ValueError, match="body"):
            writer.add(directory, b"")
        for entry in (directory, empty, link):
            writer.add(entry)
        writer.add_extents(external, extents)
    async with zstar.aopen(asynchronous, "w") as writer:
        with pytest.raises(TypeError, match="Extent"):
            await writer.add_extents(external, [1])
        with pytest.raises(ValueError, match="regular file"):
            await writer.add_extents(link, extents)
        with pytest.raises(ValueError, match="external extent"):
            await writer.add_extents(external, [Extent.zero(1)])
        with pytest.raises(TypeError, match="check_eof"):
            await writer.add("docs", b"", check_eof=False)
        with pytest.raises(ValueError, match="body"):
            await writer.add(link, stream)
        with pytest.raises(ValueError, match="regular file"):
            await writer.add(directory, b"", ranges=[])
        for entry in (directory, empty, link):
            await writer.add(entry)
        await writer.add_extents(external, extents)
    assert stream.tell() == 0
    assert sync.getvalue() == asynchronous.getvalue()
    with zstar.open(sync) as reader:
        reader.verify()
        assert reader.read(empty.path) == b""
        assert reader.get(link.path).target == empty.path == "docs/empty"
        assert reader.get(external.path).path == external.path == "ref"


@async_test
async def test_direct_iteration_retains_independent_scans(example):
    with zstar.open(example) as reader:
        sync_scan = iter(reader)
        entries = list(reader.entries())
    assert list(sync_scan) == entries
    assert sync_scan.closed
    assert [e.path for e in entries] == ["data", "docs", "docs/readme.txt", "link", "ref", "sparse"]
    async with zstar.aopen(example) as reader:
        async_scan = aiter(reader)
        assert [entry async for entry in reader.entries()] == entries
    # Requests already waiting at EOF must all observe exhaustion.
    pending = [anext(async_scan, None) for _ in range(len(entries) + 2)]
    assert await asyncio.gather(*pending) == [*entries, None, None]
    assert async_scan.closed


def test_multi_page_and_independent_cursors(example):
    source = io.BytesIO(example)
    source.seek(6)
    opts = ReaderOptions(footer_prefetch_bytes=0, metadata_cache_bytes=0)
    with zstar.open(source, options=opts, resolver=lambda _: b"1234") as archive:
        assert archive.get("absent") is None
        with pytest.raises(FileNotFoundError):
            archive.open("absent")
        with pytest.raises(IsADirectoryError):
            archive.open("docs")
        with pytest.raises(io.UnsupportedOperation):
            archive.open("link")
        link = archive.get("link")
        assert link.kind == "symlink" and link.target == "../docs/readme.txt"
        for name in ("data", "link"):
            with pytest.raises(NotADirectoryError, match=name):
                next(archive.entries(name))
        assert archive.get("docs").mode == 0o755
        entry = archive.get("data")
        assert (entry.uid, entry.gid, entry.mode, entry.mtime_ns) == (4, 2, 0o600, -123456789)
        with pytest.raises(FrozenInstanceError):
            entry.size = 5
        assert archive.read("ref") == b"234"
        assert archive.read("sparse") == bytes(5) + b"abc" + bytes(12)
        assert archive.get("sparse").extents[0] == Extent.zero(5)
        first = archive.open("docs/readme.txt")
        second = archive.open("docs/readme.txt")
        assert first.readable() and first.seekable() and not first.writable()
        assert first.read(2) == b"he"
        assert first.tell() == 2
        assert first.read_range(6, 5) == b"world"
        assert first.tell() == 2
        assert second.tell() == 0

    with pytest.raises(ValueError, match="closed"):
        archive.get("data")
    assert first.seek(20) == 20
    assert first.read() == b""
    assert first.seek(-3, os.SEEK_CUR) == 17
    assert first.read(1) == b""
    assert first.tell() == 17
    assert first.seek(-7, os.SEEK_END) == 6
    into = bytearray(5)
    assert first.readinto(into) == 5
    assert into == b"world"
    assert list(second) == [b"hello\n", b"world!\n"]
    first.close()
    second.close()
    with pytest.raises(ValueError, match="closed"):
        first.read()
    assert source.tell() == 6
    assert not source.closed


@async_test
async def test_archive_reads_follow_binary_stream_semantics(example):
    path = Path("docs/readme.txt")
    with zstar.open(example) as reader:
        async with zstar.aopen(example) as async_reader:
            for size, offset, expected in [
                (5, 6, b"world"),
                (0, 1, b""),
                (5, 11, b"!\n"),
                (None, 6, b"world!\n"),
                (-1, 20, b""),
            ]:
                assert reader.read(path, size, offset=offset) == expected
                assert await async_reader.read(path, size, offset=offset) == expected
            with pytest.raises(ValueError, match="negative seek"):
                reader.read(path, offset=-1)
            with pytest.raises(ValueError, match="negative seek"):
                await async_reader.read(path, offset=-1)


def test_threaded_borrowed_cursor(example):
    source = ShortReads(example)
    source.seek(3)
    opts = ReaderOptions(footer_prefetch_bytes=0, metadata_cache_bytes=0)
    with zstar.open(source, options=opts) as archive, ThreadPoolExecutor(max_workers=5) as pool:
        assert list(pool.map(archive.read, ["data"] * 20)) == [b"foo"] * 20
    assert source.tell() == 3
    assert not source.closed


def test_concurrent_writes_share_directory_ancestors():
    files = {f"shared/nested/{i:02}": bytes([i]) * 1024 for i in range(32)}
    output = io.BytesIO()
    with ThreadPoolExecutor(max_workers=8) as pool:
        with zstar.open(output, "w") as writer:
            list(pool.map(writer.add, files, files.values()))
        with zstar.open(output.getvalue()) as reader:
            assert [entry.path for entry in reader] == ["shared", "shared/nested", *files]
            assert list(pool.map(reader.read, files)) == list(files.values())


def test_limits_and_buffers(example):
    data = bytearray(example)
    limits = Limits(max_read_bytes=2)
    with zstar.open(data, options=ReaderOptions(limits=limits)) as archive:
        data[:] = bytes(len(data))
        assert archive.read("docs/readme.txt") == b"hello\nworld!\n"
        assert archive.read("data", 3) == b"foo"
    with pytest.raises(zstar.ZstarError) as problem:
        zstar.open(b"bad")
    assert problem.value.kind == ErrorKind.NOT_ZSTAR


@async_test
async def test_member_range_bounds_and_position(example):
    options = ReaderOptions(limits=Limits(max_read_bytes=2))
    with zstar.open(example, options=options) as reader, reader.open("data") as sync:
        async with (
            zstar.aopen(example, options=options) as async_reader,
            async_reader.open("data") as member,
        ):
            assert sync.read(1) == await member.read(1) == b"f"
            assert sync.read_range(3, 0) == await member.read_range(3, 0) == b""
            for offset, length in [(4, 0), (2, 2), (0, 2**64 - 1), (2**64 - 1, 1)]:
                with pytest.raises(ValueError, match="logical file range"):
                    sync.read_range(offset, length)
                with pytest.raises(ValueError, match="logical file range"):
                    await member.read_range(offset, length)
            with pytest.raises(zstar.ZstarError) as sync_error:
                sync.read_range(0, 3)
            with pytest.raises(zstar.ZstarError) as async_error:
                await member.read_range(0, 3)
            assert sync_error.value.kind == async_error.value.kind == ErrorKind.RESOURCE_LIMIT
            assert sync.read_range(0, 2) == await member.read_range(0, 2) == b"fo"
            assert sync.tell() == member.tell() == 1
            assert sync.read() == await member.read() == b"oo"


@async_test
async def test_binary_buffers_use_byte_sizes_and_snapshot_mutable_inputs():
    values = array("H", [1, 2, 3, 4])
    data = values.tobytes()
    matrix = memoryview(data).cast("H", shape=[2, 2])
    sliced = memoryview(values)[::2]
    output = io.BytesIO()
    with zstar.open(output, "w") as writer:
        with pytest.raises(ValueError, match="length"):
            writer.add(Entry("array", len(values)), values)
        writer.add("array", values)
        writer.add(Entry("matrix", matrix.nbytes), matrix)
        writer.add(Entry("runs", 8), sliced, ranges=iter([(2, 6)]))
        writer.add_extents(Entry("external"), [Extent.external("id", offset=1, length=3)])
    encoded = array("B", output.getvalue())
    with zstar.open(encoded, resolver=lambda _: values) as reader:
        del encoded[:]
        assert reader.read("array") == reader.read("matrix") == data
        assert reader.read("runs") == bytes(2) + sliced.tobytes() + bytes(2)
        assert reader.read("external") == data[1:4]
        into = array("I", [0, 0])
        with reader.open("array") as member:
            assert member.readinto(into) == len(data)
            assert into.tobytes() == data

    output = io.BytesIO()
    async with zstar.aopen(output, "w") as writer:
        await writer.add("matrix", matrix)
        await writer.add(Entry("array", len(data)), values)
        await writer.add(Entry("runs", 8), sliced, ranges=[(0, 4)])
        await writer.add_extents(Entry("external"), [Extent.external("id", offset=0, length=4)])
    encoded = array("B", output.getvalue())
    async with zstar.aopen(encoded, resolver=lambda _: sliced) as reader:
        del encoded[:]
        assert await reader.read("array") == await reader.read("matrix") == data
        assert await reader.read("runs") == sliced.tobytes() + bytes(4)
        assert await reader.read("external") == sliced.tobytes()


def test_buffer_inputs_require_the_buffer_protocol():
    class ConvertsToBytes:
        def __bytes__(self):
            return b"abc"

    with zstar.open(io.BytesIO(), "w") as writer:
        for obj in (3, [1, 2, 3], ConvertsToBytes()):
            with pytest.raises(TypeError):
                zstar.open(obj)
            with pytest.raises(TypeError):
                writer.add("bad/file", obj)
            with pytest.raises(TypeError):
                writer.add(Entry("file", 3), obj)
        writer.add("file", b"abc")
        assert not writer.poisoned


@async_test
async def test_archive_and_member_acquisition_in_task_groups(tmp_path, example):
    class BinaryPath(os.PathLike[bytes]):
        def __fspath__(self) -> bytes:
            return os.fsencode(tmp_path / "example.tar.zst")

    path = BinaryPath()
    async with await asyncio.create_task(zstar.aopen(path, "w")) as writer:
        with pytest.raises(TypeError, match="text"):
            await writer.add(path, b"data")
        await writer.add("file", b"data")
    with zstar.open(path) as reader:
        assert reader.read("file") == b"data"

    async with asyncio.TaskGroup() as group:
        opened = group.create_task(zstar.aopen(path))
        other = group.create_task(zstar.aopen(example))
    async with opened.result() as first, other.result() as second, asyncio.TaskGroup() as group:
        one = group.create_task(first.open("file"))
        two = group.create_task(second.open("data"))
    async with one.result(), two.result():
        assert await one.result().read() == b"data"
        assert await two.result().read() == b"foo"


@async_test
async def test_async_member_acquisition_and_context_cleanup(example):
    scope = zstar.aopen(example)
    async with scope as archive:
        pending = archive.open("data")
        async with pending as member:
            assert await member.read() == b"foo"
        assert member.closed
        with pytest.raises(RuntimeError, match="already used"):
            await pending
        direct = await archive.open("data")
        with pytest.raises(RuntimeError, match="user"):
            async with archive.open("data") as failed:
                raise RuntimeError("user")
        assert failed.closed
    assert archive.closed
    async with direct:
        assert await direct.read() == b"foo"
    with pytest.raises(RuntimeError, match="already used"):
        await scope


@async_test
async def test_async_reader_and_copy(tmp_path: Path, example):
    source = io.BytesIO(example)
    loop = asyncio.get_running_loop()
    dest = tmp_path / "materialized.tar.zst"

    async def resolver(locator):
        assert locator == "foo"
        assert asyncio.get_running_loop() is loop
        return b"1234"

    async with zstar.aopen(source, resolver=resolver) as original:
        async with zstar.aopen(dest, "w") as writer:
            await writer.copy_archive_extensions(original)
            async for entry in original.entries():
                await writer.materialize_entry(original, entry.path)
            await writer.add(Entry("z", 3), io.BytesIO(b"bar"))
            await writer.finish()
            assert not dest.exists()
        assert dest.is_file()
    assert not source.closed
    archive = await zstar.aopen(dest)
    link = await archive.get("link")
    assert link.kind == "symlink" and link.target == "../docs/readme.txt"
    with pytest.raises(io.UnsupportedOperation):
        await archive.read("link", 1)
    with pytest.raises(NotADirectoryError, match="link"):
        await anext(archive.entries("link"))
    assert await archive.read("ref") == b"234"
    assert await archive.read("z") == b"bar"
    assert (await archive.get("data")).mtime_ns == -123456789
    stream = await archive.open("docs/readme.txt")
    await archive.close()
    with pytest.raises(ValueError, match="closed"):
        await archive.read("data")
    async with stream:
        assert stream.seek(77) == 77
        assert await stream.read() == b""
        assert stream.seek(-72, 1) == 5
        target = bytearray(2)
        assert await stream.readinto(target) == 2
        assert target == b"\nw"
        assert await stream.read() == b"orld!\n"


@async_test
async def test_async_writer_callbacks_and_concurrent_writes():
    output = io.BytesIO()
    loop = asyncio.get_running_loop()

    class Sink:
        async def write(self, data):
            assert asyncio.get_running_loop() is loop
            return output.write(data[:17])

        async def flush(self):
            assert asyncio.get_running_loop() is loop

    class Body:
        def __init__(self):
            self.buf = io.BytesIO(b"abc")

        async def read(self, count):
            assert asyncio.get_running_loop() is loop
            return self.buf.read(min(count, 2))

    async with zstar.aopen(Sink(), "w") as writer:
        await writer.add(Entry("x", 7), Body(), ranges=[(2, 5)])
        await asyncio.gather(*(writer.add(f"p/{n}", b"y") for n in range(20)))
    with zstar.open(output.getvalue()) as reader:
        assert reader.read("x") == bytes(2) + b"abc" + bytes(2)
        assert len(list(reader.entries())) == 22


@async_test
async def test_borrowed_async_cursor_serialized_across_archives(example):
    loop = asyncio.get_running_loop()
    stream = io.BytesIO(example)
    stream.seek(7)

    class Input:
        async def read(self, count):
            assert asyncio.get_running_loop() is loop
            await asyncio.sleep(0)
            return stream.read(min(count, 19))

        async def seek(self, offset, whence=0):
            assert asyncio.get_running_loop() is loop
            await asyncio.sleep(0)
            return stream.seek(offset, whence)

        async def tell(self):
            return stream.tell()

        async def close(self):
            stream.close()

    source = Input()
    with pytest.raises(TypeError, match="aopen"):
        zstar.open(source)
    opts = ReaderOptions(footer_prefetch_bytes=0, metadata_cache_bytes=0)
    one, two = await asyncio.gather(*(zstar.aopen(source, options=opts) for _ in range(2)))
    async with one, two:
        assert await asyncio.gather(one.read("data"), two.read("docs/readme.txt")) == [
            b"foo",
            b"hello\nworld!\n",
        ]
    assert not stream.closed and stream.tell() == 7
