"""Advanced copies, extension values at all scopes, and corruption categories."""

import asyncio
import copy
import io
import pickle
import struct
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict, replace
from pathlib import Path

import cbor2
import pytest
import zstar
from zstar import Entry, ErrorKind, Extent

from . import async_test

try:
    from compression import zstd
except ImportError:
    from backports import zstd


def unpack(data):
    # The test input has at most one entry page. Inspect the wire directly so
    # page and directory fields need not be exposed on detached entries.
    metadata, _, directory, _ = struct.unpack_from("<4Q", data, -36)

    def decode(wrapped):
        return cbor2.loads(zstd.decompress(wrapped[8:]))

    head = data[: -44 - metadata]
    page = decode(data[-44 - metadata : -44 - directory]) if metadata > directory else None
    return head, page, decode(data[-44 - directory : -44])


def pack(head, page, directory):
    def wrap(value):
        raw = cbor2.dumps(value)
        frame = zstd.compress(raw, options={zstd.CompressionParameter.checksum_flag: 1})
        return struct.pack("<II", 0x184D2A5E, len(frame)) + frame, len(raw)

    entries, decoded = (b"", 0) if page is None else wrap(page)
    if page is not None:
        directory["pages"][0][1:3] = [len(entries), decoded]
    tail, size = wrap(directory)
    footer = struct.pack(
        "<II4Q4s",
        0x184D2A5F,
        36,
        len(entries) + len(tail),
        decoded + size,
        len(tail),
        size,
        b"Z*01",
    )
    return head + entries + tail + footer


def with_extensions(empty=False):
    buf = io.BytesIO()
    with zstar.open(buf, "w") as writer:
        if not empty:
            writer.add(Entry("file", 5, mtime_ns=123456789), b"hello")
    head, page, directory = unpack(buf.getvalue())
    if not empty:
        page["entries"][0].append({"x-attrs": {"note": [2**63, -7, True, "str", b"bytes"]}})
        page["x-page"] = {"extra": b"hello"}
        directory["pages"][0].append({"x-descriptor": "info"})
    directory["x-archive"] = {"f": 2}
    return pack(head, page, directory)


def check_extensions(data):
    _, page, directory = unpack(data)
    assert directory["x-archive"] == {"f": 2}
    if page is not None:
        assert directory["pages"][0][-1] == {"x-descriptor": "info"}
        assert page["x-page"] == {"extra": b"hello"}
        assert page["entries"][0][-1] == {"x-attrs": {"note": [2**63, -7, True, "str", b"bytes"]}}


def decoded_frame(data, extent):
    start = extent.frame_offset
    return zstd.decompress(data[start : start + extent.frame_size])


def test_metadata_and_errors_can_cross_process_boundaries():
    with zstar.open(with_extensions()) as reader:
        entry = reader.get("file")
    attrs = asdict(entry)["optional_attributes"]
    assert type(attrs) is type(attrs["x-attrs"]) is dict
    assert attrs["x-attrs"]["note"][-1] == b"bytes"
    for member in (
        entry,
        Entry("file", 3, optional_attributes=attrs),
    ):
        for clone in (copy.deepcopy(member), pickle.loads(pickle.dumps(member))):
            assert hash(clone) == hash(member) and clone == member
            with pytest.raises(TypeError):
                clone.optional_attributes["x-attrs"]["note"] = ()
    with pytest.raises(zstar.ZstarError) as failure:
        zstar.open(b"broken")
    error = pickle.loads(pickle.dumps(failure.value))
    assert isinstance(error, zstar.ZstarError)
    assert error.kind is failure.value.kind and error.args == failure.value.args


def test_native_copy_preserves_metadata_and_extensions():
    original = with_extensions()
    referenced = io.BytesIO()
    sources = {}

    def locate(extent):
        assert extent.source == "local"
        locator = f"frame:{extent.frame_offset}"
        sources[locator] = decoded_frame(original, extent)
        return locator

    with (
        zstar.open(original) as source,
        zstar.open(referenced, "w") as writer,
    ):
        entry = source.get("file")
        assert entry.mtime_ns == 123456789
        attr = entry.optional_attributes["x-attrs"]
        assert attr["note"] == (2**63, -7, True, "str", b"bytes")
        with pytest.raises(TypeError):
            attr["note"] = "changed"
        with pytest.raises(TypeError):
            entry.optional_attributes["x-attrs"] = "changed"
        writer.reference_entry(source, Path("file"), locate)
    check_extensions(referenced.getvalue())

    out = io.BytesIO()
    with (
        zstar.open(referenced, resolver=sources.__getitem__) as source,
        zstar.open(out, "w") as writer,
    ):
        assert source.get("file").extents[0].source == "external"
        assert source.read("file") == b"hello"
        writer.materialize_entry(source, Path("file"))
    check_extensions(out.getvalue())
    with zstar.open(out) as archive:
        assert archive.read("file") == b"hello"
        assert archive.get("file").optional_attributes == entry.optional_attributes

    empty = io.BytesIO()
    with zstar.open(with_extensions(True)) as source, zstar.open(empty, "w") as writer:
        writer.copy_archive_extensions(source)
    check_extensions(empty.getvalue())


@async_test
async def test_copy_rejects_a_file_in_place_of_a_required_parent_before_emission():
    source = io.BytesIO()
    with zstar.open(source, "w") as writer:
        writer.add("dir", b"not a directory")
        writer.add("tree/leaf", b"leaf")

    def unexpected(extent):
        pytest.fail("rejected copies must not resolve frame locators")

    first, second = io.BytesIO(), io.BytesIO()
    with zstar.open(source) as reader, zstar.open(first, "w") as writer:
        writer.add(Entry("dir/child", 1), b"x")
        with pytest.raises(NotADirectoryError):
            writer.reference_entry(reader, "dir", unexpected)
        writer.add(Entry.directory("dir"))
        writer.materialize_entry(reader, "tree/leaf")
        writer.materialize_entry(reader, "tree")
    async with zstar.aopen(source) as reader, zstar.aopen(second, "w") as writer:
        await writer.add(Entry("dir/child", 1), b"x")
        with pytest.raises(NotADirectoryError):
            await writer.materialize_entry(reader, "dir")
        await writer.add(Entry.directory("dir"))
        await writer.materialize_entry(reader, "tree/leaf")
        await writer.materialize_entry(reader, "tree")
    assert first.getvalue() == second.getvalue()
    with zstar.open(first) as archive:
        assert archive.read("tree/leaf") == b"leaf"
        assert archive.read("dir/child") == b"x"


@async_test
async def test_bulk_copy_conflict_is_retryable_only_before_the_first_write():
    source = io.BytesIO()
    with zstar.open(source, "w") as writer:
        writer.add("a", b"first")
        writer.add("b", b"second")

    with zstar.open(source) as reader, zstar.open(io.BytesIO(), "w") as writer:
        writer.add("a", b"existing")
        with pytest.raises(FileExistsError, match="a"):
            writer.materialize_archive(reader)
        writer.materialize_entry(reader, "b")

    async with zstar.aopen(source) as reader:
        writer = await zstar.aopen(io.BytesIO(), "w")
        await writer.add("b", b"existing")
        with pytest.raises(FileExistsError, match="b"):
            await writer.materialize_archive(reader)
        assert writer.poisoned
        with pytest.raises(ValueError, match="poison"):
            await writer.close()


@async_test
async def test_async_copy_with_loop_local_locator():
    original = with_extensions()
    refs = io.BytesIO()
    sources = {}
    loop = asyncio.get_running_loop()

    async def locate(e):
        assert asyncio.get_running_loop() is loop
        sources["ref"] = decoded_frame(original, e)
        return "ref"

    async with zstar.aopen(original) as source, zstar.aopen(refs, "w") as writer:
        await writer.reference_entry(source, Path("file"), locate)
    check_extensions(refs.getvalue())
    out = io.BytesIO()

    class Resolver:
        async def open(self, locator):
            assert asyncio.get_running_loop() is loop
            return io.BytesIO(sources[locator])

    async with (
        zstar.aopen(refs, resolver=Resolver()) as source,
        zstar.aopen(out, "w") as writer,
    ):
        await writer.copy_archive_extensions(source)
        await writer.materialize_entry(source, Path("file"))
    check_extensions(out.getvalue())
    async with zstar.aopen(out) as result:
        assert await result.read("file") == b"hello"


@async_test
async def test_materialize_archive_releases_sources_between_members():
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        for name in ("a", "b"):
            writer.add_extents(Entry(name), [Extent.external(name, offset=0, length=1)] * 2)

    events = []

    @contextmanager
    def resolve(name):
        events.append(name)
        with io.BytesIO(name.encode()) as source:
            yield source
        events.append("close")

    with zstar.open(data, resolver=resolve) as reader, zstar.open(io.BytesIO(), "w") as writer:
        writer.materialize_archive(reader)
        assert events == ["a", "close", "b", "close"]

    events.clear()
    async with (
        zstar.aopen(data, resolver=resolve) as reader,
        zstar.aopen(io.BytesIO(), "w") as writer,
    ):
        await writer.materialize_archive(reader)
        assert events == ["a", "close", "b", "close"]


def test_external_source_reuse_and_ranges():
    calls = Counter()
    reads = []

    class Ranges:
        size = 6

        def read_range(self, offset, length):
            reads.append((offset, length))
            return b"abcdef"[offset : offset + length]

    def resolver(locator):
        calls[locator] += 1
        return Ranges()

    data = io.BytesIO()
    values = [
        Extent.external("a", offset=1, length=3),
        Extent.zero(5),
        Extent.external("a", offset=4, length=2),
    ]
    entry = Entry("pointer", 10, uid=23, mtime_ns=-5)
    with zstar.open(data, "w") as writer:
        writer.add_extents(entry, iter(values))
    with zstar.open(data) as archive:
        with pytest.raises(zstar.ZstarError) as failure:
            archive.read("pointer")
        assert failure.value.kind == ErrorKind.UNSUPPORTED_FEATURE
    with zstar.open(data, resolver=resolver) as archive, archive.open("pointer") as stream:
        assert stream.read(1) == b"b"
        assert stream.read() == b"cd" + bytes(5) + b"ef"
        assert calls == Counter(a=1)
        assert reads == [(1, 1), (2, 2), (4, 2)]
        assert archive.read("pointer", 2, offset=7) == b"\x00e"
        assert calls == Counter(a=2)
        assert archive.get("pointer").extents == tuple(values)
        assert archive.get("pointer").uid == 23


def test_failed_opens_count_once_per_locator_and_scope():
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add_extents(
            Entry("pair"), [Extent.external(key, offset=0, length=1) for key in ("a", "b")]
        )

    opened = []

    def resolve(locator):
        opened.append(locator)
        if len(opened) == 1:
            raise FileNotFoundError(locator)
        return locator.encode()

    options = zstar.ReaderOptions(max_external_sources=1)
    with zstar.open(data, resolver=resolve, options=options) as reader, reader.open("pair") as f:
        with pytest.raises(FileNotFoundError):
            f.read(1)
        f.seek(1)
        with pytest.raises(zstar.ZstarError) as failure:
            f.read(1)
        assert failure.value.kind == ErrorKind.RESOURCE_LIMIT
        assert opened == ["a"]
        f.seek(0)
        assert f.read(1) == b"a"
        assert f.read_range(1, 1) == b"b"
        assert opened == ["a", "a", "b"]


def test_reference_copy_keeps_the_original_locator_across_reopens():
    original, copied = io.BytesIO(), io.BytesIO()
    objects = {"record:7:v1": b"abc"}

    def resolve(locator):
        if locator not in objects:
            raise FileNotFoundError(locator)
        return objects[locator]

    with zstar.open(original, "w") as writer:
        writer.add_extents(Entry("item"), [Extent.external("record:7:v1", offset=1, length=2)])
    with zstar.open(original) as reader, zstar.open(copied, "w") as writer:
        writer.reference_entry(reader, "item", lambda _: pytest.fail("no local frames"))
    objects["record:7:v2"] = b"xyz"
    for data in original, copied:
        with zstar.open(data, resolver=resolve) as reader:
            assert reader.read("item") == b"bc"
    del objects["record:7:v1"]
    with zstar.open(copied, resolver=resolve) as reader:
        reader.verify()
        with pytest.raises(FileNotFoundError, match="record:7:v1"):
            reader.read("item")


def test_mixed_local_external_zero_and_reference():
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add("payload", b"axxb")
        (frame,) = writer.flush_entry("payload")
        local = replace(frame, offset=frame.offset + 1, length=2)
        mixed = (local, Extent.external("ext", offset=1, length=2), Extent.zero(3))
        writer.add_extents(Entry("mixed"), mixed)
    frames = {"ext": b"abc"}
    with zstar.open(data, resolver=frames.__getitem__) as reader:
        reader.verify()
        assert reader.get("payload").extents == (frame,)
        assert reader.get("mixed").extents == mixed
        assert reader.read("mixed") == b"xxbc" + bytes(3)
        copied = io.BytesIO()
        with zstar.open(copied, "w") as writer:

            def locate(e):
                assert e == local
                frames["local"] = decoded_frame(data.getvalue(), e)
                return "local"

            writer.reference_entry(reader, "mixed", locate)
    with zstar.open(copied, resolver=frames.__getitem__) as reader:
        assert reader.read("mixed") == b"xxbc" + bytes(3)
        assert reader.get("mixed").extents == (
            Extent.external("local", offset=local.offset, length=2),
            Extent.external("ext", offset=1, length=2),
            Extent.zero(3),
        )


@async_test
async def test_typed_attributes_and_packed_frame_receipts():
    values = {"x-meta": {"data": (True, -(2**63), 2**64 - 1, "雪", b"\0")}}
    link = Entry.symlink("link", "file", optional_attributes=values)
    values["x-meta"]["data"] = ()
    attrs = link.optional_attributes
    assert attrs["x-meta"]["data"][1] == -(2**63)
    with pytest.raises(ValueError, match="x-"):
        Entry("bad", optional_attributes={"reserved": True})
    with pytest.raises(TypeError, match="extension"):
        Entry("bad", optional_attributes={"x-missing": None})
    buf = io.BytesIO()
    async with zstar.aopen(buf, "w") as writer:
        await writer.add(link)
        await writer.add(Entry("file", 4, optional_attributes=attrs), b"abcd")
        (frame,) = await writer.flush_entry("file")
        await writer.add_extents(
            Entry("ref", optional_attributes=attrs),
            [frame, Extent.external("key", offset=0, length=1)],
        )
    async with zstar.aopen(buf, resolver=lambda _: b"e") as reader:
        await reader.verify()
        assert await reader.read("ref") == b"abcde"
        async for entry in reader:
            assert entry.optional_attributes == attrs


@async_test
async def test_stream_eof_check_can_be_disabled_for_adjacent_bodies():
    stream = io.BytesIO(b"abcde!")
    buf = io.BytesIO()
    with zstar.open(buf, "w") as writer:
        writer.add(Entry("a", 3), stream, check_eof=False)
        writer.add(Entry("b", 4), stream, ranges=[(1, 3)], check_eof=False)
    assert stream.read() == b"!"
    stream.seek(0)
    other = io.BytesIO()
    async with zstar.aopen(other, "w") as writer:
        await writer.add(Entry("a", 3), stream, check_eof=False)
        await writer.add(Entry("b", 4), stream, ranges=[(1, 3)], check_eof=False)
    assert stream.read() == b"!"
    assert buf.getvalue() == other.getvalue()
    with zstar.open(buf) as reader:
        assert reader.read("a") == b"abc"
        assert reader.read("b") == b"\0de\0"


def test_malformed_metadata_and_frame_integrity():
    data = with_extensions()
    head, page, directory = unpack(data)
    page["entries"][0][0] = "../escape"
    invalid = pack(head, page, directory)
    with zstar.open(invalid) as archive:
        with pytest.raises(zstar.ZstarError) as invalid_metadata:
            list(archive.entries())
        assert invalid_metadata.value.kind == ErrorKind.MALFORMED_METADATA

    with zstar.open(data) as archive:
        e = archive.get("file").extents[0]
    corrupt = bytearray(data)
    corrupt[e.frame_offset + e.frame_size - 1] ^= 1
    with zstar.open(corrupt) as archive:
        assert archive.get("file").size == 5
        with pytest.raises(zstar.ZstarError) as bad_checksum:
            archive.read("file")
        assert bad_checksum.value.kind == ErrorKind.INTEGRITY_FAILURE
        with pytest.raises(zstar.ZstarError) as bad_range:
            archive.read("file", 3)
        assert bad_range.value.kind == ErrorKind.INTEGRITY_FAILURE

    corrupt[e.frame_offset] = 0
    with zstar.open(corrupt) as archive:
        with pytest.raises(zstar.ZstarError) as malformed:
            archive.read("file")
        assert malformed.value.kind == ErrorKind.MALFORMED_FRAME
    for offset, expected in [
        (-1, ErrorKind.UNSUPPORTED_VERSION),
        (-40, ErrorKind.MALFORMED_FOOTER),
    ]:
        damaged = bytearray(data)
        damaged[offset] ^= 1
        with pytest.raises(zstar.ZstarError) as failure:
            zstar.open(damaged)
        assert failure.value.kind == expected


@async_test
async def test_scans_report_namespace_errors_in_entry_order():
    head, page, directory = unpack(with_extensions())
    bad_path = "missing/z"
    page["entries"].append([bad_path, 0, 0o644, 0, 0, 0, []])
    directory["pages"][0][0] = bad_path
    data = pack(head, page, directory)
    with zstar.open(data) as archive:
        entries = archive.entries()
        assert next(entries).path == "file"
        with pytest.raises(zstar.ZstarError) as failure:
            next(entries)
        assert failure.value.kind == ErrorKind.MALFORMED_METADATA
        assert entries.closed
    async with zstar.aopen(data) as archive:
        entries = archive.entries()
        assert (await anext(entries)).path == "file"
        with pytest.raises(zstar.ZstarError) as failure:
            await anext(entries)
        assert failure.value.kind == ErrorKind.MALFORMED_METADATA
        assert entries.closed
