"""Application-owned I/O and explicitly delegated snapshot and publication hooks."""

import asyncio
import io
import socket
import threading
from contextlib import aclosing, asynccontextmanager, closing, contextmanager
from contextvars import ContextVar
from types import SimpleNamespace

import pytest
import zstar
from zstar import Entry

from . import BlockedIO, async_test


@asynccontextmanager
async def connected_streams():
    left, right = socket.socketpair()
    incoming, outgoing = await asyncio.open_connection(sock=left)
    received, sender = await asyncio.open_connection(sock=right)
    try:
        yield incoming, outgoing, received, sender
    finally:
        outgoing.close()
        sender.close()
        await asyncio.gather(outgoing.wait_closed(), sender.wait_closed())


@async_test
async def test_asyncio_streams_are_borrowed_and_drained_on_the_owner_loop(monkeypatch):
    async with connected_streams() as (body, output, received, sender):
        with pytest.raises(TypeError, match="aopen"):
            zstar.open(output, "w")
        with pytest.raises(TypeError, match="seekable"):
            await zstar.aopen(body)

        async def use_wrong_loop():
            with pytest.raises(TypeError, match="event loop"):
                await zstar.aopen(output, "w")

        await asyncio.to_thread(asyncio.run, use_wrong_loop())
        loop = asyncio.get_running_loop()
        write, drain = output.write, output.drain
        calls = []

        def send(data):
            assert asyncio.get_running_loop() is loop
            calls.append("write")
            write(data)

        async def flush():
            assert asyncio.get_running_loop() is loop
            calls.append("drain")
            await drain()

        monkeypatch.setattr(output, "write", send)
        monkeypatch.setattr(output, "drain", flush)
        sender.write(b"hello")
        sender.write_eof()
        async with zstar.aopen(output, "w") as writer:
            await writer.add(Entry("message", 5), body)
        assert calls and calls == ["write", "drain"] * (len(calls) // 2)
        assert not output.is_closing()
        output.write_eof()
        with zstar.open(await asyncio.wait_for(received.read(), 5)) as reader:
            assert reader.read("message") == b"hello"


@async_test
async def test_asyncio_drain_failure_and_cancellation_leave_socket_open(monkeypatch):
    async with connected_streams() as (_, output, _, _):
        drain = BlockedIO()
        monkeypatch.setattr(output, "drain", drain.wait)
        writer = await zstar.aopen(output, "w")
        await drain.cancel_during(writer.close())
        await writer.abort()
        assert writer.closed and not output.is_closing()

        async def fail():
            raise BrokenPipeError("drain failed")

        monkeypatch.setattr(output, "drain", fail)
        writer = await zstar.aopen(output, "w")
        for terminal in (writer.close, writer.abort):
            with pytest.raises(BrokenPipeError, match="drain failed"):
                await terminal()
        assert not output.is_closing()


@async_test
async def test_raw_streams_signal_would_block_instead_of_eof_or_success():
    class WouldBlock(io.RawIOBase):
        def readinto(self, buffer):
            return None

        def write(self, data):
            return None

    with WouldBlock() as stream:
        writer = zstar.open(stream, "w")
        with pytest.raises(BlockingIOError):
            writer.close()
        writer = await zstar.aopen(stream, "w")
        with pytest.raises(BlockingIOError):
            await writer.close()
        with pytest.raises(BlockingIOError), zstar.open(io.BytesIO(), "w") as writer:
            writer.add(Entry("body", 1), stream)
        with pytest.raises(BlockingIOError):
            async with zstar.aopen(io.BytesIO(), "w") as writer:
                await writer.add(Entry("body", 0), stream)
        assert not stream.closed


@pytest.mark.parametrize("resolver", [{}, {"blob": b"abcde"}])
def test_readers_reject_mapping_resolvers_before_acquisition(pointer, resolver):
    with pytest.raises(TypeError, match="resolver must be callable"):
        zstar.open(pointer, resolver=resolver)
    with pytest.raises(TypeError, match="resolver must be callable"):
        zstar.aopen(pointer, resolver=resolver)


@async_test
async def test_resolver_lookup_errors_preserve_the_original_cause(pointer):
    def resolve(locator):
        raise KeyError(locator)

    with zstar.open(pointer, resolver=resolve) as reader, pytest.raises(zstar.ZstarError) as sync:
        reader.read("ref")
    async with zstar.aopen(pointer, resolver=resolve) as reader:
        with pytest.raises(zstar.ZstarError) as error:
            await reader.read("ref")
    for exc in (sync.value, error.value):
        assert exc.kind == zstar.ErrorKind.TRANSPORT
        assert isinstance(exc.__cause__, KeyError)
        assert exc.__cause__.args == ("blob",)


@async_test
async def test_readinto_releases_the_destination_buffer_on_failure(pointer):
    def missing(locator):
        raise FileNotFoundError(locator)

    buf = bytearray(3)
    with zstar.open(pointer, resolver=missing) as reader, reader.open("ref") as member:
        with pytest.raises(FileNotFoundError, match="blob") as failed:
            member.readinto(buf)
        assert failed.traceback
        buf.extend(b"x")
    async with zstar.aopen(pointer, resolver=missing) as reader, reader.open("ref") as member:
        with pytest.raises(FileNotFoundError, match="blob") as failed:
            await member.readinto(buf)
        assert failed.traceback
        buf.extend(b"y")


def test_custom_source_follows_its_snapshot_and_external_pins(pointer):
    events = []

    class Source:
        def __init__(self, data, tag):
            self.data = data
            self.size = len(data)
            self.tag = tag

        def read_range(self, offset, length):
            return self.data[offset : offset + length]

        def close(self):
            events.append(self.tag)

    def resolve(locator):
        assert locator == "blob"
        events.append("pin")
        return closing(Source(b"abcde", events.count("pin")))

    with zstar.open(closing(Source(pointer, "root")), resolver=resolve) as archive:
        member = archive.open("ref")
        scan = archive.entries()
        assert not events
        assert member.read(1) == b"b"
        assert member.read_range(1, 2) == b"cd"
        assert events == ["pin", "pin", 2]
        with zstar.open(io.BytesIO(), "w") as writer:
            writer.materialize_entry(archive, "ref")
        assert events == ["pin", "pin", 2, "pin", 3]
    with member:
        assert member.read() == b"cd"
    assert events[-1] == 1
    assert [item.path for item in scan] == ["ref"]
    member.close()
    archive.close()
    assert events == ["pin", "pin", 2, "pin", 3, 1, "root"]


def test_custom_source_failure_releases_input():
    done = threading.Event()
    source = SimpleNamespace(size=200, read_range=lambda i, n: bytes(n - 1), close=done.set)
    with pytest.raises(zstar.ZstarError, match="length"):
        zstar.open(closing(source))
    assert done.is_set()


@async_test
async def test_managed_sources_exit_in_their_opening_context(pointer):
    active = ContextVar("active")
    released = []

    @contextmanager
    def source(name, data):
        token = active.set(name)
        try:
            with io.BytesIO(data) as stream:
                yield stream
        finally:
            active.reset(token)
            released.append(name)

    @asynccontextmanager
    async def resolve(name):
        owner = asyncio.current_task()
        with source(name, b"abcde") as stream:
            yield stream
            assert asyncio.current_task() is owner

    async with zstar.aopen(source("root", pointer), resolver=resolve) as reader:
        member = await reader.open("ref")
        assert await member.read_range(0, 1) == b"b"
        assert released == ["blob"]
        assert await member.read() == b"bcd"
    assert released == ["blob"]
    await asyncio.create_task(member.close())
    assert released == ["blob", "blob", "root"]
    assert active.get(None) is None


@async_test
async def test_managed_source_entry_failure_and_cancelled_release(pointer):
    @asynccontextmanager
    async def missing():
        raise FileNotFoundError("missing archive")
        yield

    with pytest.raises(FileNotFoundError, match="missing archive"):
        await zstar.aopen(missing())

    releasing = BlockedIO()
    released = []

    @asynccontextmanager
    async def resolve(locator):
        owner = asyncio.current_task()
        try:
            yield io.BytesIO(b"abcde")
        finally:
            await releasing.wait()
            assert asyncio.current_task() is owner
            released.append(locator)

    async with zstar.aopen(pointer, resolver=resolve) as archive:
        await releasing.cancel_during(archive.read("ref"))
    assert released == ["blob"]


@async_test
async def test_nested_archives_bound_prefetch_to_the_member_read_limit(pointer):
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add("inner", pointer)
    limit = 128
    assert len(pointer) > limit
    options = zstar.ReaderOptions(limits=zstar.Limits(max_read_bytes=limit))
    with zstar.open(data, options=options) as outer, outer.open("inner") as member:
        with zstar.open(member, resolver=lambda _: b"abcde") as inner:
            assert inner.read("ref") == b"bcd"
        assert member.tell() == 0
    async with zstar.aopen(data, options=options) as outer, outer.open("inner") as member:
        async with zstar.aopen(member, resolver=lambda _: b"abcde") as inner:
            assert await inner.read("ref") == b"bcd"
        assert member.tell() == 0


@async_test
async def test_failed_source_validation_releases_handle_before_member_retry(pointer):
    closed = []

    @contextmanager
    def resolve(key):
        try:
            yield SimpleNamespace(
                size=5 if closed else -1, read_range=lambda i, n: b"abcde"[i : i + n]
            )
        finally:
            closed.append(key)

    @asynccontextmanager
    async def aresolve(key):
        with resolve(key) as source:
            yield source

    with zstar.open(pointer, resolver=resolve) as reader, reader.open("ref") as member:
        with pytest.raises(zstar.ZstarError, match="source size"):
            member.read()
        assert closed == ["blob"]
        assert member.read() == b"bcd"
    assert closed == ["blob", "blob"]
    closed.clear()
    async with zstar.aopen(pointer, resolver=aresolve) as reader, reader.open("ref") as member:
        with pytest.raises(zstar.ZstarError, match="source size"):
            await member.read()
        assert closed == ["blob"]
        assert await member.read() == b"bcd"
    assert closed == ["blob", "blob"]


@async_test
async def test_external_streams_and_range_sources_are_borrowed(pointer):
    class Ranges:
        size = 5

        def read_range(self, offset, length):
            return b"abcde"[offset : offset + length]

        def close(self):
            pytest.fail("a borrowed range source was closed")

    external = io.BytesIO(b"abcde")
    external.seek(4)
    for source in (external, Ranges()):
        with zstar.open(pointer, resolver=lambda _, src=source: src) as reader:
            assert reader.read("ref") == b"bcd"
        async with zstar.aopen(pointer, resolver=lambda _, src=source: src) as reader:
            assert await reader.read("ref") == b"bcd"
        assert not external.closed and external.tell() == 4


@async_test
async def test_managed_files_follow_the_last_member_and_close_on_failure(pointer):
    root = io.BytesIO(pointer)
    external = io.BytesIO(b"abcde")
    with zstar.open(closing(root), resolver=lambda _: closing(external)) as archive:
        member = archive.open("ref")
    with member:
        assert member.read(1) == b"b"
        assert not root.closed and not external.closed
    assert root.closed and external.closed

    root = io.BytesIO(pointer)
    external = io.BytesIO(b"abcde")
    async with zstar.aopen(closing(root), resolver=lambda _: closing(external)) as archive:
        member = await archive.open("ref")
    async with member:
        assert await member.read(1) == b"b"
        assert not root.closed and not external.closed
    assert root.closed and external.closed

    short = io.BytesIO(b"abc")
    with zstar.open(pointer, resolver=lambda _: closing(short)) as archive:
        with pytest.raises(zstar.ZstarError):
            archive.read("ref", 1)
        assert short.closed
    short = io.BytesIO(b"abc")
    async with zstar.aopen(pointer, resolver=lambda _: closing(short)) as archive:
        with pytest.raises(zstar.ZstarError):
            await archive.read("ref", 1)
        assert short.closed


@async_test
async def test_per_source_limits_cap_prefetch_and_reject_required_ranges_before_io(pointer):
    requests = []

    class Pinned:
        size = len(pointer)
        max_range_bytes = 128

        def read_range(self, start, length):
            requests.append(length)
            return pointer[start : start + length]

    with zstar.open(Pinned()) as reader:
        assert requests == [128]
        assert reader.get("ref").size == 3
    assert max(requests) == 128
    requests.clear()
    capped = Pinned()
    capped.max_range_bytes = 43
    with pytest.raises(zstar.ZstarError) as error, zstar.open(capped):
        pytest.fail("a 44-byte footer exceeds this source's limit")
    assert error.value.kind == zstar.ErrorKind.RESOURCE_LIMIT and not requests
    capped.max_range_bytes = -1
    with pytest.raises(ValueError, match="max_range_bytes"):
        zstar.open(capped)

    async def read(offset, length):
        requests.append(length)
        return b"abcde"[offset : offset + length]

    external = SimpleNamespace(size=5, read_range=read, max_range_bytes=2)
    async with zstar.aopen(pointer, resolver=lambda _: external) as reader:
        assert await reader.read("ref", 0, offset=3) == b""
        with pytest.raises(zstar.ZstarError) as error:
            await reader.read("ref", 3)
        assert error.value.kind == zstar.ErrorKind.RESOURCE_LIMIT and not requests
        assert await reader.read("ref", 2, offset=1) == b"cd"
        assert requests == [2]


@pytest.mark.parametrize(
    ("first", "page_size", "depth"), [("first", 1, None), ("first/file", 80, 1)]
)
@async_test
async def test_scans_do_not_read_ahead_to_the_next_page(first, page_size, depth):
    # The depth-limited scan skips the file at the end of the first page.
    out = io.BytesIO()
    with zstar.open(out, "w", options=zstar.WriterOptions(page_size=page_size)) as writer:
        writer.add(first, b"x")
        writer.add("second", b"y")
    data = out.getvalue()
    calls = []

    def read(offset, length):
        calls.append((offset, length))
        if len(calls) == 4:
            raise OSError("second page")
        return data[offset : offset + length]

    options = zstar.ReaderOptions(footer_prefetch_bytes=0)
    source = SimpleNamespace(size=len(data), read_range=read)
    with zstar.open(source, options=options) as reader:
        scan = reader.entries(max_depth=depth)
        assert len(calls) == 2
    assert next(scan).path == "first"
    assert len(calls) == 3
    with pytest.raises(OSError, match="second page"):
        next(scan)
    assert scan.closed

    calls.clear()
    async with zstar.aopen(source, options=options) as reader:
        scan = reader.entries(max_depth=depth)
        assert len(calls) == 2  # Footer and directory.
    assert (await anext(scan)).path == "first"
    assert len(calls) == 3
    with pytest.raises(OSError, match="second page"):
        await anext(scan)
    assert scan.closed


@async_test
async def test_seekable_methods_can_return_awaitables_without_async_def(pointer):
    loop = asyncio.get_running_loop()
    stream = io.BytesIO(pointer)
    stream.seek(7)

    class Wrapped:
        tell = stream.tell
        seek = stream.seek

        def read(self, n):
            async def read_chunk():
                assert asyncio.get_running_loop() is loop
                return stream.read(min(n, 65))

            return read_chunk()

    async with zstar.aopen(Wrapped(), resolver=lambda _: b"abcd") as reader:
        assert await reader.read("ref") == b"bcd"
    assert stream.tell() == 7


@async_test
async def test_custom_cursor_is_shared_between_blocking_and_async_handles(pointer):
    overlap = threading.Barrier(2, timeout=5)

    class ShortReads(io.BytesIO):
        fail = False
        pause = False

        def read(self, n):
            chunk = super().read(min(n, 19))
            if self.fail:
                raise OSError("read failed after moving the cursor")
            if self.pause:
                self.pause = False
                overlap.wait()
            return chunk

    def sync_lookup():
        # Start the blocking lookup midway through the async seek/read/restore.
        overlap.wait()
        return sync_reader.get("ref")

    stream = ShortReads(pointer)
    stream.seek(7)
    options = zstar.ReaderOptions(footer_prefetch_bytes=0, metadata_cache_bytes=0)
    with zstar.open(stream, options=options) as sync_reader:
        async with zstar.aopen(stream, options=options) as async_reader:
            stream.fail = True
            with pytest.raises(OSError, match="read failed"):
                sync_reader.get("ref")
            assert stream.tell() == 7
            with pytest.raises(OSError, match="read failed"):
                await async_reader.get("ref")
            assert stream.tell() == 7
            stream.fail = False
            stream.pause = True
            first, second = await asyncio.gather(
                async_reader.get("ref"), asyncio.to_thread(sync_lookup)
            )
            assert first == second and first.size == 3
    assert stream.tell() == 7 and not stream.closed


@async_test
async def test_locator_errors_have_the_same_cause_and_allow_retry():
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add("file", b"hello")

    def fail(extent):
        raise RuntimeError("locate failed")

    with zstar.open(data) as source, zstar.open(io.BytesIO(), "w") as writer:
        with pytest.raises(zstar.ZstarError) as sync_error:
            writer.reference_entry(source, "file", fail)
        writer.materialize_entry(source, "file")
    async with zstar.aopen(data) as source, zstar.aopen(io.BytesIO(), "w") as writer:
        with pytest.raises(zstar.ZstarError) as async_error:
            await writer.reference_entry(source, "file", fail)
        await writer.materialize_entry(source, "file")
    for error in (sync_error.value, async_error.value):
        assert error.kind == zstar.ErrorKind.TRANSPORT
        assert isinstance(error.__cause__, RuntimeError)
        assert str(error.__cause__) == "locate failed"


@async_test
async def test_archive_resolvers_and_borrowed_member_sources(pointer):
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add("blob", b"abcde")
    with zstar.open(data) as objects, zstar.open(pointer, resolver=objects) as archive:
        assert archive.read("ref") == b"bcd"
        with (
            objects.open("blob") as member,
            zstar.open(pointer, resolver=lambda _: member) as other,
        ):
            member.seek(4)
            assert other.read("ref") == b"bcd"
            assert member.tell() == 4
    async with zstar.aopen(data) as objects, zstar.aopen(pointer, resolver=objects) as reader:
        assert await reader.read("ref") == b"bcd"
        assert await objects.read("blob") == b"abcde"


@async_test
async def test_nested_archive_resolvers_release_ranges_and_owned_members(pointer):
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add_extents(
            Entry("pair"), [zstar.Extent.external("ref", offset=i, length=1) for i in (2, 0)]
        )

    opened = []

    def resolve(locator):
        assert locator == "blob"
        stream = io.BytesIO(b"abcde")
        opened.append(stream)
        return closing(stream)

    root = io.BytesIO(pointer)
    with (
        zstar.open(closing(root), resolver=resolve) as objects,
        zstar.open(data, resolver=objects) as reader,
    ):
        with reader.open("pair") as member:
            assert member.read(1) == b"d"
            assert member.read_range(0, 2) == b"db"
            assert len(opened) == 3 and all(stream.closed for stream in opened)
            objects.close()
            assert not root.closed
            assert member.read() == b"b"
        assert root.closed and opened[-1].closed

    opened.clear()
    root = io.BytesIO(pointer)
    async with (
        zstar.aopen(closing(root), resolver=resolve) as objects,
        zstar.aopen(data, resolver=objects) as reader,
    ):
        async with reader.open("pair") as member:
            assert await member.read(1) == b"d"
            assert await member.read_range(0, 2) == b"db"
            assert len(opened) == 3 and all(stream.closed for stream in opened)
            await objects.close()
            assert not root.closed
            assert await member.read() == b"b"
        assert root.closed and opened[-1].closed


@async_test
async def test_borrowed_member_source_preserves_line_buffer_and_position():
    suffix = bytes(1 << 20) + b"end"
    payload = b"first\nsecond\n" + suffix
    objects, refs = io.BytesIO(), io.BytesIO()
    with zstar.open(objects, "w") as writer:
        writer.add_extents(
            Entry("blob"), [zstar.Extent.external("raw", offset=0, length=len(payload))]
        )
    with zstar.open(refs, "w") as writer:
        writer.add_extents(
            Entry("ref"), [zstar.Extent.external("blob", offset=1, length=len(payload) - 1)]
        )

    requests = []

    def resolve(locator):
        requests.append(locator)
        return payload

    with zstar.open(objects, resolver=resolve) as source, source.open("blob") as member:
        assert member.readline() == b"first\n"
        with zstar.open(refs, resolver=lambda _: member) as reader, reader.open("ref") as ref:
            assert ref.read_range(0, ref.size) == payload[1:]
        assert member.tell() == 6
        assert member.readline() == b"second\n"
        assert member.read() == suffix
    assert requests == ["raw", "raw"]

    requests.clear()
    async with zstar.aopen(objects, resolver=resolve) as source, source.open("blob") as member:
        assert await member.readline() == b"first\n"
        async with (
            zstar.aopen(refs, resolver=lambda _: member) as reader,
            reader.open("ref") as ref,
        ):
            assert await ref.read_range(0, ref.size) == payload[1:]
        assert member.tell() == 6
        assert await member.readline() == b"second\n"
        assert await member.read() == suffix
    assert requests == ["raw", "raw"]


@async_test
async def test_member_callbacks_cannot_wait_on_their_own_cursor(pointer):
    later = []
    resume = asyncio.Event()

    async def next_byte():
        await resume.wait()
        return await member.read(1)

    async def read(offset, length):
        with pytest.raises(RuntimeError, match="reentrant"):
            await member.read_range(offset, length)
        if not later:
            later.append(asyncio.create_task(next_byte()))
        return b"abcde"[offset : offset + length]

    async def release():
        with pytest.raises(RuntimeError, match="reentrant"):
            await member.close()

    def resolve(locator):
        return aclosing(SimpleNamespace(size=5, read_range=read, aclose=release))

    async with (
        zstar.aopen(pointer, resolver=resolve) as reader,
        reader.open("ref") as member,
    ):
        assert await member.read(1) == b"b"
        resume.set()
        assert await later[0] == b"c"
        assert await member.read() == b"d"


@async_test
async def test_failed_external_cleanup_poisoning_preserves_previous_archive(tmp_path, pointer):
    path = tmp_path / "archive"
    path.write_bytes(b"previous")

    @contextmanager
    def resolve(key):
        with io.BytesIO(b"abcde") as stream:
            yield stream
        raise OSError("external cleanup")

    with zstar.open(pointer, resolver=resolve) as reader:
        writer = zstar.open(path, "w")
        with pytest.raises(OSError, match="external cleanup"):
            writer.materialize_entry(reader, "ref")
        assert writer.poisoned
        with pytest.raises(ValueError, match="poison"):
            writer.close()
    async with zstar.aopen(pointer, resolver=resolve) as reader:
        writer = await zstar.aopen(path, "w")
        with pytest.raises(OSError, match="external cleanup"):
            await writer.materialize_entry(reader, "ref")
        assert writer.poisoned
        with pytest.raises(ValueError, match="poison"):
            await writer.close()
    assert path.read_bytes() == b"previous"
    assert list(tmp_path.iterdir()) == [path]


def test_custom_destination_partial_writes_and_publication():
    events = []
    chunks = []

    def write(data):
        chunks.append(data[:7])
        return len(chunks[-1])

    def commit():
        events.append("publish")
        return "new-version"

    dest = zstar.destination(
        write,
        flush=lambda: events.append("flush"),
        publish=commit,
        abort=lambda: events.append("abort"),
        close=lambda: events.append("close"),
    )
    with zstar.open(dest, "w") as writer:
        writer.add("x", b"data")
        writer.finish()
        writer.finish()
        assert chunks and events == ["flush"] and writer.version_id is None
    writer.abort()
    writer.close()
    assert events == ["flush", "publish", "close"]
    assert writer.version_id == "new-version"
    with zstar.open(b"".join(chunks)) as reader:
        assert reader.read("x") == b"data"


def test_publication_failure_aborts_then_closes_once():
    events = []

    def fail():
        events.append("publish")
        raise PermissionError("publish")

    def discard():
        events.append("abort")
        raise OSError("abort")

    dest = zstar.destination(
        bytearray().extend, publish=fail, abort=discard, close=lambda: events.append("close")
    )
    writer = zstar.open(dest, "w")
    for terminal in (writer.close, writer.abort, writer.close):
        with pytest.raises(ExceptionGroup) as failure:
            terminal()
        assert [str(e) for e in failure.value.exceptions] == ["publish", "abort"]
    assert events == ["publish", "abort", "close"]


def test_sync_validation_and_callback_reentry():
    async def async_hook():
        pytest.fail("async hook was run in blocking mode")

    with pytest.raises(TypeError, match="aopen"):
        zstar.open(aclosing(SimpleNamespace(aclose=async_hook)))
    with pytest.raises(TypeError, match="aopen"):
        zstar.open(SimpleNamespace(size=10, read_range=async_hook))
    with pytest.raises(TypeError, match="aopen"):
        zstar.open(zstar.destination(bytearray().extend, close=async_hook), "w")
    with pytest.raises(TypeError):
        zstar.destination(None)
    with pytest.raises(TypeError, match="read_range"):
        zstar.open(SimpleNamespace(size=1, read_range=None))
    with pytest.raises(TypeError, match="size"):
        zstar.open(SimpleNamespace(read_range=lambda i, n: b""))
    with pytest.raises(ValueError, match="source size"):
        zstar.open(SimpleNamespace(size=-1, read_range=lambda i, n: b""))

    def nested():
        with pytest.raises(RuntimeError, match="reentrant"):
            writer.close()

    with zstar.open(
        zstar.destination(bytearray().extend, publish=nested, close=nested), "w"
    ) as writer:
        writer.add("x", b"data")


@async_test
async def test_async_custom_io_uses_the_owner_loop_and_bounded_workers(pointer):
    loop = asyncio.get_running_loop()
    events = []
    chunks = []

    def write(data):
        assert threading.get_ident() != owner
        chunks.append(data)

    async def publish():
        assert asyncio.get_running_loop() is loop
        events.append("publish")
        return "v1"

    async def close():
        assert asyncio.get_running_loop() is loop
        events.append("close")

    owner = threading.get_ident()
    async with (
        zstar.aopen(pointer, resolver=lambda _: b"abcde") as reader,
        zstar.aopen(zstar.destination(write, publish=publish, close=close), "w") as writer,
    ):
        await writer.materialize_entry(reader, "ref")
    assert writer.version_id == "v1" and events == ["publish", "close"]
    data = b"".join(chunks)

    async def ranges(i, n):
        assert asyncio.get_running_loop() is loop
        return data[i : i + n]

    source = SimpleNamespace(size=len(data), read_range=ranges, aclose=close)
    async with zstar.aopen(aclosing(source)) as archive:
        member = await archive.open("ref")
    assert events == ["publish", "close"]
    async with member:
        assert await member.read() == b"bcd"
    assert events == ["publish", "close", "close"]


@async_test
async def test_cancelled_open_drains_discovery_and_releases_owned_input(pointer):
    discovery = BlockedIO()
    events = []

    async def read(offset, length):
        await discovery.wait()
        events.append("read")
        return pointer[offset : offset + length]

    async def close():
        events.append("close")

    src = SimpleNamespace(size=len(pointer), read_range=read, aclose=close)
    await discovery.cancel_during(zstar.aopen(aclosing(src)))
    assert events == ["read", "close"]


@async_test
async def test_cancelled_external_read_drains_then_releases(pointer):
    external = BlockedIO()
    events = []

    async def read(i, n):
        await external.wait()
        events.append("read")
        return b"abcde"[i : i + n]

    @asynccontextmanager
    async def resolve(locator):
        try:
            yield SimpleNamespace(size=5, read_range=read)
        finally:
            events.append("close")

    async with zstar.aopen(pointer, resolver=resolve) as archive:
        await external.cancel_during(archive.read("ref", 1))
        assert events == ["read", "close"]
        assert await archive.read("ref") == b"bcd"
    assert events == ["read", "close", "read", "close"]


@async_test
async def test_cancelled_flush_discards_custom_output_before_returning():
    flushing = BlockedIO()
    events = []

    async def flush():
        await flushing.wait()
        events.append("flush")

    async def abort():
        events.append("abort")

    dest = zstar.destination(
        bytearray().extend,
        flush=flush,
        publish=lambda: events.append("publish"),
        abort=abort,
        close=lambda: events.append("close"),
    )
    writer = await zstar.aopen(dest, "w")
    await flushing.cancel_during(writer.close())
    assert events == ["flush", "abort", "close"]
    await asyncio.gather(writer.abort(), writer.close())
    assert events == ["flush", "abort", "close"]


@async_test
async def test_nested_async_writes_fail_promptly_while_independent_writers_work():
    calls = []

    async def check_nested(coro):
        task = asyncio.create_task(coro)
        done, _ = await asyncio.wait([task], timeout=5)
        assert done, "callback waited on its own writer"
        with pytest.raises(RuntimeError, match="reentrant"):
            task.result()
        calls.append(True)

    async def hook():
        await check_nested(writer.close())
        await check_nested(writer.abort())

    class Body(io.BytesIO):
        async def read(self, n):
            await check_nested(writer.add("nested", b""))
            await check_nested(writer.finish())
            async with zstar.aopen(io.BytesIO(), "w") as other:
                await other.add("other", b"data")
            return super().read(n)

    dest = zstar.destination(bytearray().extend, publish=hook, close=hook)
    async with zstar.aopen(dest, "w") as writer:
        await writer.add(Entry("ref", 1), Body(b"x"))
    assert len(calls) >= 8
