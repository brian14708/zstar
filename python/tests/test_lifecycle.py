"""Retryable preflight, ownership, publication, and cancellation."""

import asyncio
import gc
import gzip
import io
import os
import threading
import weakref
from pathlib import Path

import pytest
import zstar
from zstar import Entry, Limits, WriterOptions

from . import async_test


def test_invalid_arguments_before_acquisition(tmp_path, monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail("target acquired before validation")

    monkeypatch.setattr("tempfile.NamedTemporaryFile", fail)
    with pytest.raises(TypeError):
        zstar.open(tmp_path / "archive", "w", options=zstar.ReaderOptions())
    with pytest.raises(zstar.ZstarError, match="budget"):
        zstar.open(
            tmp_path / "archive", "w", options=WriterOptions(limits=Limits(max_frame_bytes=10))
        )
    with pytest.raises(TypeError):
        zstar.open(io.StringIO(), "w")
    with pytest.raises(TypeError):
        zstar.AsyncWriter(WriterOptions())
    with pytest.raises(TypeError, match="aopen"):
        zstar.AsyncWriter(io.BytesIO(), WriterOptions())
    assert list(tmp_path.iterdir()) == []


@async_test
async def test_local_replacement_respects_directory_traversal(tmp_path):
    existing = tmp_path / "existing"
    existing.write_bytes(b"previous")
    spellings = [str(existing) + os.sep]
    # Windows normalizes ".." before consulting the filesystem.
    if os.name == "posix":
        parents = (tmp_path / "missing", existing)
        spellings.extend(str(parent / ".." / existing.name) for parent in parents)
    for spelling in spellings:
        with pytest.raises(OSError, match=r"existing|missing"), zstar.open(spelling, "w"):
            pass
        with pytest.raises(OSError, match=r"existing|missing"):
            async with zstar.aopen(spelling, "w"):
                pass
        assert existing.read_bytes() == b"previous"
        assert list(tmp_path.iterdir()) == [existing]


@async_test
@pytest.mark.skipif(os.name != "posix", reason="POSIX symlink traversal")
async def test_local_replacement_traverses_symlink_before_dotdot(tmp_path):
    unrelated = tmp_path / "file"
    unrelated.write_bytes(b"untouched")
    directory = tmp_path / "parent" / "child"
    directory.mkdir(parents=True)
    link = tmp_path / "link"
    try:
        link.symlink_to(directory, target_is_directory=True)
    except OSError:
        pytest.skip("directory symlinks unavailable")
    path = link / ".." / unrelated.name
    intended = directory.parent / unrelated.name
    with zstar.open(path, "w") as writer:
        writer.add("f", b"first")
    async with zstar.aopen(path, "w") as writer:
        await writer.add("f", b"second")
        with zstar.open(intended) as reader:
            assert reader.read("f") == b"first"
    with zstar.open(intended) as reader:
        assert reader.read("f") == b"second"
    assert unrelated.read_bytes() == b"untouched"
    assert not list(tmp_path.rglob(".zstar-*"))


def test_blocking_callbacks_checked_before_emission():
    class AsyncIO:
        async def write(self, data):
            return len(data)

        async def read(self, n):
            return b""

        async def __call__(self, locator):
            return b""

    with pytest.raises(TypeError, match="aopen"):
        zstar.open(AsyncIO(), "w")
    with pytest.raises(TypeError, match="aopen"):
        zstar.open(b"", resolver=AsyncIO())
    stream = io.BytesIO()
    with zstar.open(stream, "w") as writer:
        for body in (AsyncIO(), io.StringIO("a"), object()):
            with pytest.raises(TypeError):
                writer.add(Entry("f", 1), body)
            assert not writer.poisoned
        writer.add("f", b"a")
    with zstar.open(stream) as reader:
        assert reader.read("f") == b"a"


@async_test
async def test_closed_writers_release_borrowed_streams():
    first, second = io.BytesIO(), io.BytesIO()
    refs = [weakref.ref(first), weakref.ref(second)]
    with zstar.open(first, "w") as sync_writer:
        sync_writer.add("x", b"ok")
    async with zstar.aopen(second, "w") as async_writer:
        with pytest.raises(TypeError):
            await async_writer.add(Entry("x", 2), io.StringIO("ok"))
        await async_writer.add("x", b"ok")
    assert not first.closed and not second.closed
    del first, second
    gc.collect()
    assert all(ref() is None for ref in refs)
    assert sync_writer.closed and async_writer.closed


def test_local_finalize_preflight_and_publication(tmp_path: Path):
    path = tmp_path / "space here.zst"
    path.write_bytes(b"previous")
    with zstar.open(path.as_uri(), "w") as writer:
        writer.add(Entry("late/file", 3), b"foo")
        with pytest.raises(ValueError, match="missing directory"):
            writer.finish()
        assert not writer.poisoned
        assert path.read_bytes() == b"previous"
        writer.add(Entry.directory("late", mode=0o700))
        with pytest.raises(FileExistsError):
            writer.add("late/file", b"bad")
        with pytest.raises(ValueError, match="sparse data range"):
            writer.add(Entry("s", 3), bytes(5), ranges=[(0, 5)])
        with pytest.raises(ValueError, match="body length"):
            writer.add(Entry("a", 8), b"short")
        with pytest.raises(NotADirectoryError):
            writer.add("late/file/missing", b"bad")
        for invalid in ("x//file", "x/..", "./x", "/x", "x/", "x\0"):
            with pytest.raises(ValueError, match="invalid member path"):
                writer.add(invalid, b"bad")
        assert not writer.poisoned
        writer.add("late/ok", b"ok")
        writer.finish()
        writer.finish()
        with pytest.raises(ValueError, match="already finalized"):
            writer.add("after", b"")
        assert writer.finished and not writer.closed
        assert path.read_bytes() == b"previous"
    writer.close()
    writer.abort()
    assert writer.closed
    assert list(tmp_path.iterdir()) == [path]
    with zstar.open(path) as archive:
        assert archive.get("late").mode == 0o700
        assert archive.read("late/file") == b"foo"
        assert archive.read("late/ok") == b"ok"
        assert archive.get("x") is None


@pytest.mark.parametrize("finish", [True, False])
def test_exceptional_context_preserves_previous(tmp_path, finish):
    path = tmp_path / "archive"
    path.write_bytes(b"previous")
    with (  # noqa: PT012 - abort before or after finish
        pytest.raises(RuntimeError, match="user"),
        zstar.open(path, "w") as writer,
    ):
        writer.add("a", b"test")
        if finish:
            writer.finish()
        raise RuntimeError("user")
    writer.abort()
    writer.close()
    assert path.read_bytes() == b"previous"
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("body", [b"too long", b"hi"])
def test_bad_stream_size_poisons_and_discards(tmp_path, body):
    path = tmp_path / "archive"
    path.write_bytes(b"previous")
    writer = zstar.open(path, "w")
    wrong = io.BytesIO(body)
    with pytest.raises((EOFError, ValueError)):
        writer.add(Entry("x", 3), wrong)
    assert writer.poisoned
    assert not wrong.closed
    with pytest.raises(ValueError, match="poison"):
        writer.add("a", b"test")
    with pytest.raises(ValueError, match="poison"):
        writer.close()
    with pytest.raises(ValueError, match="poison"):
        writer.abort()
    assert list(tmp_path.iterdir()) == [path]
    assert path.read_bytes() == b"previous"


def test_borrowed_output_is_incremental_and_handles_short_writes():
    class Partial(io.BytesIO):
        offered = 0

        def write(self, data):
            self.offered += len(data)
            return super().write(data[:13])

    data = os.urandom(256 << 10)
    output = Partial()
    with zstar.open(output, "w") as writer:
        writer.add("data", data)
        assert output.tell() > 0
    assert not output.closed
    # A retry must not keep copying the entire unconsumed frame into Python.
    assert output.offered <= 4 * output.tell()
    with zstar.open(output) as archive:
        assert archive.read("data") == data

    class Failing(Partial):
        def write(self, data):
            if self.tell() >= 100:
                raise OSError("disk full")
            return super().write(data)

    failed = Failing()
    with pytest.raises(OSError, match="disk full"), zstar.open(failed, "w") as writer:
        writer.add("data", data)
    assert writer.poisoned and writer.closed
    assert not failed.closed and failed.tell() >= 100

    class Stalled:
        def write(self, data):
            return 0

    with pytest.raises(OSError, match="write"), zstar.open(Stalled(), "w") as writer:
        writer.add("data", b"small")


def test_fresh_outputs_need_no_truncation():
    output = io.BytesIO()
    with (
        gzip.GzipFile(fileobj=output, mode="wb") as compressed,
        io.BufferedWriter(compressed) as buffered,
        zstar.open(buffered, "w") as writer,
    ):
        writer.add("file", b"data")
    with zstar.open(gzip.decompress(output.getvalue())) as archive:
        assert archive.read("file") == b"data"
    with open(os.devnull, "wb") as sink, zstar.open(sink, "w") as writer:
        writer.add("file", b"data")


@async_test
async def test_borrowed_output_reset_failure_aborts_before_writing():
    class Sink(io.BytesIO):
        async def truncate(self, size):
            raise OSError("failed truncate")

    with Sink(b"previous") as sink:
        with pytest.raises(TypeError, match="aopen"):
            zstar.open(sink, "w")
        writer = await zstar.aopen(sink, "w")
        with pytest.raises(OSError, match="failed truncate"):
            await writer.close()
        assert writer.poisoned and writer.closed
        assert sink.getvalue() == b"previous"


@async_test
async def test_async_short_write_retries_adapt_to_the_output():
    data = os.urandom(128 << 10)
    out = io.BytesIO()
    offered = 0

    async def write(chunk):
        nonlocal offered
        offered += len(chunk)
        return out.write(chunk[:1024])

    async with zstar.aopen(zstar.destination(write), "w") as writer:
        await writer.add("data", data)
    assert offered <= 4 * out.tell()
    with zstar.open(out) as reader:
        assert reader.read("data") == data


def test_preserve_callback_cause():
    class ErrorBody:
        def read(self, size):
            raise LookupError("body failed")

    with pytest.raises(zstar.ZstarError) as failure, zstar.open(io.BytesIO(), "w") as writer:
        writer.add(Entry("x", 1), ErrorBody())
    assert isinstance(failure.value.__cause__, LookupError)
    assert failure.value.kind == zstar.ErrorKind.TRANSPORT


def test_failed_publication_and_cleanup_replayed(tmp_path, monkeypatch):
    path = tmp_path / "archive"
    path.write_bytes(b"previous")
    writer = zstar.open(path, "w")
    writer.add("x", b"data")
    calls = []

    def fail_replace(src, dst):
        calls.append("replace")
        raise PermissionError("publish")

    def fail_remove(src):
        calls.append("unlink")
        raise OSError("cleanup")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", fail_replace)
        patch.setattr(os, "unlink", fail_remove)
        for action in (writer.close, writer.close, writer.abort):
            with pytest.raises(ExceptionGroup) as problem:
                action()
            assert [str(e) for e in problem.value.exceptions] == ["publish", "cleanup"]
    assert calls == ["replace", "unlink"]
    assert path.read_bytes() == b"previous"


def test_memory_staging_and_pin():
    fsspec = pytest.importorskip("fsspec")
    path = "memory://sdk-replacement/archive"
    fs = fsspec.filesystem("memory")
    with zstar.open(path, "w") as writer:
        writer.add("x", b"original")
    with zstar.open(path) as original:
        with zstar.open(path, "w") as writer:
            writer.add("x", b"replacement")
            writer.finish()
            with zstar.open(path) as still_old:
                assert still_old.read("x") == b"original"
        assert original.read("x") == b"original"
    with zstar.open(path) as replacement:
        assert replacement.read("x") == b"replacement"
    old = fs.cat_file(path)
    with pytest.raises(ValueError, match="missing directory"), zstar.open(path, "w") as writer:
        writer.add(Entry("missing/x", 0), b"")
    assert fs.find("sdk-replacement") == ["/sdk-replacement/archive"]
    assert fs.cat_file(path) == old


@async_test
async def test_write_cancellation_drains_and_aborts(tmp_path):
    path = tmp_path / "archive"
    path.write_bytes(b"previous")
    entered = asyncio.Event()
    resume = asyncio.Event()
    done = asyncio.Event()

    class Body:
        async def read(self, n):
            if done.is_set():
                return b""
            entered.set()
            await resume.wait()
            done.set()
            return b"x"

    writer = await zstar.aopen(path, "w")
    task = asyncio.create_task(writer.add(Entry("x", 1), Body()))
    async with asyncio.timeout(10):
        await entered.wait()
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        close = asyncio.create_task(writer.close())
        resume.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert writer.closed and done.is_set()
        assert list(tmp_path.iterdir()) == [path]
        await close
        await writer.abort()
    assert path.read_bytes() == b"previous"


@async_test
@pytest.mark.parametrize("operation", ["flush", "close"])
async def test_close_cancellation_drains_worker_and_joins(tmp_path, monkeypatch, operation):
    path = tmp_path / "archive"
    path.write_bytes(b"previous")
    entered = threading.Event()
    resume = threading.Event()
    thread = threading.get_ident()
    writer = await zstar.aopen(path, "w")
    await writer.add("x", b"value")
    handle = writer._output.stream
    original = getattr(handle, operation)

    def blocked():
        assert threading.get_ident() != thread
        entered.set()
        assert resume.wait(timeout=10)
        original()

    monkeypatch.setattr(handle, operation, blocked)
    close = asyncio.create_task(writer.close())
    async with asyncio.timeout(10):
        assert await asyncio.to_thread(entered.wait, 5)
        close.cancel()
        again = asyncio.create_task(writer.close())
        abort = asyncio.create_task(writer.abort())
        await asyncio.sleep(0)
        assert not close.done()
        resume.set()
        with pytest.raises(asyncio.CancelledError):
            await close
        assert handle.closed
        assert list(tmp_path.iterdir()) == [path]
        await asyncio.gather(again, abort)
    assert path.read_bytes() == b"previous"


@async_test
async def test_foreign_loop_cannot_finalize_an_async_writer(tmp_path):
    path = tmp_path / "target"
    path.write_bytes(b"previous")

    async def wrong_loop():
        with pytest.raises(RuntimeError, match="opening loop"):
            async with writer:
                pytest.fail("entered on another event loop")
        with pytest.raises(RuntimeError, match="opening loop"):
            await writer.__aexit__(None, None, None)
        with pytest.raises(RuntimeError, match="opening loop"):
            await writer.abort()

    async with zstar.aopen(path, "w") as writer:
        await writer.add("one", b"1")
        await asyncio.to_thread(asyncio.run, wrong_loop())
        assert not writer.closed and path.read_bytes() == b"previous"
        await writer.add("two", b"2")
    with zstar.open(path) as reader:
        assert [entry.path for entry in reader] == ["one", "two"]


@async_test
async def test_async_preflight_and_repeated_publication_failure(tmp_path, monkeypatch):
    path = tmp_path / "archive"
    path.write_bytes(b"previous")
    writer = await zstar.aopen(path, "w")
    with pytest.raises(ValueError, match="invalid member path"):
        await writer.add("a//b", b"")
    await writer.add(Entry("a/b", 1), b"x")
    with pytest.raises(ValueError, match="missing directory"):
        await writer.finish()
    await writer.add(Entry.directory("a"))
    await writer.finish()
    attempts = []

    def fail(*args):
        attempts.append(True)
        raise PermissionError("publish")

    monkeypatch.setattr(os, "replace", fail)
    results = await asyncio.gather(writer.close(), writer.abort(), return_exceptions=True)
    for result in results:
        assert isinstance(result, PermissionError)
    with pytest.raises(PermissionError):
        await writer.close()
    assert attempts == [True]
    assert list(tmp_path.iterdir()) == [path]
    assert path.read_bytes() == b"previous"


@async_test
async def test_failed_flush_poisons_and_replays_without_closing_borrowed_sink():
    class Sink(io.BytesIO):
        flushes = 0

        def flush(self):
            self.flushes += 1
            raise OSError("failed flush")

    sink = Sink()
    writer = await zstar.aopen(sink, "w")
    await writer.add("member", b"test")
    for terminate in (writer.close, writer.abort, writer.close):
        with pytest.raises(OSError, match="failed flush"):
            await terminate()
        assert writer.closed and writer.poisoned
    assert sink.flushes == 1
    assert sink.getvalue() and not sink.closed
