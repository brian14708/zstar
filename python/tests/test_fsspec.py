"""Installed fsspec registration, archive boundaries, and staged members."""

import asyncio
import gc
import io
import os
import pickle
import threading
from array import array
from contextlib import closing, nullcontext
from pathlib import Path, PureWindowsPath
from types import SimpleNamespace

import pytest
import zstar
from zstar import Entry

from . import BlockedIO, async_test

fsspec = pytest.importorskip("fsspec")
ZstarFileSystem = fsspec.get_filesystem_class("zstar")


@pytest.fixture(scope="module")
def archive_bytes() -> bytes:
    data = io.BytesIO()
    with zstar.open(data, "w", options=zstar.WriterOptions(page_size=1)) as writer:
        writer.add("docs/readme.txt", b"hello world!")
        writer.add("docs/sub/notes.txt", b"more")
        writer.add(Entry.symlink("latest", "docs/readme.txt"))
        writer.add(Entry.directory("empty"))
    return data.getvalue()


def test_session_identity_does_not_format_buffers_or_resolvers(monkeypatch, archive_bytes):
    class Opaque(bytes):
        def __repr__(self):
            pytest.fail("fsspec formatted the entire archive")

    class Resolver:
        def __repr__(self):
            pytest.fail("fsspec formatted the resolver")

        def __call__(self, locator):
            pytest.fail("a local member should not need a resolver")

    monkeypatch.setitem(fsspec.config.conf, "zstar", {"batch_size": 4})
    data = Opaque(archive_bytes)
    with (
        ZstarFileSystem(data, resolver=Resolver()) as positional,
        fsspec.filesystem("zstar", fo=data, batch_size=2) as keyword,
    ):
        assert positional.batch_size == 4 and keyword.batch_size == 2
        assert positional.cat_file("docs/readme.txt") == keyword.cat_file("docs/readme.txt")

    with ZstarFileSystem(fo=bytes(data)) as fs, pickle.loads(pickle.dumps(fs)) as other:
        assert fs != other
        assert fs.cat_file("docs/readme.txt") == other.cat_file("docs/readme.txt")


def test_external_resolver_accepts_an_async_opener_and_rejects_mappings(pointer):
    class Resolver:
        async def open(self, locator):
            assert locator == "blob"
            return b"abcde"

    with ZstarFileSystem(pointer, resolver=Resolver()) as fs:
        assert fs.info("ref")["external"]
        assert fs.cat_file("ref") == b"bcd"
    with pytest.raises(TypeError, match="resolver must be callable"):
        ZstarFileSystem(pointer, resolver={"blob": b"abcde"})


def test_indexed_lookups_and_cached_listing(monkeypatch, archive_bytes):
    calls = []
    entries = zstar.AsyncReader.entries

    def scan(reader, path="", *, max_depth=None):
        calls.append((path, max_depth))
        return entries(reader, path, max_depth=max_depth)

    monkeypatch.setattr(zstar.AsyncReader, "entries", scan)
    assert ZstarFileSystem is zstar.fsspec.ZstarFileSystem
    with (
        fsspec.filesystem("zstar", fo=archive_bytes) as fs,
        fsspec.filesystem("zstar", fo=archive_bytes) as second,
    ):
        assert fs is not second
        assert fs.info("/")["type"] == "directory"
        assert fs.isdir("") and not fs.isfile("/")
        assert fs.exists("zstar:///docs/readme.txt/")
        assert not fs.exists("missing")
        assert fs.isfile("docs/readme.txt")
        assert fs.isdir("docs")
        assert not fs.isfile("latest")
        assert fs.info("latest")["type"] == "link"
        assert fs.info("latest")["target"] == "docs/readme.txt"
        with pytest.raises(io.UnsupportedOperation):
            fs.open("latest")
        with pytest.raises(IsADirectoryError):
            fs.cat_file("/")
        assert fs.ls("latest", detail=False) == ["latest"]
        assert fs.ls("docs/readme.txt") == [fs.info("docs/readme.txt")]
        assert not calls
        assert fs.ls("", detail=False) == ["docs", "empty", "latest"]
        assert calls == [("", 1)]
        assert fs.ls("/docs/", detail=False) == ["docs/readme.txt", "docs/sub"]
        assert fs.ls("empty") == []
        assert calls == [("", 1), ("docs", 1), ("empty", 1)]
        calls.clear()
        assert fs.find("") == ["docs/readme.txt", "docs/sub/notes.txt", "latest"]
        assert fs.find("docs", maxdepth=1, withdirs=True) == [
            "docs",
            "docs/readme.txt",
            "docs/sub",
        ]
        assert fs.glob("**/*.txt") == ["docs/readme.txt", "docs/sub/notes.txt"]
        assert fs.glob("zstar://docs/*.txt") == ["docs/readme.txt"]
        assert fs.glob("docs/*/") == ["docs/sub"]
        assert calls == [("", None)]
        info = fs.info("docs/readme.txt")
        info["size"] = -1
        assert fs.info("docs/readme.txt")["size"] == 12
        for path in ["docs//file", "docs/../file", "./x", "x\0", "é" * 128]:
            with pytest.raises(ValueError, match="invalid archive path"):
                fs.exists(path)
        with pytest.raises(ValueError, match="invalid archive path"):
            fs.glob("docs//*.txt")
        with pytest.raises(io.UnsupportedOperation):
            fs.pipe_file("other", b"x")
    assert fs.closed
    with pytest.raises(ValueError, match="filesystem is closed"):
        fs.ls("")


def test_index_is_only_published_after_a_complete_scan(archive_bytes):
    class Source:
        size = len(archive_bytes)
        reads = 0
        fail_at = None

        def read_range(self, offset, length):
            self.reads += 1
            if self.reads == self.fail_at:
                raise OSError("scan failure")
            return archive_bytes[offset : offset + length]

    source = Source()
    options = zstar.ReaderOptions(footer_prefetch_bytes=0, metadata_cache_bytes=0)
    with ZstarFileSystem(source, options=options) as fs:
        source.fail_at = source.reads + 3
        with pytest.raises(OSError, match="scan failure"):
            fs.find("")
        assert fs.exists("latest")
        assert fs.find("") == ["docs/readme.txt", "docs/sub/notes.txt", "latest"]
        reads = source.reads
        assert fs.ls("", detail=False) == ["docs", "empty", "latest"]
        assert source.reads == reads


def test_python_slice_and_no_member_readahead(archive_bytes):
    options = zstar.ReaderOptions(limits=zstar.Limits(max_read_bytes=3))
    with ZstarFileSystem(archive_bytes, options=options) as fs:
        for start in (None, -100, -2, 0, 3, 12, 15):
            for end in (None, -100, -3, 0, 5, 10, 100):
                assert fs.cat_file("docs/readme.txt", start, end) == b"hello world!"[start:end]
        f = fs.open("docs/readme.txt", block_size=32 << 20, cache_type="readahead")
        assert f.read(1) == b"h"
        assert not hasattr(f, "cache")
        into = bytearray(4)
        assert f.readinto(into) == 4
        assert into == b"ello"
        assert f.seek(100) == 100
        assert f.read() == b""
        assert f.seek(-6, 2) == 6
    with f:
        assert f.read() == b"world!"


def test_filesystem_buffers_use_byte_lengths():
    data = array("H", [1, 2, 3, 4])
    output = io.BytesIO()
    with ZstarFileSystem(output, mode="w") as fs:
        fs.pipe_file("values", data)
        assert fs.info("values")["size"] == len(data.tobytes())
        with fs.open("copy", "wb") as member:
            assert member.write(data) == len(data.tobytes())
    with ZstarFileSystem(array("B", output.getvalue())) as fs:
        assert fs.cat_file("values") == fs.cat_file("copy") == data.tobytes()


def test_filesystem_member_paths(tmp_path):
    local = tmp_path / "input"
    local.write_bytes(b"data")
    name = PureWindowsPath(r"dir\member")
    other = Path("dir/other")
    output = io.BytesIO()
    with ZstarFileSystem(output, "w") as fs, fs.transaction:
        fs.put(local, name)
        fs.pipe(other, b"extra")
    with ZstarFileSystem(output) as fs:
        assert fs.ls(Path("/dir")) == fs.ls("dir")
        assert fs.ls(Path("/")) == fs.ls(Path())
        assert fs.expand_path(name) == ["dir/member"]
        assert fs.glob(name.parent / "*") == ["dir/member", "dir/other"]
        assert fs.cat([name, other]) == {"dir/member": b"data", "dir/other": b"extra"}
        assert fs.cat(other) == b"extra"
        with fs.open(name) as member:
            assert member.name == "dir/member"
        fs.get(name, tmp_path / "download")
    assert (tmp_path / "download").read_bytes() == b"data"


def test_positional_arguments_match_the_synchronous_fsspec_api(tmp_path):
    src = tmp_path / "src"
    (src / "inner").mkdir(parents=True)
    (src / "inner" / "deep").write_bytes(b"deep")
    (src / "top").write_bytes(b"top")
    single = fsspec.callbacks.Callback()
    tree = fsspec.callbacks.Callback()
    output = io.BytesIO()
    with ZstarFileSystem(output, "w") as fs:
        fs.put_file(src / "top", "single", single)
        fs.put(src, "copy/", True, tree, 1)
        assert single.size == single.value == 3
        assert tree.size == tree.value == 1
    with ZstarFileSystem(output) as fs:
        assert fs.find("") == ["copy/top", "single"]
        assert fs.find("copy", None, True, True) == {
            name: fs.info(name) for name in ("copy", "copy/top")
        }


def test_positional_open_options_preserve_text_and_binary_modes():
    output = io.BytesIO()
    with (
        ZstarFileSystem(output, "w") as fs,
        fs.open("text", "wt", 4096, {}, "gzip", encoding="utf-16", newline="\r\n") as member,
    ):
        member.write("café\n")
    with ZstarFileSystem(output) as fs:
        with fs.open("text", "rb", 4096, {}, "gzip") as binary:
            assert binary.read() == "café\r\n".encode("utf-16")
        with fs.open("text", "rt", 4096, {}, "gzip", encoding="utf-16") as text:
            assert text.read() == "café\n"


def test_local_chained_urls(tmp_path, archive_bytes):
    path = tmp_path / "test.tar.zst"
    path.write_bytes(archive_bytes)
    with fsspec.open(f"zstar://docs/readme.txt::{path.as_uri()}", "rt") as text:
        assert text.read() == "hello world!"
    with ZstarFileSystem(fo=f"local://{path}") as fs:
        assert fs.cat_file("docs/readme.txt") == b"hello world!"


@pytest.mark.parametrize("borrowed", [False, True])
def test_recursive_put_omits_output_and_stage(tmp_path, borrowed):
    target = tmp_path / "out.zst"
    target.write_bytes(b"old archive")
    (tmp_path / "one").write_bytes(b"one")
    (tmp_path / ".zstar-input").write_bytes(b"unrelated")
    callback = fsspec.callbacks.Callback()
    with (
        target.open("r+b") if borrowed else nullcontext(target) as output,
        ZstarFileSystem(output, "w") as fs,
    ):
        fs.put(f"{tmp_path}/", "", recursive=True, callback=callback)
        assert callback.size == callback.value == 2
        assert fs.find("") == [".zstar-input", "one"]
    with zstar.open(target) as reader:
        reader.verify()
        assert [entry.path for entry in reader] == [".zstar-input", "one"]
        assert reader.read("one") == b"one"


def test_put_rejects_explicit_output_but_allows_other_inputs(tmp_path):
    target = tmp_path / "out.zst"
    target.write_bytes(b"old archive")
    with ZstarFileSystem(target, "w") as fs:
        with pytest.raises(ValueError, match="itself"):
            fs.put_file(target, "direct")
        with pytest.raises(ValueError, match="itself"):
            fs.put(target, "recursive", recursive=True)
        with pytest.raises(ValueError, match="itself"):
            fs.put([str(target)], ["explicit"])
        fs.pipe("other", b"ok")
    with zstar.open(target) as reader:
        assert [entry.path for entry in reader] == ["other"]


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlinks and hard links")
def test_recursive_put_distinguishes_output_aliases_from_link_targets(tmp_path):
    source, alias = tmp_path / "source", tmp_path / "alias"
    source.mkdir()
    alias.symlink_to(source, target_is_directory=True)
    (source / "input").write_bytes(b"data")
    target = source / "archive"
    target.symlink_to("input")
    with ZstarFileSystem(target, "w") as fs:
        with pytest.raises(ValueError, match="itself"):
            fs.put_file(alias / "archive", "self")
        fs.put(f"{alias}/", "", recursive=True)
        assert fs.find("") == ["input"]
    assert not target.is_symlink()
    (source / "hard").hardlink_to(target)
    (source / "soft").symlink_to(target)
    with ZstarFileSystem(target, "w") as fs:
        fs.put(f"{alias}/", "", recursive=True)
        assert fs.find("") == ["input"]
    with zstar.open(target) as reader:
        assert reader.read("input") == b"data"


def test_memory_destination_does_not_hide_local_files(tmp_path):
    local = tmp_path / "doc"
    local.write_bytes(b"original")
    url = "memory://" + local.as_posix()
    with zstar.open(url, "w") as writer:
        writer.add_path(tmp_path, arcname="")
    with zstar.open(url) as reader:
        assert reader.read("doc") == b"original"
    with ZstarFileSystem(url, "w") as fs:
        fs.put(f"{tmp_path}/", "", recursive=True)
    with zstar.open(url) as reader:
        assert reader.read("doc") == b"original"


def test_one_shot_read_releases_owned_snapshot_without_cyclic_gc(archive_bytes):
    released = threading.Event()
    source = SimpleNamespace(
        size=len(archive_bytes),
        read_range=lambda i, n: archive_bytes[i : i + n],
        close=released.set,
    )
    enabled = gc.isenabled()
    gc.disable()
    try:
        with fsspec.open("zstar://docs/readme.txt", fo=closing(source)) as member:
            assert member.read() == b"hello world!"
            assert not released.is_set()
        assert released.wait(5)
    finally:
        if enabled:
            gc.enable()


@async_test
async def test_validate_before_acquiring_storage(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("created a filesystem before validation")

    monkeypatch.setattr(fsspec, "filesystem", unexpected)
    options = zstar.WriterOptions(limits=zstar.Limits(max_frame_bytes=10))
    for url in ("memory://bucket/file", "s3://bucket/file"):
        with pytest.raises(zstar.ZstarError, match="budget"):
            zstar.open(url, "w", options=options)
        with pytest.raises(zstar.ZstarError, match="budget"):
            await zstar.aopen(url, "w", options=options)
    with pytest.raises(io.UnsupportedOperation):
        zstar.open("https://example.invalid/archive", "w")
    with pytest.raises(io.UnsupportedOperation):
        await zstar.aopen("http://example.invalid/archive", "w")


def test_chained_write_and_read():
    url = "zstar://dir/file::memory://chained/archive"
    fs, path = fsspec.core.url_to_fs(url, zstar={"mode": "w"})
    with fs, fs.open(path, "wb") as member:
        member.write(b"content")
    with fsspec.open(url, "rb") as member:
        assert member.read() == b"content"


def test_chained_write_needs_archive_context_before_staging(tmp_path):
    path = tmp_path / "example.tar.zst"
    path.write_bytes(b"previous")
    url = f"zstar://dir/file::{path.as_uri()}"
    for auto_mkdir in (True, False):
        with (
            pytest.raises(io.UnsupportedOperation, match="url_to_fs"),
            fsspec.open(url, "wb", zstar={"mode": "w"}, auto_mkdir=auto_mkdir),
        ):
            pytest.fail("the chained write opened without an archive context")
    fs, name = fsspec.core.url_to_fs(url, zstar={"mode": "w"})
    with (  # noqa: PT012 - abort after a partial write
        pytest.raises(RuntimeError, match="user"),
        fs,
        fs.open(name, "wb") as member,
    ):
        member.write(b"partial")
        raise RuntimeError("user")
    assert path.read_bytes() == b"previous"
    assert list(tmp_path.iterdir()) == [path]


@async_test
async def test_async_filesystem_adapts_callbacks_and_scopes_members():
    data = bytearray()
    events = []

    async def publish():
        events.append("publish")
        return "v1"

    dest = zstar.destination(data.extend, publish=publish, close=lambda: events.append("close"))
    async with ZstarFileSystem(dest, mode="w", asynchronous=True) as fs:
        async with fs.open_async("dir/file", "wb") as member:
            await member.write(b"first\nsecond\n")
        assert (await fs._ls("dir", detail=False)) == ["dir/file"]
        assert events == []
    assert fs.version_id == "v1" and events == ["publish", "close"]
    src = SimpleNamespace(size=len(data), read_range=lambda i, n: bytes(data[i : i + n]))
    async with (
        ZstarFileSystem(src, asynchronous=True) as reader,
        reader.open_async("dir/file") as member,
    ):
        assert await member.readline() == b"first\n"
        assert await member.read() == b"second\n"
    with ZstarFileSystem(src) as reader, reader.open("dir/file") as member:
        assert list(member) == [b"first\n", b"second\n"]


def test_memory_write_session_and_borrowed_filesystem(tmp_path: Path):
    target = fsspec.filesystem("memory")
    path = "/zstar-writes/session"
    target.pipe_file(path, b"old")
    src = tmp_path / "source"
    (src / "sub").mkdir(parents=True)
    (src / "empty").mkdir()
    (src / "sub" / "input").write_bytes(b"input")
    with fsspec.filesystem("zstar", fo=path, fs=target, mode="w") as fs:
        fs.mkdir("a/b")
        fs.makedirs("a/b", exist_ok=True)
        with pytest.raises(FileExistsError):
            fs.mkdir("a")
        with pytest.raises(FileNotFoundError):
            fs.mkdir("not/here", create_parents=False)
        fs.pipe_file("a/b/f", b"x")
        with pytest.raises(FileExistsError):
            fs.pipe_file("a/b/f", b"duplicate")
        with pytest.raises(FileExistsError):
            fs.open("/a/b/f/", "wb")
        with pytest.raises(NotADirectoryError):
            fs.pipe_file("a/b/f/other", b"x")
        with fs.open("x/output", "wb") as output:
            assert not fs.exists("x/output")
            assert output.writable() and output.seekable() and not output.readable()
            with pytest.raises(io.UnsupportedOperation, match="not readable"):
                output.read(1)
            assert output.write(b"world") == 5
            assert output.tell() == 5
            output.seek(0)
            output.write(b"W")
            with pytest.raises(RuntimeError, match="writable"):
                fs.open("another", "wb")
        assert fs.info("x/output")["size"] == 5
        assert fs.ls("x", detail=False) == ["x/output"]
        assert fs.isdir("x")
        with pytest.raises(io.UnsupportedOperation):
            fs.cat_file("x/output")
        fs.put_file(src / "sub" / "input", "input")
        fs.put(src, "copy", recursive=True)
        assert fs.isdir("copy/empty")
        assert fs.find("copy") == ["copy/sub/input"]
        assert target.cat_file(path) == b"old"
    assert target.find("zstar-writes") == [path]
    with fsspec.open(f"zstar://x/output::memory://{path}", "rb") as member:
        assert member.read() == b"World"
    with fsspec.filesystem("zstar", fo=path, fs=target) as fs:
        assert fs.cat_file("input") == b"input"
        assert fs.cat_file("copy/sub/input") == b"input"
        assert fs.isdir("copy/empty")


def test_open_writable_aborts_publication(tmp_path: Path):
    path = tmp_path / "target"
    path.write_bytes(b"existing")
    fs = ZstarFileSystem(fo=path, mode="w")
    member = fs.open("pending", "wb")
    member.write(b"staged")
    with pytest.raises(RuntimeError, match="open writable"):
        fs.close()
    assert fs.closed
    member.close()
    assert path.read_bytes() == b"existing"
    assert list(tmp_path.iterdir()) == [path]


def test_failed_memory_publish(monkeypatch):
    memory = fsspec.filesystem("memory")
    path = "/zstar-failure/out"
    memory.pipe_file(path, b"old")

    def fail(*args):
        raise OSError("copy failed")

    monkeypatch.setattr(memory, "cp_file", fail)
    with (
        pytest.raises(OSError, match="copy failed"),
        ZstarFileSystem(fo=path, mode="w", fs=memory) as fs,
    ):
        fs.pipe("f", b"x")
    assert memory.cat_file(path) == b"old"
    assert memory.find("zstar-failure") == [path]


@async_test
async def test_foreign_loop_cannot_close_async_filesystem_or_member():
    output = io.BytesIO()

    async def wrong_loop():
        with pytest.raises(RuntimeError, match="opening loop"):
            await member.write(b"invalid")
        with pytest.raises(RuntimeError, match="opening loop"):
            await member.close()
        with pytest.raises(RuntimeError, match="opening loop"):
            await fs.aclose()

    async with (
        ZstarFileSystem(output, "w", asynchronous=True) as fs,
        fs.open_async("f", "wb") as member,
    ):
        await asyncio.to_thread(asyncio.run, wrong_loop())
        assert not fs.closed and not member.closed
        await member.write(b"valid")
    with zstar.open(output) as reader:
        assert reader.read("f") == b"valid"


@async_test
async def test_async_fs_and_spooled_file():
    buf = io.BytesIO()
    async with ZstarFileSystem(fo=buf, mode="w", asynchronous=True) as fs:
        await fs._mkdir("a")
        await fs._makedirs("a/b")
        await fs._pipe_file("other/file", b"hello")
        async with await fs.open_async("/a/b/f", "wb") as f:
            await f.write(bytes(8 << 20))
            assert not f._file._rolled
            await f.write(b"!")
            assert f._file._rolled
            assert f.seek(0) == 0
            await f.write(b"hi")
            assert not await fs._exists("a/b/f")
        assert await fs._isfile("a/b/f")
        assert await fs._isdir("other")
        assert await fs._ls("a/b", detail=False) == ["a/b/f"]
        assert (await fs._info("a/b/f"))["size"] == (8 << 20) + 1
    assert not buf.closed
    async with fsspec.filesystem("zstar", fo=buf, asynchronous=True) as fs:
        assert await fs._glob("**/f*") == ["a/b/f", "other/file"]
        assert await fs._cat_file("a/b/f", start=-1) == b"!"
        assert await fs._cat_file("other/file", -4, 100) == b"ello"
        async with await asyncio.create_task(fs.open_async(Path("a/b/f"))) as f:
            assert await f.read(2) == b"hi"
            assert f.tell() == 2
        assert await asyncio.gather(*(fs._exists("a") for _ in range(4))) == [True] * 4
    await fs.aclose()


@async_test
async def test_pipe_writes_a_mapping_in_a_transaction():
    output = io.BytesIO()
    async with ZstarFileSystem(output, "w", asynchronous=True) as fs:
        async with fs.transaction:
            files = {Path("a/file"): b"a", "b": bytearray(b"b")}
            assert await fs._pipe(files, batch_size=2, mode="create") == [None, None]
            assert await fs._find("") == []
        assert await fs._find("") == ["a/file", "b"]
    with zstar.open(output) as reader:
        assert reader.read("a/file") == b"a"
        assert reader.read("b") == b"b"


@async_test
async def test_cancelled_pipe_drains_writes_and_aborts_publication():
    blocked = BlockedIO()
    events = []

    async def write(data):
        await blocked.wait()

    output = zstar.destination(
        write, publish=lambda: events.append("publish"), abort=lambda: events.append("abort")
    )
    async with ZstarFileSystem(output, "w", asynchronous=True) as fs:
        await blocked.cancel_during(fs._pipe({"first": bytes(200_000), "later": b"data"}))
        assert fs.closed
    assert events == ["abort"]


@async_test
@pytest.mark.parametrize(
    "operation", ["write", "member_close", "recursive_put", "transaction_pipe", "commit"]
)
async def test_cancelled_mutations_drain_and_discard(tmp_path, monkeypatch, operation):
    target = tmp_path / "target"
    target.write_bytes(b"existing")
    entered = threading.Event()
    resume = threading.Event()
    done = threading.Event()

    def blocked(callback):
        def call(*args):
            entered.set()
            assert resume.wait(timeout=10)
            try:
                return callback(*args)
            finally:
                done.set()

        return call

    fs = ZstarFileSystem(fo=target, mode="w", asynchronous=True)
    member = None
    if operation == "commit":

        async def commit():
            async with fs.transaction:
                await fs._pipe_file("file", b"content")
                spool = fs._pending._data
                monkeypatch.setattr(spool, "read", blocked(spool.read))

        pending = commit()
    elif operation == "transaction_pipe":

        async def pipe():
            async with fs.transaction:
                spool = fs._pending._data
                monkeypatch.setattr(spool, "write", blocked(spool.write))
                await fs._pipe({"file": b"content", "later": b"more"})

        pending = pipe()
    elif operation == "recursive_put":
        source = tmp_path / "source"
        source.mkdir()
        for i in range(8):
            (source / f"file-{i}").write_bytes(b"data")
        add = zstar.AsyncWriter.add
        submitted = []

        async def add_blocked(writer, entry, body=None):
            if body is not None:
                submitted.append(entry.path)
                monkeypatch.setattr(body, "read", blocked(body.read))
            await add(writer, entry, body)

        monkeypatch.setattr(zstar.AsyncWriter, "add", add_blocked)
        pending = fs._put(source, "copy", recursive=True, batch_size=2)
    else:
        member = await fs.open_async("pending", "wb")
        if operation == "write":
            monkeypatch.setattr(member._file, "write", blocked(member._file.write))
            pending = member.write(b"data")
        else:
            await member.write(b"data")
            monkeypatch.setattr(member._file, "read", blocked(member._file.read))
            pending = member.close()
    task = asyncio.create_task(pending)
    async with asyncio.timeout(15):
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            drained = not task.done()
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert drained and done.is_set()
        assert fs.closed
        if member is not None:
            assert member.closed
        elif operation == "recursive_put":
            assert submitted == ["copy/file-0"]
        await asyncio.gather(fs.aclose(), fs._abort(), fs.aclose())
    assert target.read_bytes() == b"existing"
    assert not list(tmp_path.glob(".zstar-*"))


@pytest.mark.parametrize(
    ("mode", "codec"),
    [("wt", None), ("wb", "gzip"), ("wt", "gzip"), ("xt", "bz2"), ("wb", "xz")],
)
def test_wrapped_members_commit_only_on_success(tmp_path, mode, codec):
    path = tmp_path / "archive"
    payload = "hello 🌎\n"
    options = {"compression": codec}
    if "t" in mode:
        options.update(encoding="utf-8", newline="\n")
    data = payload if "t" in mode else payload.encode()
    with ZstarFileSystem(path, mode="w") as fs:
        with fs.open("member", mode, **options) as f:
            f.write(data)
        assert f.closed
        assert fs.isfile("member")
    before = path.read_bytes()
    with ZstarFileSystem(path) as fs, fs.open("member", "rb", compression=codec) as f:
        assert f.read() == payload.encode()
    with ZstarFileSystem(path, mode="w") as fs:
        with (  # noqa: PT012 - discard the buffered write
            pytest.raises(RuntimeError, match="discard"),
            fs.open("member", mode, **options) as f,
        ):
            f.write(data)
            raise RuntimeError("discard")
        assert f.closed and fs.closed
    assert path.read_bytes() == before
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize(("mode", "codec"), [("wb", None), ("wt", "gzip")])
def test_unclosed_member_cannot_be_published_by_garbage_collection(tmp_path, mode, codec):
    path = tmp_path / "archive"
    path.write_bytes(b"old")
    with (  # noqa: PT012 - collect the member before exit
        pytest.raises(RuntimeError, match="open writable"),
        ZstarFileSystem(path, mode="w") as fs,
    ):
        member = fs.open("partial", mode, compression=codec)
        member.write(b"x" if mode == "wb" else "x")
        del member
        gc.collect()
    assert path.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [path]


def test_failed_text_wrapper_closes_codec_without_committing(tmp_path):
    path = tmp_path / "archive"
    with ZstarFileSystem(path, mode="w") as fs:
        with pytest.raises(LookupError):
            fs.open("partial", "wt", encoding="missing-encoding", compression="gzip")
        assert fs.closed
    assert not list(tmp_path.iterdir())


def test_synchronous_transactions_stage_every_write_and_recover(tmp_path):
    target = tmp_path / "archive"
    local = tmp_path / "file"
    local.write_bytes(b"from disk")
    with ZstarFileSystem(target, mode="w") as fs:
        fs.pipe_file("existing", b"keep")
        with pytest.raises(io.UnsupportedOperation), fs.open("deferred", "wb", autocommit=False):
            pytest.fail("unscoped deferred writes must be rejected")
        with (  # noqa: PT012 - roll back several writes
            pytest.raises(RuntimeError, match="roll back"),
            fs.transaction,
        ):
            fs.mkdir("dir/nested")
            fs.pipe_file("dir/data", b"old")
            fs.put_file(local, "dir/sub/copy")
            with fs.open("dir/text", "wt", encoding="utf-8") as f:
                f.write("staged")
            assert fs.find("") == ["existing"]
            raise RuntimeError("roll back")
        assert fs.find("", withdirs=True) == ["existing"]
        with fs.transaction:
            with pytest.raises(RuntimeError, match="already active"), fs.transaction:
                pytest.fail("nested transaction")
            fs.mkdir("dir/empty")
            fs.pipe_file("dir/data", b"value")
            with pytest.raises(FileExistsError):
                fs.pipe_file("dir/data", b"duplicate")
            with pytest.raises(NotADirectoryError):
                fs.pipe_file("dir/data/child", b"duplicate")
            fs.put_file(local, "dir/copy")
            with fs.open("dir/text", "wt", encoding="utf-8") as f:
                f.write("hello")
            assert not fs.exists("dir")
        assert fs.isfile("dir/data") and fs.isdir("dir/empty")
        fs.start_transaction()
        fs.pipe_file("manual", b"yes")
        fs.end_transaction()
        assert not target.exists()
    with ZstarFileSystem(target) as fs:
        assert fs.cat("", recursive=True) == {
            "existing": b"keep",
            "dir/data": b"value",
            "dir/copy": b"from disk",
            "dir/text": b"hello",
            "manual": b"yes",
        }


def test_commit_failure_cannot_publish_a_partial_batch(tmp_path):
    path = tmp_path / "archive"
    path.write_bytes(b"existing")
    options = zstar.WriterOptions(limits=zstar.Limits(max_entries=1))
    with ZstarFileSystem(path, mode="w", options=options) as fs:
        with pytest.raises(zstar.ZstarError) as exc, fs.transaction:  # noqa: PT012 - fail on commit
            fs.pipe_file("first", b"first")
            fs.pipe_file("second", b"second")
        assert exc.value.kind == zstar.ErrorKind.RESOURCE_LIMIT
        assert fs.closed
    assert path.read_bytes() == b"existing"
    assert list(tmp_path.iterdir()) == [path]


@async_test
async def test_async_transaction_member_rollback_and_manual_discard(tmp_path):
    target = tmp_path / "archive"
    async with ZstarFileSystem(target, mode="w", asynchronous=True) as fs:
        with pytest.raises(RuntimeError, match="rolled back"):  # noqa: PT012 - abort after a write
            async with fs.transaction, fs.open_async("gone", "wb") as f:
                await f.write(b"aborted")
                raise RuntimeError("rolled back")
        assert f.closed and not fs.closed
        with pytest.raises(RuntimeError, match="open writable"):
            async with fs.transaction:
                f = await fs.open_async("pending", "wb")
        assert f.closed and not fs.closed
        async with fs.transaction:
            await fs._pipe_file("keep", b"content")
            async with fs.open_async("dir/file", "wb") as member:
                await member.write(b"more")
        assert await fs._find("") == ["dir/file", "keep"]
    with zstar.open(target) as reader:
        assert reader.read("keep") == b"content"
        assert reader.read("dir/file") == b"more"


@async_test
async def test_transaction_rollback_racing_member_close(tmp_path, monkeypatch):
    target = tmp_path / "archive"
    done = asyncio.Event()
    resume = asyncio.Event()
    async with ZstarFileSystem(target, mode="w", asynchronous=True) as fs, asyncio.timeout(10):
        original = fs._submit_member

        async def pause(*args):
            done.set()
            await resume.wait()
            await original(*args)

        monkeypatch.setattr(fs, "_submit_member", pause)
        with pytest.raises(RuntimeError, match="rollback"):  # noqa: PT012 - abort while closing
            async with fs.transaction:
                member = await fs.open_async("pending", "wb")
                closing = asyncio.create_task(member.close())
                await done.wait()
                raise RuntimeError("rollback")
        resume.set()
        with pytest.raises(ValueError, match="discarded"):
            await closing
        assert member.closed
        await fs._pipe_file("keep", b"ok")
    with zstar.open(target) as reader:
        assert [item.path for item in reader] == ["keep"]


@pytest.mark.parametrize("extra", [False, True])
def test_recursive_transfers_keep_the_root_at_maxdepth(tmp_path, extra):
    source = tmp_path / "input"
    (source / "docs" / "deeper").mkdir(parents=True)
    (source / "docs" / "a").write_bytes(b"one")
    (source / "docs" / "deeper" / "omit").write_bytes(b"omit")
    if extra:
        (source / "docs" / "b").write_bytes(b"two")

    data = io.BytesIO()
    with ZstarFileSystem(data, "w") as fs:
        fs.put(f"{source}/", "reports", recursive=True, maxdepth=2)
        assert fs.isfile("reports/docs/a")
        assert not fs.exists("reports/docs/deeper/omit")
    with ZstarFileSystem(data) as fs:
        dest = tmp_path / "out"
        dest.mkdir()
        (dest / "a").write_bytes(b"keep")
        fs.get("reports", dest, recursive=True, maxdepth=2)
        assert (dest / "a").read_bytes() == b"keep"
        assert (dest / "reports/docs/a").read_bytes() == b"one"
        fs.get("reports/docs/", tmp_path / "files", recursive=True, maxdepth=1)
        assert (tmp_path / "files/a").read_bytes() == b"one"


def test_get_maxdepth_never_flattens_a_single_file(tmp_path):
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add("docs/a", b"one")
    (tmp_path / "a").write_bytes(b"keep")
    with ZstarFileSystem(data) as fs:
        fs.get("", tmp_path, recursive=True, maxdepth=2)
    assert (tmp_path / "a").read_bytes() == b"keep"
    assert (tmp_path / "docs/a").read_bytes() == b"one"


def test_recursive_transfers_reuse_the_scoped_listing(tmp_path):
    data = io.BytesIO()
    with zstar.open(data, "w", options=zstar.WriterOptions(page_size=1)) as writer:
        writer.add(Entry.directory("root"))
        for i in range(8):
            writer.add(Entry.directory(f"root/{i}"))
    payload = data.getvalue()

    class Source:
        size = len(payload)
        reads = 0

        def read_range(self, offset, length):
            self.reads += 1
            return payload[offset : offset + length]

    source = Source()
    options = zstar.ReaderOptions(metadata_cache_bytes=0, footer_prefetch_bytes=0)
    with ZstarFileSystem(source, options=options) as fs:
        source.reads = 0
        assert len(fs.find("root", withdirs=True)) == 9
        listing = source.reads
        source.reads = 0
        fs.get("root/", tmp_path, recursive=True)
        assert (tmp_path / "7").is_dir()
        assert source.reads == listing
        source.reads = 0
        assert fs.cat("root", recursive=True) == {}
        assert source.reads == listing


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlinks")
def test_get_checks_the_directory_entries_it_replaces(tmp_path, archive_bytes):
    paths = ["docs/readme.txt", "docs/sub/notes.txt"]
    directory = tmp_path / "files"
    directory.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(directory, target_is_directory=True)
    a, b = directory / "a", directory / "b"
    a.symlink_to(b)
    b.write_bytes(b"old")
    with ZstarFileSystem(archive_bytes) as fs:
        with pytest.raises(ValueError, match="same destination"):
            fs.get(paths, [str(a), str(alias / "a")])
        assert a.is_symlink() and b.read_bytes() == b"old"
        fs.get(paths, [str(a), str(b)])
    assert not a.is_symlink()
    assert a.read_bytes() == b"hello world!"
    assert b.read_bytes() == b"more"


@pytest.mark.parametrize("reverse", [False, True])
def test_get_rejects_file_and_parent_conflicts_before_writing(tmp_path, archive_bytes, reverse):
    targets = [str(tmp_path / "file"), str(tmp_path / "file/sub/other")]
    if reverse:
        targets.reverse()
    (tmp_path / "file").write_bytes(b"keep")
    with ZstarFileSystem(archive_bytes) as fs, pytest.raises(ValueError, match="destination"):
        fs.get(["docs/readme.txt", "docs/sub/notes.txt"], targets, batch_size=1)
    assert (tmp_path / "file").read_bytes() == b"keep"


def test_get_rejects_colliding_destinations_before_writing(tmp_path):
    data = io.BytesIO()
    paths = ["a/same", "b/same"]
    with zstar.open(data, "w") as writer:
        writer.add(paths[0], b"first")
        writer.add(paths[1], b"second")
        writer.add(Entry.directory("c"))
        writer.add(Entry.symlink("c/same", "../a/same"))
        writer.add(Entry.directory("a/empty"))
        writer.add(Entry.directory("b/empty"))
    with ZstarFileSystem(data) as fs:
        with pytest.raises(ValueError, match="same destination"):
            fs.get(paths, tmp_path / "flat")
        with pytest.raises(ValueError, match="same destination"):
            fs.get(["c/same", *paths], tmp_path / "flat", recursive=True)
        assert not list(tmp_path.iterdir())

        existing = tmp_path / "output"
        existing.write_bytes(b"original")
        with pytest.raises(ValueError, match="same destination"):
            fs.get(paths, [str(existing), f"{tmp_path}/./output"], batch_size=1)
        assert existing.read_bytes() == b"original"

        other = tmp_path / "other"
        fs.get(paths, [str(existing), str(other)])
        assert existing.read_bytes() == b"first"
        assert other.read_bytes() == b"second"

        # Skipped symlinks and repeated directory creation cannot overwrite data.
        fs.get(["a/same", "c/same", "a/empty", "b/empty"], tmp_path / "flat", recursive=True)
        assert (tmp_path / "flat/same").read_bytes() == b"first"
        assert (tmp_path / "flat/empty").is_dir()


def test_download_cat_link_time_and_external_keys(archive_bytes, tmp_path):
    from datetime import UTC, datetime

    from fsspec.callbacks import Callback

    class Partial(io.BytesIO):
        def write(self, data):
            return super().write(data[:3])

    with ZstarFileSystem(archive_bytes) as fs:
        stream = Partial(b"prefix/" + bytes(12) + b"/tail")
        stream.seek(7)
        callback = Callback()
        fs.get_file("docs/readme.txt", outfile=stream, callback=callback)
        assert not stream.closed and stream.getvalue() == b"prefix/hello world!/tail"
        assert stream.tell() == 19
        assert callback.value == callback.size == 12
        assert fs.cat("", recursive=True) == {
            "docs/readme.txt": b"hello world!",
            "docs/sub/notes.txt": b"more",
        }
        fs.get("", tmp_path / "dest", recursive=True)
        assert (tmp_path / "dest/docs/sub/notes.txt").read_bytes() == b"more"
        assert (tmp_path / "dest/empty").is_dir()
        assert not (tmp_path / "dest/latest").exists()
        with pytest.raises(io.UnsupportedOperation):
            fs.get_file("latest", tmp_path / "link")
        fs.get(["docs/readme.txt", "docs/sub/notes.txt"], tmp_path / "flat")
        assert (tmp_path / "flat/readme.txt").read_bytes() == b"hello world!"
        assert (tmp_path / "flat/notes.txt").read_bytes() == b"more"
        assert fs.modified("docs") == datetime(1970, 1, 1, tzinfo=UTC)
        assert fs.readlink("latest") == "docs/readme.txt"
        with pytest.raises(ValueError, match="symlink"):
            fs.readlink("docs")
        assert fs.ukey("docs") == fs.ukey("/docs/")


def test_external_cache_keys_are_stable_within_one_session_without_resolving(pointer):
    with ZstarFileSystem(pointer) as fs:
        key = fs.ukey("ref")
        assert fs.ukey("/ref") == key
        assert fs.checksum("ref") == int(key, 16)
    with ZstarFileSystem(pointer) as other:
        assert other.ukey("ref") != key


@async_test
async def test_get_file_appends_at_the_borrowed_cursor_and_leaves_it_on_empty_reads():
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add("file", b"content")
        writer.add("empty", b"")
    stream = io.BytesIO()
    stream.write(b"prefix/")
    async with ZstarFileSystem(data, asynchronous=True) as fs:
        await fs._get_file("file", stream)
        assert stream.getvalue() == b"prefix/content"
        stream.seek(3)
        await fs._get_file("empty", stream)
        assert stream.tell() == 3 and stream.getvalue() == b"prefix/content"
    assert not stream.closed


@async_test
async def test_cancelled_download_drains_writes_and_removes_stage(archive_bytes, tmp_path):
    path = tmp_path / "out"
    path.write_bytes(b"old")
    blocked, resume = threading.Event(), threading.Event()

    class Progress(fsspec.callbacks.Callback):
        def relative_update(self, inc):
            blocked.set()
            assert resume.wait(10)

        def branched(self, *args, **kwargs):
            return self

    async with ZstarFileSystem(archive_bytes, asynchronous=True) as fs, asyncio.timeout(15):
        task = asyncio.create_task(fs._get("docs/readme.txt", path, callback=Progress()))
        try:
            assert await asyncio.to_thread(blocked.wait, 5)
            task.cancel()
            await asyncio.sleep(0)
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not fs.closed
    assert path.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [path]
