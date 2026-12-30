"""Local imports and portable member names in the installed SDK."""

import io
import os
import stat
from pathlib import Path, PureWindowsPath
from tempfile import NamedTemporaryFile

import pytest
import zstar
from zstar import Entry

from . import BlockedIO, async_test


@async_test
async def test_member_paths_use_archive_separators_and_preserve_strings():
    class TextPath:
        def __fspath__(self):
            return "docs/雪.txt"

    name = Path("docs") / "雪.txt"
    windows = PureWindowsPath(r"docs\雪.txt")
    literal = r"docs\雪.txt"
    output = io.BytesIO()
    with zstar.open(output, "w") as writer:
        for invalid in (Path(), Path("../outside"), PureWindowsPath("C:file"), Path.cwd()):
            with pytest.raises(
                ValueError, match=r"invalid member path|archive paths must be relative"
            ):
                writer.add(invalid, b"")
        with pytest.raises(TypeError):
            writer.add(b"docs/file", b"")
        with pytest.raises(ValueError, match="invalid member path"):
            writer.flush_entry(Path("../file"))
        with pytest.raises(FileNotFoundError):
            writer.flush_entry(name)
        writer.add(windows, b"one")
        extents = writer.flush_entry(TextPath())
        writer.add(literal, b"two")
        writer.add(Entry.symlink("link", literal))

    copy = io.BytesIO()
    async with zstar.aopen(output) as reader, zstar.aopen(copy, "w") as writer:
        assert [e.path async for e in reader.entries(name.parent)] == ["docs/雪.txt"]
        assert (await reader.get(windows)).extents == extents
        assert (await reader.get(Path("link"))).target == literal
        async with reader.open(name) as member:
            assert member.name == "docs/雪.txt"
        await writer.add(name, await reader.read(windows, 3))
        assert await writer.flush_entry(windows) == extents
        await writer.add(literal, await reader.read(literal))

    with zstar.open(copy) as reader, reader.open(windows) as member:
        reader.verify()
        assert list(reader.entries(Path())) == list(reader)
        assert list(reader.entries(name.parent)) == [reader.get(name)]
        assert member.name == "docs/雪.txt"
        assert reader.read(TextPath()) == b"one"
        assert reader.read(literal, 2, offset=1) == b"wo"


@async_test
async def test_add_path_streams_trees_and_preserves_metadata(tmp_path):
    root = tmp_path / "source"
    (root / "empty").mkdir(parents=True)
    local = root / "data"
    payload = b"payload\n" * 150_000
    local.write_bytes(payload)
    local.chmod(0o640)
    modified = 1_699_000_000_123_456_789
    os.utime(local, ns=(modified, modified))
    info = local.stat()
    renamed = PureWindowsPath(r"雪\files\renamed")
    sync, asynchronous = io.BytesIO(), io.BytesIO()
    with zstar.open(sync, "w") as writer:
        writer.add_path(root)
        writer.add_path(local, arcname=renamed)
        writer.add_path(local, "雪/files/other")
    async with zstar.aopen(asynchronous, "w") as writer:
        await writer.add_path(str(root))
        await writer.add_path(local, renamed)
        await writer.add_path(local, arcname=Path("雪/files/other"))
    assert sync.getvalue() == asynchronous.getvalue()
    with zstar.open(sync) as reader:
        reader.verify()
        assert reader.read("source/data") == reader.read(renamed) == payload
        assert reader.read("雪/files/other") == payload
        assert reader.get("source/empty").kind == "directory"
        assert reader.get("雪/files").mode == 0o755
        entry = reader.get(renamed)
        assert entry.mode == stat.S_IMODE(info.st_mode)
        assert (entry.uid, entry.gid) == (info.st_uid, info.st_gid)
        assert entry.mtime_ns == info.st_mtime_ns


def test_add_path_omits_destination_and_staging_files(tmp_path):
    archive = tmp_path / "archive"
    archive.write_bytes(b"old")
    (tmp_path / "file").write_bytes(b"payload")
    with zstar.open(archive, "w") as writer:
        with pytest.raises(ValueError, match="itself"):
            writer.add_path(archive)
        writer.add_path(tmp_path, arcname=Path())
    with zstar.open(archive) as reader:
        assert [e.path for e in reader] == ["file"]
    with NamedTemporaryFile(dir=tmp_path) as out:
        with zstar.open(out, "w") as writer:
            writer.add_path(tmp_path, arcname="")
        with zstar.open(out) as reader:
            assert [e.path for e in reader] == ["archive", "file"]


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlinks and special files")
def test_add_path_keeps_links_and_rejects_special_files(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    (root / "loop").symlink_to("..", target_is_directory=True)
    link = root / "broken"
    link.symlink_to("../missing")
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    out = io.BytesIO()
    with zstar.open(out, "w") as writer:
        with pytest.raises(ValueError, match="unsupported"):
            writer.add_path(fifo)
        writer.add_path(link)
        writer.add_path(root)
    with zstar.open(out) as reader:
        reader.verify()
        assert reader.get("source/loop").target == ".."
        assert reader.get("source/broken").target == reader.get("broken").target == "../missing"


def test_add_path_preflight_and_partial_import_failure(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    local = root / "file"
    local.write_bytes(b"data")
    out = io.BytesIO()
    options = zstar.WriterOptions(limits=zstar.Limits(max_entries=1))
    with zstar.open(out, "w", options=options) as writer:
        with pytest.raises(FileNotFoundError):
            writer.add_path(root / "missing")
        with pytest.raises(ValueError, match="invalid archive path"):
            writer.add_path(local, "../file")
        with pytest.raises(zstar.ZstarError) as problem:
            writer.add_path(local, "dir/file")
        assert problem.value.kind == zstar.ErrorKind.RESOURCE_LIMIT
        writer.add_path(local)
    with zstar.open(out) as reader:
        assert reader.read("file") == b"data"

    archive = tmp_path / "archive"
    archive.write_bytes(b"old")
    writer = zstar.open(archive, "w")
    writer.add(Entry("source/file"))
    with pytest.raises(FileExistsError):
        writer.add_path(root)
    assert writer.poisoned
    with pytest.raises(ValueError, match="poison"):
        writer.close()
    assert archive.read_bytes() == b"old"


@async_test
async def test_cancelled_add_path_closes_the_current_file(tmp_path, monkeypatch):
    (tmp_path / "a").write_bytes(bytes(io.DEFAULT_BUFFER_SIZE + 1))
    (tmp_path / "b").write_bytes(b"next")
    opened = []
    original = Path.open

    def track(self, *args, **kwargs):
        handle = original(self, *args, **kwargs)
        opened.append(handle)
        return handle

    blocked = BlockedIO()

    async def write(chunk):
        await blocked.wait()
        return len(chunk)

    options = zstar.WriterOptions(frame_size=io.DEFAULT_BUFFER_SIZE)
    writer = await zstar.aopen(zstar.destination(write), "w", options=options)
    monkeypatch.setattr(Path, "open", track)
    await blocked.cancel_during(writer.add_path(tmp_path, arcname=""))
    assert writer.closed and len(opened) == 1 and opened[0].closed
