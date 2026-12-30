"""Stream one local file or directory tree into a writer."""

from __future__ import annotations

import io
import os
import stat
from collections.abc import Callable, Generator
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

from ._storage import StagedFile
from ._util import validate_path
from .types import Entry, MemberPath, _member_path
from .types import Path as LocalPath

if TYPE_CHECKING:
    from typing import TypedDict

    from ._io import AsyncOutput, Output

    class _FileMetadata(TypedDict, closed=True):
        mode: int
        uid: int
        gid: int
        mtime_ns: int


class OutputFiles:
    """Identify the writer's local destination, stage and aliases during an import."""

    def __init__(self, output: Output | AsyncOutput):
        self._paths: set[Path] = set()
        self._files: list[os.stat_result] = []
        stage = output.stage
        if isinstance(stage, StagedFile) and stage.is_local:
            self._paths = {Path(stage.path), Path(stage.temp)}
            # Publication replaces the directory entry, even if it is a link.
            with suppress(FileNotFoundError):
                self._files.append(os.lstat(stage.path))
        elif stage is not None:
            return
        # Wrapped files can expose a descriptor without inheriting from IOBase.
        # Calling fileno on an unnamed spool would force it onto disk.
        if getattr(output.stream, "name", None) is not None:
            fileno: Callable[[], int] | None = getattr(output.stream, "fileno", None)
            if callable(fileno):
                with suppress(io.UnsupportedOperation):
                    self._files.append(os.fstat(fileno()))

    def _matches(self, info: os.stat_result) -> bool:
        return any(os.path.samestat(info, file) for file in self._files)

    def excludes(self, path: Path, *, explicit: bool, info: os.stat_result | None = None) -> bool:
        if path not in self._paths:
            if not self._files:
                return False
            if info is None:
                # fsspec follows links. Check both the directory entry and the
                # file it opens. add_path supplies just the entry's lstat.
                info = path.lstat()
                if stat.S_ISLNK(info.st_mode) and not self._matches(info):
                    info = path.stat()
            if not self._matches(info):
                return False
        if explicit:
            raise ValueError("cannot add the output archive to itself")
        return True


def local_entries(
    path: LocalPath, arcname: MemberPath | None, output: Output | AsyncOutput
) -> Generator[tuple[Entry, BinaryIO | bytes | None], None, None]:
    """Keep at most one file open and stream bodies larger than a single buffer."""
    source = os.fsdecode(path)
    if not source:
        raise FileNotFoundError(source)
    root = Path(source)
    # Resolve the parent, preserving the last component even for a dangling link.
    if root.name in ("", ".."):
        root = root.resolve(strict=True)
    else:
        root = root.parent.resolve(strict=True) / root.name
    name = root.name if arcname is None else _member_path(arcname)
    if name or arcname is None:
        validate_path(name)

    outputs = OutputFiles(output)
    pending = [(root, name)]
    while pending:
        local, name = pending.pop()
        info = local.lstat()
        if outputs.excludes(local, explicit=local == root, info=info):
            continue
        metadata: _FileMetadata = {
            "mode": stat.S_IMODE(info.st_mode),
            "uid": info.st_uid,
            "gid": info.st_gid,
            "mtime_ns": info.st_mtime_ns,
        }
        if stat.S_ISDIR(info.st_mode):
            children = sorted(os.listdir(local), reverse=True)
            if name:
                yield Entry.directory(name, **metadata), None
            prefix = name + "/" if name else ""
            pending.extend((local / child, prefix + child) for child in children)
        elif not name:
            raise ValueError("only a directory can be added at the archive root")
        elif stat.S_ISLNK(info.st_mode):
            yield Entry.symlink(name, os.readlink(local), **metadata), None
        elif stat.S_ISREG(info.st_mode):
            entry = Entry(name, info.st_size, **metadata)
            with local.open("rb") as body:
                if not os.path.samestat(info, os.fstat(body.fileno())):
                    raise OSError(f"file changed while opening {local}")
                if info.st_size > io.DEFAULT_BUFFER_SIZE:
                    yield entry, body
                    continue
                # Avoid extra worker round trips for a small file and its EOF check.
                data = body.read(info.st_size + 1)
                if len(data) != info.st_size:
                    raise OSError(f"file size changed while reading {local}")
            yield entry, data
        else:
            raise ValueError(f"unsupported file type: {local}")
