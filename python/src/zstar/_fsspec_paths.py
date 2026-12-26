"""Plan bulk fsspec transfers before opening a local input or replacing a file."""

from __future__ import annotations

import os
from collections.abc import Mapping
from glob import has_magic
from pathlib import Path
from typing import cast

from fsspec.implementations.local import LocalFileSystem, make_path_posix, trailing_sep
from fsspec.utils import other_paths

from ._io import AsyncOutput
from ._local import OutputFiles

LocalPaths = str | os.PathLike[str] | list[str]


def _targets(
    paths: list[str], source: str | list[str], target: str | list[str], directory: bool
) -> list[str]:
    if isinstance(target, list):
        if len(paths) != len(target):
            raise ValueError("input and destination path counts differ")
        return target
    nested = isinstance(source, str) and (
        len(paths) == 1 if has_magic(source) else directory and not trailing_sep(source)
    )
    return other_paths(paths, target, exists=nested, flatten=isinstance(source, list))


def local_tree(
    local: str | list[str],
    target: str | list[str],
    directory: bool,
    recursive: bool,
    maxdepth: int | None,
    output: AsyncOutput,
) -> list[tuple[str, str, bool]]:
    """Expand local paths and omit the output and stage before choosing archive paths."""
    fs = LocalFileSystem()
    outputs = OutputFiles(output)
    if isinstance(local, list) and isinstance(target, list):
        paths = local
        for path in paths:
            outputs.excludes(Path(path), explicit=True)
    else:
        if isinstance(local, str):
            local = cast(str, make_path_posix(local))
        paths = fs.expand_path(local, recursive=recursive, maxdepth=maxdepth)
        if isinstance(local, str) and (not recursive or maxdepth is not None):
            paths = [p for p in paths if not (trailing_sep(p) or fs.isdir(p))]
        roots = {fs._strip_protocol(p) for p in ([local] if isinstance(local, str) else local)}
        paths = [p for p in paths if not outputs.excludes(Path(p), explicit=p in roots)]
        if not paths:
            return []
        if (
            recursive
            and maxdepth is not None
            and isinstance(local, str)
            and isinstance(target, str)
            and not has_magic(local)
            and fs.isdir(local)
        ):
            # A bounded put copies files relative to the source directory.
            # Include it for naming even when only a single file remains.
            names = other_paths([fs._strip_protocol(local), *paths], target)[1:]
            return [(p, name, False) for p, name in zip(paths, names, strict=True)]
    names = _targets(paths, local, target, directory)
    return [(p, name, fs.isdir(p)) for p, name in zip(paths, names, strict=True)]


def download_paths(
    paths: list[str],
    source: str | list[str],
    local: LocalPaths,
    kinds: Mapping[str, str],
) -> list[tuple[str, str, str]]:
    """Check containment and file/directory conflicts before starting any downloads."""
    if isinstance(local, list):
        targets = _targets(paths, source, local, False)
        base = None
    else:
        root = cast(str, make_path_posix(os.fspath(local)))
        # other_paths needs a leading slash to retain a top-level directory.
        targets = _targets(
            ["/" + name for name in paths], source, root, trailing_sep(root) or os.path.isdir(root)
        )
        base = Path(os.path.realpath(root))

    files: set[Path] = set()
    directories: set[Path] = set()
    plan = []
    for name, target in zip(paths, targets, strict=True):
        kind = kinds[name]
        if kind == "link":
            continue
        path = Path(target)
        # os.replace follows links in the parent, but replaces the final entry itself.
        key = Path(os.path.realpath(path.parent)) / path.name
        if base is not None and not Path(os.path.realpath(target)).is_relative_to(base):
            raise ValueError("download path outside the destination")
        if key in files or (kind == "file" and key in directories):
            raise ValueError(f"multiple downloads have the same destination: {target!r}")
        for parent in key.parents:
            if parent in directories:
                break
            if parent in files:
                raise ValueError(f"download destination is also a file: {str(parent)!r}")
            directories.add(parent)
        if kind == "directory":
            directories.add(key)
        else:
            files.add(key)
        plan.append((name, target, kind))
    return plan
