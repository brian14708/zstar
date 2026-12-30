"""Benchmark the installed SDK on the same fixtures as crates/zstar/benches/archive.rs."""

import argparse
import asyncio
import inspect
import platform
import statistics
import tempfile
from collections.abc import Callable
from functools import partial
from importlib.metadata import version
from io import BytesIO
from pathlib import Path
from time import perf_counter_ns

import zstar
from zstar.types import AsyncInput, Input

MEMBER = "tree/group-08/member-032"
FRAME = 64 << 10
BLOCK = 4096
OFFSET = FRAME - BLOCK // 2
OPTIONS = zstar.WriterOptions(frame_size=FRAME)


class Ranges:
    def __init__(self, data: bytes):
        self.size = len(data)
        self.data = data

    def read_range(self, offset: int, length: int) -> bytes:
        return self.data[offset : offset + length]


class AsyncRanges:
    def __init__(self, data: bytes):
        self.size = len(data)
        self.data = data

    async def read_range(self, offset: int, length: int) -> bytes:
        return self.data[offset : offset + length]


def metadata() -> bytes:
    out = BytesIO()
    with zstar.open(out, "w", options=zstar.WriterOptions(page_size=4096)) as writer:
        writer.add(zstar.Entry.directory("tree"))
        for group in range(16):
            directory = f"tree/group-{group:02}"
            writer.add(zstar.Entry.directory(directory))
            for i in range(64):
                writer.add(zstar.Entry(f"{directory}/member-{i:03}", 1), b"x")
    return out.getvalue()


def payload() -> bytes:
    data = bytearray(1 << 20)
    state = 1
    for i in range(len(data)):
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        data[i] = state & 255
    return bytes(data)


def encode(data: bytes, *, custom: bool = False) -> bytes:
    out = BytesIO()
    with zstar.open(
        zstar.destination(out.write) if custom else out, "w", options=OPTIONS
    ) as writer:
        writer.add("payload", data)
    return out.getvalue()


async def aencode(data: bytes, *, custom: bool = False) -> bytes:
    out = BytesIO()

    async def write(chunk: bytes) -> int:
        return out.write(chunk)

    async with zstar.aopen(zstar.destination(write) if custom else out, "w", options=OPTIONS) as w:
        await w.add("payload", data)
    return out.getvalue()


async def run(directory: Path, *, quick: bool, fsspec: bool) -> None:
    samples, target_ns = (3, 5_000_000) if quick else (9, 100_000_000)
    print(f"CPython {platform.python_version()}  zstar-py {version('zstar-py')}  {samples} samples")
    print(f"{'workload':38} {'median µs':>12} {'MiB/s':>10} {'ops/sample':>12}")

    async def bench(label: str, op: Callable[[], object], size: int = 0) -> None:
        async def batch(n: int) -> int:
            start = perf_counter_ns()
            if inspect.iscoroutinefunction(op):
                for _ in range(n):
                    await op()
            else:
                for _ in range(n):
                    op()
            return perf_counter_ns() - start

        # Warm caches and calibrate batches separately for each workload.
        n = 1
        while (elapsed := await batch(n)) < target_ns // 5:
            n *= 5
        n = max(1, round(n * target_ns / elapsed))
        ns = statistics.median([await batch(n) / n for _ in range(samples)])
        rate = f"{size * 1e9 / ns / (1 << 20):,.1f}" if size else ""
        print(f"{label:38} {ns / 1000:12,.2f} {rate:>10} {n:12,}", flush=True)

    index = metadata()
    await bench("metadata/open", lambda: zstar.open(index).close())
    for name, options in [
        ("cached", zstar.ReaderOptions()),
        ("uncached", zstar.ReaderOptions(metadata_cache_bytes=0)),
    ]:
        with zstar.open(index, options=options) as reader:
            assert sum(1 for _ in reader) == 1041 and reader.read(MEMBER) == b"x"
            await bench(f"metadata/lookup_{name}", partial(reader.get, MEMBER))
            await bench(f"metadata/list_{name}", lambda: sum(1 for _ in reader))
    await bench("metadata/write_small_files", metadata)
    async with zstar.aopen(index) as archive:

        async def scan() -> int:
            count = 0
            async for _ in archive:
                count += 1
            return count

        assert await scan() == 1041
        await bench("async/metadata/lookup_cached", partial(archive.get, MEMBER))
        await bench("async/metadata/list_cached", scan)

    data = payload()
    raw = encode(data)
    path = directory / "payload.tar.zst"
    path.write_bytes(raw)
    assert (
        raw == encode(data, custom=True) == await aencode(data) == await aencode(data, custom=True)
    )
    expected = data[OFFSET : OFFSET + BLOCK]
    with zstar.open(raw) as reader, reader.open("payload") as member:
        assert member.read_range(OFFSET, BLOCK) == expected
        await bench("payload/read_across_frames", partial(member.read_range, OFFSET, BLOCK), BLOCK)
        block = bytearray(BLOCK)

        def cached_frame() -> int:
            member.seek(0)
            return member.readinto(block)

        assert cached_frame() == BLOCK and block == data[:BLOCK]
        await bench("payload/read_cached_frame", cached_frame, BLOCK)

    # A full pass touches 16 frames and exceeds the native four-frame cache.
    output = bytearray(len(data))
    sources: dict[str, Input] = {
        "bytes": raw,
        "file": path,
        "BytesIO": BytesIO(raw),
        "callback": Ranges(raw),
    }
    for name, source in sources.items():
        with zstar.open(source) as reader, reader.open("payload") as member:

            def stream() -> int:
                member.seek(0)
                return member.readinto(output)

            assert stream() == len(data) and output == data
            await bench(f"stream_1m/{name}", stream, len(data))

    async_sources: dict[str, AsyncInput] = {
        **sources,
        "async_callback": AsyncRanges(raw),
    }
    for name, async_source in async_sources.items():
        async with zstar.aopen(async_source) as archive, archive.open("payload") as cursor:

            async def astream() -> int:
                cursor.seek(0)
                return await cursor.readinto(output)

            assert await astream() == len(data) and output == data
            await bench(f"async/stream_1m/{name}", astream, len(data))

    for custom, label in [(False, "BytesIO"), (True, "callback")]:
        await bench(f"write_1m/{label}", partial(encode, data, custom=custom), len(data))
        await bench(f"async/write_1m/{label}", partial(aencode, data, custom=custom), len(data))

    pointer = BytesIO()
    with zstar.open(pointer, "w") as writer:
        writer.add_extents(
            zstar.Entry("ref"), [zstar.Extent.external("id", offset=0, length=len(data))]
        )
    source = Ranges(data)
    with (
        zstar.open(pointer.getvalue(), resolver=lambda _: source) as reader,
        reader.open("ref") as ref,
    ):
        assert ref.read_range(OFFSET, BLOCK) == expected
        await bench("external/callback_4k", partial(ref.read_range, OFFSET, BLOCK), BLOCK)

    async_source = AsyncRanges(data)
    async with (
        zstar.aopen(pointer.getvalue(), resolver=lambda _: async_source) as refs,
        refs.open("ref") as link,
    ):
        assert await link.read_range(OFFSET, BLOCK) == expected
        await bench("async/external/callback_4k", partial(link.read_range, OFFSET, BLOCK), BLOCK)

    if fsspec:
        from zstar.fsspec import ZstarFileSystem

        await bench("fsspec/open_bytes_1m", lambda: ZstarFileSystem(raw).close())
        with ZstarFileSystem(raw) as fs:
            cat = partial(fs.cat_file, "payload", OFFSET, OFFSET + BLOCK)
            assert cat() == expected
            await bench("fsspec/cat_file_cached_4k", cat, BLOCK)
        with ZstarFileSystem(index) as fs:
            assert len(fs.find("tree")) == 1024
            await bench("fsspec/find_cached", partial(fs.find, "tree"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true", help="Short smoke run")
    parser.add_argument("--fsspec", action="store_true", help="Include optional filesystem cases")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(run(Path(directory), quick=args.quick, fsspec=args.fsspec))
