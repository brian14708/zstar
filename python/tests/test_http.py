"""Real HTTPFileSystem sessions against a controllable byte-range origin."""

import io
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import zstar

from . import async_test, serve

fsspec = pytest.importorskip("fsspec")
get_client = pytest.importorskip("fsspec.implementations.http").get_client


class Origin:
    def __init__(self):
        output = io.BytesIO()
        with zstar.open(output, "w", options=zstar.WriterOptions(page_size=100)) as writer:
            writer.add("dir/file", b"original bytes")
            writer.add("another", b"text")
        self.data = output.getvalue()
        self.etag = '"archive-1"'
        self.fault = ""
        self.requests = []
        self.url = ""


@pytest.fixture(scope="module")
def server():
    origin = Origin()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def redirect(self):
            if self.path != "/archive.tar.zst" or not origin.redirect:
                return False
            self.send_response(302)
            self.send_header("Location", origin.redirect)
            self.end_headers()
            return True

        def do_HEAD(self):
            if self.redirect():
                return
            origin.requests.append(("HEAD", self.headers))
            self.send_response(200)
            self.send_header("Content-Length", str(len(origin.data)))
            if origin.etag:
                self.send_header("ETag", origin.etag)
            self.end_headers()

        def do_GET(self):
            if self.redirect():
                return
            origin.requests.append(("GET", self.headers))
            if self.headers.get("If-Match") != origin.etag or origin.fault == "precondition":
                self.send_error(412)
                return
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
            if not match:
                self.send_error(416)
                return
            start, end = map(int, match.groups())
            result = origin.data[start : end + 1]
            self.send_response(200 if origin.fault == "status" else 206)
            if origin.fault != "missing":
                self.send_header(
                    "ETag", '"archive-2"' if origin.fault == "changed" else origin.etag
                )
            if origin.fault == "encoding":
                self.send_header("Content-Encoding", "gzip")
            if origin.fault == "range":
                start += 1
            total = len(origin.data) + int(origin.fault == "total")
            self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
            if origin.fault == "length":
                result = result[:-1]
            if origin.fault != "oversized":
                self.send_header("Content-Length", str(len(result)))
            self.end_headers()
            if origin.fault == "short":
                result = result[:-1]
            if origin.fault == "oversized":
                result += b"more"
            self.wfile.write(result)

    with serve(ThreadingHTTPServer(("127.0.0.1", 0), Handler)) as url:
        origin.url = f"{url}/archive.tar.zst"
        yield origin


@pytest.fixture
def origin(server):
    server.etag = '"archive-1"'
    server.fault = ""
    server.redirect = ""
    server.requests.clear()
    return server


def test_pinned_http_and_owned_lifetime(origin):
    sessions = []

    async def capture(**kwargs):
        client = await get_client(**kwargs)
        sessions.append(client)
        return client

    options = {
        "headers": {"X-Marker": "preserved", "accept-encoding": "gzip"},
        "get_client": capture,
    }
    with zstar.open(origin.url, storage_options=options) as reader:
        stream = reader.open("dir/file")
        entries = reader.entries()
    assert not sessions[0].closed
    with stream:
        assert stream.read() == b"original bytes"
    assert not sessions[0].closed
    assert [e.path for e in entries] == ["another", "dir", "dir/file"]
    assert sessions[0].closed
    assert origin.requests[0][0] == "HEAD"
    assert len(origin.requests) >= 3
    for method, headers in origin.requests:
        assert headers["X-Marker"] == "preserved"
        assert headers["Accept-Encoding"] == "identity"
        if method == "GET":
            assert headers["If-Match"] == origin.etag
            assert "Range" in headers


@pytest.mark.parametrize("etag", ["", 'W/"weak"', "unquoted", '"a","b"'])
def test_strong_etag_required(origin, etag):
    origin.etag = etag
    with pytest.raises(zstar.ZstarError, match="strong ETag"):
        zstar.open(origin.url)
    assert len(origin.requests) == 1


@pytest.mark.parametrize(
    "fault", ["length", "range", "total", "status", "encoding", "oversized", "short"]
)
def test_bad_range_contract(origin, fault):
    origin.fault = fault
    with pytest.raises(zstar.ZstarError) as failure:
        zstar.open(origin.url)
    assert failure.value.kind == zstar.ErrorKind.TRANSPORT
    assert failure.value.__cause__ is not None


@pytest.mark.parametrize("fault", ["changed", "missing", "precondition"])
def test_validator_failure_invalidates_cache_and_live_handles(origin, fault):
    with (
        zstar.open(origin.url) as reader,
        reader.open("dir/file") as member,
        reader.entries() as entries,
    ):
        assert reader.get("dir/file").size == 14
        origin.fault = fault
        with pytest.raises(zstar.ZstarError, match="validator"):
            member.read()
        origin.fault = ""
        count = len(origin.requests)
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            reader.get("dir/file")
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            next(entries)
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            member.read()
        assert len(origin.requests) == count


def test_redirect_target_change_invalidates_snapshot_even_with_same_etag(origin):
    origin.redirect = "/first"
    with (
        zstar.open(origin.url, resolver=lambda _: pytest.fail("local file")) as reader,
        reader.open("dir/file") as member,
    ):
        assert reader.get("dir/file").size == 14
        origin.redirect = "/second"
        with pytest.raises(zstar.ZstarError, match="redirect") as failure:
            member.read()
        assert failure.value.kind == zstar.ErrorKind.TRANSPORT
        origin.redirect = "/first"
        count = len(origin.requests)
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            reader.get("dir/file")
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            member.read()
        assert len(origin.requests) == count


def test_chain_and_borrowed_client(origin):
    with fsspec.open(f"zstar://dir/file::{origin.url}", http={"headers": {"X-Chain": "1"}}) as f:
        assert f.read(8) == b"original"
    assert all(headers["X-Chain"] == "1" for _, headers in origin.requests)
    backend = fsspec.filesystem("http", skip_instance_cache=True)
    try:
        with fsspec.filesystem("zstar", fo=origin.url, fs=backend) as fs:
            assert fs.cat_file("another") == b"text"
        assert not backend._session.closed
    finally:
        fsspec.asyn.sync(backend.loop, backend._session.close)


@async_test
async def test_async_url_and_validator_replacement(origin):
    async with zstar.aopen(origin.url) as reader, zstar.aopen(io.BytesIO(), "w") as writer:
        assert (await reader.get("another")).size == 4

        async def locate(_):
            origin.etag = '"archive-2"'
            with pytest.raises(zstar.ZstarError, match="validator"):
                await reader.read("another")
            return "stale"

        with pytest.raises(zstar.ZstarError, match="snapshot"):
            await writer.reference_entry(reader, "another", locate)
        await writer.add("another", b"retry")
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            await reader.get("another")
    async with fsspec.filesystem("zstar", fo=origin.url, asynchronous=True) as fs:
        assert await fs._cat_file("dir/file", 0, 8) == b"original"


@async_test
async def test_external_url_uses_the_same_snapshot_adapter(origin, pointer):
    def resolve(locator):
        assert locator == "blob"
        return origin.url

    with zstar.open(pointer, resolver=resolve) as archive:
        assert not origin.requests
        assert archive.read("ref") == origin.data[1:4]
    async with zstar.aopen(pointer, resolver=resolve) as archive:
        member = await archive.open("ref")
    async with member:
        assert await member.read(2) == origin.data[1:3]
        origin.etag = '"new-blob"'
        with pytest.raises(zstar.ZstarError, match="validator"):
            await member.read()
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            await member.read()
    assert [method for method, _ in origin.requests] == ["HEAD", "GET", "HEAD", "GET", "GET"]


@async_test
async def test_lost_external_version_only_affects_its_own_handle(origin):
    data = io.BytesIO()
    with zstar.open(data, "w") as writer:
        writer.add_extents(
            zstar.Entry("pair"),
            [zstar.Extent.external(name, offset=0, length=1) for name in ("remote", "other")],
        )

    def resolve(locator):
        return origin.url if locator == "remote" else b"x"

    with zstar.open(data, resolver=resolve) as archive, archive.open("pair") as member:
        origin.fault = "precondition"
        with pytest.raises(zstar.ZstarError, match="validator"):
            member.read(1)
        origin.fault = ""
        member.seek(1)
        assert member.read() == b"x"
        member.seek(0)
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            member.read(1)
        assert member.read_range(0, 2) == origin.data[:1] + b"x"

    async with zstar.aopen(data, resolver=resolve) as archive, archive.open("pair") as member:
        origin.fault = "precondition"
        with pytest.raises(zstar.ZstarError, match="validator"):
            await member.read(1)
        origin.fault = ""
        member.seek(1)
        assert await member.read() == b"x"
        member.seek(0)
        with pytest.raises(zstar.ZstarError, match="snapshot"):
            await member.read(1)
        assert await member.read_range(0, 2) == origin.data[:1] + b"x"

    assert [method for method, _ in origin.requests] == ["HEAD", "GET"] * 4


@async_test
async def test_external_urls_share_clients_and_validate_each_open(origin, pointer, monkeypatch):
    create = fsspec.filesystem
    clients = []

    def capture(protocol, **kwargs):
        client = create(protocol, **kwargs)
        clients.append(client)
        return client

    def resolve(locator):
        assert locator == "blob"
        return origin.url

    monkeypatch.setattr(fsspec, "filesystem", capture)
    with zstar.open(pointer, resolver=resolve) as archive:
        for _ in range(2):
            assert archive.read("ref", 2) == origin.data[1:3]
        assert len(clients) == 1 and not clients[0]._session.closed
    assert clients[0]._session.closed
    async with zstar.aopen(pointer, resolver=resolve) as archive:
        for _ in range(2):
            assert await archive.read("ref") == origin.data[1:4]
        assert len(clients) == 2 and not clients[1]._session.closed
    assert clients[1]._session.closed
    assert [method for method, _ in origin.requests] == ["HEAD", "GET"] * 4
    assert all(
        headers["If-Match"] == origin.etag for method, headers in origin.requests if method == "GET"
    )
