"""Real s3fs requests and multipart uploads to a versioned Moto server."""

import io
import os
import uuid

import pytest
import zstar

from . import BlockedIO, async_test, serve

fsspec = pytest.importorskip("fsspec")
s3fs = pytest.importorskip("s3fs")
moto = pytest.importorskip("moto.server")


@pytest.fixture(scope="module")
def endpoint():
    from werkzeug.serving import make_server

    app = moto.create_backend_app("s3")

    @app.after_request
    def server_headers(response):
        # Werkzeug supplies these. Duplicate headers from Moto are rejected
        # by the strict aiohttp parser used in Python development mode.
        response.headers.pop("Server", None)
        response.headers.pop("Date", None)
        return response

    with serve(make_server("127.0.0.1", 0, app, threaded=True)) as url:
        yield url


@pytest.fixture(scope="module")
def s3(endpoint):
    options = {
        "key": "testing",
        "secret": "testing",
        "endpoint_url": endpoint,
        "client_kwargs": {"region_name": "us-east-1"},
    }
    fs = s3fs.S3FileSystem(version_aware=True, skip_instance_cache=True, **options)
    bucket = "zstar-" + uuid.uuid4().hex
    try:
        fs.call_s3("create_bucket", Bucket=bucket)
        fs.call_s3(
            "put_bucket_versioning",
            Bucket=bucket,
            VersioningConfiguration={"Status": "Enabled"},
        )
        yield fs, options, bucket
    finally:
        if fs._s3creator is not None:
            fsspec.asyn.sync(fs.loop, fs._s3creator.__aexit__, None, None, None)


def test_pinned_reads_and_multipart_publication(s3, monkeypatch):
    fs, options, bucket = s3
    url = f"s3://{bucket}/dir/key"
    content = os.urandom((8 << 20) + 12345)
    requests = []
    original = s3fs.S3FileSystem._call_s3

    async def observe(self, method, *args, **kwargs):
        requests.append((method, kwargs.get("VersionId")))
        return await original(self, method, *args, **kwargs)

    monkeypatch.setattr(s3fs.S3FileSystem, "_call_s3", observe)
    with zstar.open(url, "w", storage_options=options) as writer:
        writer.add("docs/readme.txt", content)
        assert writer.version_id is None
        writer.finish()
        assert writer.version_id is None
        assert requests.count(("upload_part", None)) == 2
        assert not fs.exists(url)
    first = writer.version_id
    assert first and first != "null"
    assert requests.count(("complete_multipart_upload", None)) == 1
    assert not fs.call_s3("list_multipart_uploads", Bucket=bucket).get("Uploads")
    with zstar.open(url, storage_options=options) as pinned:
        assert pinned.version_id == first
        with zstar.open(url, "w", storage_options=options) as replacement:
            replacement.add("docs/readme.txt", b"new")
            replacement.finish()
            assert fs.call_s3("head_object", Bucket=bucket, Key="dir/key")["VersionId"] == first
        assert replacement.version_id and replacement.version_id != first
        assert pinned.read("docs/readme.txt") == content
    assert {version for method, version in requests if method == "get_object"} == {first}
    with zstar.open(f"{url}?versionId={first}", storage_options=options) as older:
        assert older.read("docs/readme.txt", 20, offset=1234) == content[1234:1254]
    with zstar.open(url, storage_options={**options, "version_id": first}) as older:
        assert older.version_id == first
    with zstar.open(url, storage_options=options) as current:
        assert current.read("docs/readme.txt") == b"new"
        assert current.version_id == replacement.version_id
    with fsspec.open(f"zstar://docs/readme.txt::{url}", s3=options) as member:
        assert member.read() == b"new"
    with fsspec.open(f"zstar://docs/readme.txt::{url}?versionId={first}", s3=options) as member:
        assert member.read(5) == content[:5]
    with pytest.raises(ValueError, match="destination"):
        zstar.open(f"{url}?versionId={first}", "w", storage_options=options)
    with pytest.raises(ValueError, match="non-null"):
        zstar.open(f"{url}?versionId=null", storage_options=options)


@pytest.mark.parametrize("failure", ["upload_part", "complete_multipart_upload"])
def test_borrowed_s3_and_failed_multipart(s3, monkeypatch, failure):
    backend, options, bucket = s3
    url = f"s3://{bucket}/replacement"
    with fsspec.filesystem("zstar", fo=url, mode="w", fs=backend) as fs:
        fs.pipe_file("member", b"old")
    published = fs.version_id
    assert published is not None
    assert (
        backend.call_s3("head_object", Bucket=bucket, Key="replacement")["VersionId"] == published
    )
    with fsspec.filesystem("zstar", fo=url, fs=backend) as fs:
        assert fs.cat_file("member") == b"old"
        assert fs.version_id == published

    with monkeypatch.context() as patch:
        called = []
        original = backend._call_s3

        async def fail(method, *args, **kwargs):
            called.append(method)
            if method == failure:
                raise OSError("failed S3 request")
            return await original(method, *args, **kwargs)

        patch.setattr(backend, "_call_s3", fail)
        with (
            pytest.raises(OSError, match="failed S3 request"),
            fsspec.filesystem("zstar", mode="w", fo=url, fs=backend) as fs,
        ):
            fs.pipe_file("member", b"new")
        assert called.count("abort_multipart_upload") == 1
    assert not backend.call_s3("list_multipart_uploads", Bucket=bucket).get("Uploads")
    with zstar.open(url, storage_options=options) as reader:
        assert reader.version_id == published
        assert reader.read("member") == b"old"


def test_unversioned_s3_rejected(s3):
    backend, options, _ = s3
    bucket = "zstar-plain-" + uuid.uuid4().hex
    backend.call_s3("create_bucket", Bucket=bucket)
    url = f"s3://{bucket}/key"
    original = io.BytesIO()
    with zstar.open(original, "w") as writer:
        writer.add("file", b"old")
    backend.pipe_file(url, original.getvalue())
    with pytest.raises(ValueError, match="non-null"):
        zstar.open(url, storage_options=options)
    with pytest.raises(ValueError, match="versioning"):
        zstar.open(url, "w", storage_options=options)
    assert backend.cat_file(url) == original.getvalue()


@async_test
async def test_async_s3_and_cancelled_close(s3, monkeypatch):
    backend, options, bucket = s3
    url = f"s3://{bucket}/async"
    async with zstar.aopen(url, "w", storage_options=options) as writer:
        await writer.add("x", b"first")
    old = writer.version_id
    async with zstar.aopen(url, storage_options=options) as reader:
        assert await reader.read("x") == b"first"
        assert reader.version_id == old
    upload = BlockedIO()
    call = s3fs.S3FileSystem._call_s3

    async def gated(self, method, *args, **kwargs):
        if method == "upload_part":
            await upload.wait()
        return await call(self, method, *args, **kwargs)

    monkeypatch.setattr(s3fs.S3FileSystem, "_call_s3", gated)
    writer = await zstar.aopen(url, "w", storage_options=options)
    await writer.add("x", b"unpublished")
    await upload.cancel_during(writer.close())
    await writer.abort()
    assert writer.version_id is None
    assert not backend.call_s3("list_multipart_uploads", Bucket=bucket).get("Uploads")
    async with fsspec.filesystem("zstar", fo=url, fs=backend, asynchronous=True) as fs:
        assert await fs._cat_file("x") == b"first"
        assert fs.version_id == old


def test_configurable_multipart_budget_aborts_on_limit(s3, monkeypatch):
    from zstar import _fsspec_storage

    fs, options, bucket = s3
    url = f"s3://{bucket}/parts"
    content = os.urandom((5 << 20) + 100)
    for invalid in (0, (5 << 20) - 1, (5 << 30) + 1, "bad"):
        with pytest.raises(ValueError, match="part_size"):
            zstar.open(url, "w", storage_options={**options, "part_size": invalid})
    opts = {**options, "part_size": 5 << 20}
    with zstar.open(url, "w", storage_options=opts) as writer:
        writer.add("data", content)
    published = writer.version_id
    assert fs.call_s3("head_object", Bucket=bucket, Key="parts")["ETag"].endswith('-2"')
    monkeypatch.setattr(_fsspec_storage, "_MAX_PARTS", 1)
    with (
        pytest.raises(zstar.ZstarError, match="part_size") as exc,
        zstar.open(url, "w", storage_options=opts) as writer,
    ):
        writer.add("different", content)
    assert exc.value.kind == zstar.ErrorKind.RESOURCE_LIMIT
    assert not fs.call_s3("list_multipart_uploads", Bucket=bucket).get("Uploads")
    with zstar.open(url, storage_options=options) as reader:
        assert reader.version_id == published
        assert reader.read("data") == content
