"""Transport policy tests with no live network connections."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpcore2
import pytest

from datasette_import_from_url import network
from datasette_import_from_url.errors import ImportProblem
from datasette_import_from_url.source import Source, sample


@pytest.mark.parametrize(
    "address",
    [
        "0.0.0.0",
        "127.0.0.1",
        "10.0.0.1",
        "172.16.10.1",
        "192.168.0.1",
        "169.254.169.254",
        "100.64.0.1",
        "168.63.129.16",
        "239.1.1.1",
        "192.0.2.1",
        "::1",
        "::",
        "fe80::1",
        "fd00:ec2::254",
        "::ffff:10.0.0.1",
        "64:ff9b::1",
        "2002::1",
        "ff00::1",
        "2001:db8::1",
    ],
)
def test_block_special_addresses(address):
    with pytest.raises(ImportProblem):
        network.check_address(address)


@pytest.mark.parametrize(
    "url",
    [
        "file:///tmp/photo",
        "ftp://example.org/file",
        "https://127.0.0.1/",
        "https://[::1]/",
        "http://metadata.google.internal/",
        "https://example.org:8001/",
        "https://user:pw@example.org/",
        "https://127.0.0.1\\@example.org",
        "https://[fe80::1%25en0]/",
    ],
)
def test_url_validation(url):
    with pytest.raises(ImportProblem):
        network.source_url(url, {})


@pytest.mark.parametrize(
    "headers",
    [
        {"Host": "abc"},
        {"X-Forwarded-For": "abc"},
        {"Content-Length": "12"},
        {"Cookie": "a\nb"},
        {"Bad name": "ok"},
        {"Range": "bytes=1-"},
        {"x-test": "ab", "X-Test": "cd"},
    ],
)
def test_header_validation(headers):
    with pytest.raises(ImportProblem):
        network.source_url("https://example.org/", headers)


def test_credential_rules_and_github():
    with pytest.raises(ImportProblem, match="HTTPS"):
        network.source_url("http://example.org/", {"Authorization": "Bearer foo"})
    url = "https://github.com/example/project/blob/main/a.tsv"
    assert (
        str(network.source_url(url, {}))
        == "https://raw.githubusercontent.com/example/project/main/a.tsv"
    )
    assert str(network.source_url(url, {"Authorization": "Bearer foo"})) == url
    assert (
        str(network.source_url("https://gist.github.com/abc/123", {}))
        == "https://gist.githubusercontent.com/abc/123/raw"
    )


@pytest.mark.asyncio
async def test_only_connect_to_verified_ip(monkeypatch):
    addresses = ["93.184.216.34", "2606:4700:4700::1111"]
    resolve = AsyncMock(
        return_value=[(None, None, None, None, (ip, 443)) for ip in addresses]
    )
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolve)
    connect = AsyncMock()
    monkeypatch.setattr(httpcore2.AnyIOBackend, "connect_tcp", connect)
    backend = network.PublicNetwork()
    await backend.connect_tcp("example.org", 443, timeout=10)
    resolve.assert_awaited_once()
    connect.assert_awaited_once_with(addresses[0], 443, timeout=10)
    resolve.return_value.append((None, None, None, None, ("10.0.0.1", 443)))
    with pytest.raises(ImportProblem):
        await backend.connect_tcp("example.org", 443)
    assert connect.await_count == 1


@pytest.fixture
def transport(monkeypatch):
    calls = []
    responses = []
    closed = []

    @asynccontextmanager
    async def stream(pool, method, url, *, headers, extensions):
        assert method == "GET"
        calls.append((url, headers))
        try:
            yield responses.pop(0)
        finally:
            closed.append(url)

    monkeypatch.setattr(httpcore2.AsyncConnectionPool, "stream", stream)
    return calls, responses, closed


@pytest.mark.asyncio
async def test_redirects_and_credentials(transport):
    calls, responses, closed = transport
    responses.extend(
        [
            httpcore2.Response(302, headers={"Location": "/step2"}),
            httpcore2.Response(
                307, headers={"Location": "https://storage.example.org/data"}
            ),
            httpcore2.Response(200),
        ]
    )
    async with network.open_source(
        "https://example.org/data",
        {"Authorization": "Bearer foo", "X-Token": "key"},
        preview=False,
        info={},
    ):
        pass
    assert len(closed) == 3
    for _, headers in calls[:2]:
        assert headers["Authorization"] == "Bearer foo"
        assert headers["X-Token"] == "key"
    assert calls[-1][1] == {
        "Host": b"storage.example.org",
        "Accept-Encoding": "identity",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target", ["https://127.0.0.1", "http://example.org/data", "file:///data"]
)
async def test_blocked_redirect(transport, target):
    calls, responses, closed = transport
    responses.append(httpcore2.Response(301, headers={"Location": target}))
    with pytest.raises(ImportProblem):
        async with network.open_source(
            "https://example.org/", {}, preview=True, info={}
        ):
            pytest.fail("redirected")
    assert len(calls) == len(closed) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["rows", "bytes"])
async def test_preview_stops_and_closes(transport, mode):
    calls, responses, closed = transport

    async def chunks():
        yield b"id,name\n1,one\n"
        if mode == "rows":
            for n in range(2, 21):
                yield f"{n},next\n".encode()
        else:
            for _ in range(16):
                yield b"x" * 65536
        pytest.fail("Consumed another chunk after reaching preview limit")

    responses.append(httpcore2.Response(200, content=chunks()))
    from datasette.app import Datasette

    ds = Datasette(memory=True)
    try:
        data = await sample(
            ds, Source(database="data", url="https://example.org/c.csv"), None
        )
    finally:
        ds.close()
    assert data["limited"]
    assert len(data["rows"]) == (20 if mode == "rows" else 1)
    assert len(closed) == 1
    assert calls[0][1]["Range"] == f"bytes=0-{network.PREVIEW_BYTES - 1}"
