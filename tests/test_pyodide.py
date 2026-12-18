"""Exercise the browser transport without a live network or Pyodide."""

import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from datasette_import_from_url import network
from datasette_import_from_url.errors import ImportProblem

pytestmark = pytest.mark.asyncio
URL = "https://example.org/data.csv"


class JsException(Exception):
    pass


@pytest.fixture
def browser(monkeypatch):
    class Headers(dict):
        set = dict.__setitem__

    controller = SimpleNamespace(signal=object(), abort=Mock())
    reader = SimpleNamespace(read=AsyncMock())
    response = SimpleNamespace(
        status=200,
        type="cors",
        headers={"content-type": "text/csv", "content-length": "7"},
        body=SimpleNamespace(getReader=lambda: reader),
    )
    js = SimpleNamespace(
        WorkerGlobalScope=object,
        Object=SimpleNamespace(new=SimpleNamespace),
        Headers=SimpleNamespace(new=Headers),
        AbortController=SimpleNamespace(new=lambda: controller),
        URL=SimpleNamespace(new=lambda url: SimpleNamespace(href=url)),
        fetch=AsyncMock(return_value=response),
    )
    monkeypatch.setattr(network, "sys", SimpleNamespace(platform="emscripten"))
    monkeypatch.setitem(sys.modules, "js", js)
    monkeypatch.setitem(
        sys.modules, "pyodide.ffi", SimpleNamespace(JsException=JsException)
    )
    return js.fetch, reader.read, controller


def chunk(data):
    return SimpleNamespace(done=False, value=SimpleNamespace(to_bytes=lambda: data))


@pytest.mark.parametrize("preview", [True, False])
async def test_stream_and_limit(browser, monkeypatch, preview):
    fetch, read, controller = browser
    # Simulate a server that ignores Range and sends more than the preview limit.
    monkeypatch.setattr(network, "PREVIEW_BYTES", 5)
    read.side_effect = [chunk(b"id\n"), chunk(b"1\n2\n"), SimpleNamespace(done=True)]
    info = {}
    async with network.open_source(
        URL, {"X-Token": "sample"}, preview=preview, info=info
    ) as (chunks, content_type):
        assert content_type == "text/csv"
        assert await anext(chunks) == b"id\n"
        assert read.await_count == 1
        assert [part async for part in chunks] == [b"1\n" if preview else b"1\n2\n"]
    url, options = fetch.await_args.args
    assert url == URL
    assert options.mode == "cors"
    assert options.cache == "no-store"
    assert options.credentials == "omit"
    assert options.referrerPolicy == "no-referrer"
    assert options.signal is controller.signal
    assert options.headers["X-Token"] == "sample"
    if preview:
        assert options.headers["Range"] == "bytes=0-4"
        assert info["truncated"] and info["content_length"] == 7
        assert read.await_count == 2
        controller.abort.assert_called_once()
    else:
        assert "Range" not in options.headers
        assert info["content_length"] == 7


async def test_compressed_fetch_length_is_preview_only(browser):
    fetch, _, _ = browser
    fetch.return_value.headers["content-encoding"] = "gzip"
    for preview in (True, False):
        info = {}
        async with network.open_source(URL, {}, preview=preview, info=info):
            assert info["content_length"] == (7 if preview else None)


async def test_close_preview_before_byte_limit(browser):
    _, read, controller = browser
    read.side_effect = [chunk(b"id\n1\n")]
    async with network.open_source(URL, {}, preview=True, info={}) as (chunks, _):
        assert await anext(chunks) == b"id\n1\n"
    controller.abort.assert_called_once()


async def test_reject_private_ip_before_fetch(browser):
    fetch, *_ = browser
    with pytest.raises(ImportProblem, match="public"):
        async with network.open_source("http://127.0.0.1/", {}, preview=True, info={}):
            pytest.fail("accepted private address")
    fetch.assert_not_called()


async def test_recheck_browser_normalized_ip(browser, monkeypatch):
    fetch, *_ = browser
    monkeypatch.setattr(
        sys.modules["js"].URL,
        "new",
        lambda url: SimpleNamespace(href="http://127.0.0.1/"),
    )
    with pytest.raises(ImportProblem, match="public"):
        async with network.open_source("http://127.1/", {}, preview=True, info={}):
            pytest.fail("accepted private address")
    fetch.assert_not_called()


async def test_require_browser_for_emscripten(browser, monkeypatch):
    fetch, *_ = browser
    monkeypatch.delattr(sys.modules["js"], "WorkerGlobalScope")
    with pytest.raises(ImportProblem, match="require a browser"):
        async with network.open_source(URL, {}, preview=True, info={}):
            pytest.fail("attempted download outside the browser")
    fetch.assert_not_called()


async def test_refuse_opaque_redirect(browser):
    fetch, read, _ = browser
    fetch.return_value.type = "opaqueredirect"
    fetch.return_value.status = 0
    with pytest.raises(ImportProblem, match="redirect"):
        async with network.open_source(URL, {}, preview=True, info={}):
            pytest.fail("followed redirect")
    assert fetch.await_args.args[1].redirect == "manual"
    read.assert_not_called()


async def test_browser_fetch_error(browser):
    fetch, _, controller = browser
    fetch.side_effect = JsException("Failed to fetch")
    with pytest.raises(ImportProblem, match="CORS"):
        async with network.open_source(URL, {}, preview=True, info={}):
            pytest.fail("unexpected response")
    controller.abort.assert_called_once()
