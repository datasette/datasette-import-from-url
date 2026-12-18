"""Public HTTP(S) downloads. Neither DNS resolution nor redirects are delegated to a proxy."""

import asyncio
import ipaddress
import re
import socket
import sys
from contextlib import asynccontextmanager

import httpcore2
import httpx2

from .errors import ImportProblem

PREVIEW_BYTES = 1024 * 1024
TIMEOUTS = {"connect": 10, "read": 30, "write": 10, "pool": 10}
# is_global varies between Python versions. Exclude shared, special-purpose,
# transition, documentation and cloud platform networks explicitly too.
BLOCKED = tuple(
    map(
        ipaddress.ip_network,
        (
            "100.64.0.0/10",
            "168.63.129.16/32",  # Azure platform virtual IP
            "192.0.0.0/24",
            "192.88.99.0/24",
            "2001::/23",
            "2001:db8::/32",
            "2002::/16",
            "3fff::/20",
        ),
    )
)
IPV6_UNICAST = ipaddress.ip_network("2000::/3")
FORBIDDEN_HEADERS = {
    "host",
    "content-length",
    "connection",
    "transfer-encoding",
    "upgrade",
    "te",
    "trailer",
    "keep-alive",
    "expect",
    "range",
    "accept-encoding",
    "forwarded",
    "via",
    "x-real-ip",
    "x-http-method-override",
    "x-method-override",
    "x-http-method",
    "x-original-url",
    "x-rewrite-url",
}


def check_address(address):
    ip = ipaddress.ip_address(address)
    if (
        not ip.is_global
        or ip.is_multicast
        or ip.is_reserved
        or (ip.version == 6 and ip not in IPV6_UNICAST)
        or any(ip in network for network in BLOCKED)
    ):
        raise ImportProblem("Only public Internet addresses are allowed.")


class PublicNetwork(httpcore2.AnyIOBackend):
    async def connect_tcp(self, host, port, **kwargs):
        # Use the original name for Host, TLS SNI and certificate verification.
        # Only ever pass a checked numeric IP to the socket implementation.
        try:
            ip = ipaddress.ip_address(host)
        except ValueError:
            # An absolute name avoids the host machine's DNS search suffixes.
            async with asyncio.timeout(kwargs.get("timeout")):
                answers = await asyncio.get_running_loop().getaddrinfo(
                    host.rstrip(".") + ".", port, type=socket.SOCK_STREAM
                )
            addresses = list(dict.fromkeys(answer[4][0] for answer in answers))
        else:
            addresses = [str(ip)]
        if not addresses:
            raise ImportProblem("The server name could not be resolved.")
        for address in addresses:
            check_address(address)
        async with asyncio.timeout(kwargs.get("timeout")):
            for address in addresses:
                try:
                    return await super().connect_tcp(address, port, **kwargs)
                except httpcore2.ConnectError:
                    if address == addresses[-1]:
                        raise


def checked_url(value, base=None):
    try:
        if "\\" in value or any(ord(c) < 32 for c in value):
            raise ValueError
        url = base.join(value) if base else httpx2.URL(value)
        host = url.raw_host.decode("ascii").rstrip(".").lower()
        if (
            url.scheme not in ("http", "https")
            or not host
            or url.userinfo
            or url.port is not None  # HTTPX normalizes default ports to None
            or "%" in host
        ):
            raise ValueError
        try:
            ipaddress.ip_address(host)
        except ValueError:
            if (
                "." not in host
                or host.endswith((".local", ".localhost", ".internal", ".home.arpa"))
                or not re.fullmatch(r"[a-z0-9.-]+", host)
                or ".." in host
            ):
                raise ValueError
        else:
            check_address(host)
        return url
    except (ValueError, httpx2.InvalidURL):
        raise ImportProblem(
            "Use a public HTTP or HTTPS URL on its default port, without credentials."
        ) from None


def source_url(raw_url, headers):
    url = checked_url(raw_url)
    if headers:
        if sum(len(k) + len(v) for k, v in headers.items()) > 16384:
            raise ImportProblem("Custom headers are too large.")
        names = set()
        for key, value in headers.items():
            name = key.lower().replace("_", "-")
            if (
                not re.fullmatch(r"[a-zA-Z0-9_-]+", key)
                or name in FORBIDDEN_HEADERS
                or name.startswith(("proxy-", "x-forwarded-", "sec-"))
                or name in names
                or not re.fullmatch(r"[ -~]*", value)
                or value.strip() != value
            ):
                raise ImportProblem("Invalid or reserved HTTP header.")
            names.add(name)
    elif url.scheme == "https":
        # Like Lite, accept GitHub file and gist pages. Never silently send a
        # user's custom headers to a different host.
        match = re.fullmatch(r"/([^/]+/[^/]+)/blob/(.+)", url.path)
        if url.host == "github.com" and match:
            return url.copy_with(
                host="raw.githubusercontent.com", path=f"/{match[1]}/{match[2]}"
            )
        if url.host == "gist.github.com" and re.fullmatch(r"/[^/]+/[^/]+/?", url.path):
            return url.copy_with(
                host="gist.githubusercontent.com", path=url.path.rstrip("/") + "/raw"
            )
    return url


def download_size(status, headers):
    if status == 206:
        # Content-Length here describes only the range we requested.
        match = re.fullmatch(
            r"bytes ([0-9]{1,20})-([0-9]{1,20})/([0-9]{1,20})",
            headers.get("content-range", "").strip(),
            re.IGNORECASE,
        )
        if match:
            start, end, total = map(int, match.groups())
            if start <= end < total:
                return total
    elif status == 200 and "transfer-encoding" not in headers:
        length = headers.get("content-length", "").strip()
        if re.fullmatch(r"[0-9]{1,20}", length):
            return int(length)
    return None


async def body_chunks(chunks, preview, info):
    left = PREVIEW_BYTES
    async for chunk in chunks:
        if preview:
            if len(chunk) >= left:
                info["truncated"] = True
                yield chunk[:left]
                return
            left -= len(chunk)
        yield chunk


async def _browser_chunks(reader):
    while True:
        async with asyncio.timeout(TIMEOUTS["read"]):
            part = await reader.read()
        if part.done:
            return
        yield part.value.to_bytes()


@asynccontextmanager
async def _browser_source(url, headers, preview, info):
    # Emscripten's getaddrinfo returns synthetic private IPs. Only a browser
    # can enforce Fetch's cross-origin rules and handle the real connection.
    import js
    from pyodide.ffi import JsException

    if not (hasattr(js, "WorkerGlobalScope") or hasattr(js, "window")):
        raise ImportProblem("Pyodide imports require a browser.")

    controller = js.AbortController.new()
    try:
        # Recheck after the browser normalizes alternative IP spellings.
        target = checked_url(js.URL.new(str(url)).href)
        options = js.Object.new()
        options.mode = "cors"
        # Do not let a cached preview range satisfy the full import.
        options.cache = "no-store"
        options.credentials = "omit"
        options.referrerPolicy = "no-referrer"
        options.signal = controller.signal
        # Fetch hides the Location of a manual redirect. We cannot validate
        # its destination or safely decide which headers to forward.
        options.redirect = "manual"
        options.headers = js.Headers.new()
        for name, value in headers.items():
            options.headers.set(name, value)
        if preview:
            options.headers.set("Range", f"bytes=0-{PREVIEW_BYTES - 1}")
        async with asyncio.timeout(TIMEOUTS["read"]):
            response = await js.fetch(str(target), options)
        if response.type == "opaqueredirect":
            raise ImportProblem(
                "The URL redirected. Use a direct data URL in the browser."
            )
        if response.status != 200 and not (preview and response.status == 206):
            raise ImportProblem(f"The source returned HTTP {response.status}.")
        fields = {
            key: response.headers.get(key) or ""
            for key in ("content-length", "content-range")
        }
        info["content_length"] = download_size(response.status, fields)
        # Fetch decodes compressed bodies. Their wire size can be displayed in
        # the preview, but it cannot measure progress through the decoded data.
        encoding = response.headers.get("content-encoding") or "identity"
        if not preview and encoding.lower() != "identity":
            info["content_length"] = None
        chunks = _browser_chunks(response.body.getReader())
        yield (
            body_chunks(chunks, preview, info),
            response.headers.get("content-type") or "",
        )
    except JsException:
        raise ImportProblem(
            "The browser could not download the URL. Check the URL and whether the source allows CORS."
        ) from None
    finally:
        # Also stop the download when the preview has enough rows or bytes.
        controller.abort()


@asynccontextmanager
async def open_source(url, headers, *, preview, info, follow_redirects=True):
    """Yield (body chunk iterator, content type), closing even on early exit."""
    url = source_url(url, headers)
    try:
        if sys.platform == "emscripten":
            async with _browser_source(url, headers, preview, info) as stream:
                yield stream
            return
        # A pool per fetch with no idle connections drops the socket on early
        # exit, including HTTP/2 where closing a stream alone can leave it open.
        async with httpcore2.AsyncConnectionPool(
            http2=True, network_backend=PublicNetwork(), max_keepalive_connections=0
        ) as pool:
            for _ in range(6):
                request_headers = {
                    "Host": url.netloc,
                    "Accept-Encoding": "identity",
                    **headers,
                }
                if preview:
                    request_headers["Range"] = f"bytes=0-{PREVIEW_BYTES - 1}"
                target = httpcore2.URL(
                    scheme=url.raw_scheme, host=url.raw_host, target=url.raw_path
                )
                async with pool.stream(
                    "GET",
                    target,
                    headers=request_headers,
                    extensions={"timeout": TIMEOUTS},
                ) as response:
                    fields = httpx2.Headers(response.headers)
                    if (
                        response.status in (301, 302, 303, 307, 308)
                        and "location" in fields
                    ):
                        if not follow_redirects:
                            raise ImportProblem(
                                "The URL redirected. Ask the user for a direct data URL."
                            )
                        next_url = checked_url(fields["location"], url)
                        if url.scheme == "https" and next_url.scheme != "https":
                            raise ImportProblem(
                                "The server redirected to an insecure URL."
                            )
                        if next_url.netloc != url.netloc:
                            headers = {}
                        url = next_url
                        continue
                    if response.status != 200 and not (
                        preview and response.status == 206
                    ):
                        raise ImportProblem(
                            f"The source returned HTTP {response.status}."
                        )
                    if fields.get("content-encoding", "identity").lower() != "identity":
                        raise ImportProblem(
                            "The server must support an uncompressed response."
                        )
                    info["content_length"] = download_size(response.status, fields)
                    yield (
                        body_chunks(response.aiter_stream(), preview, info),
                        fields.get("content-type", ""),
                    )
                    return
            raise ImportProblem("Too many redirects.")
    except (TimeoutError, httpcore2.TimeoutException):
        raise ImportProblem("The download timed out.") from None
    except (
        socket.gaierror,
        UnicodeError,
        httpcore2.NetworkError,
        httpcore2.ProtocolError,
    ):
        raise ImportProblem("Unable to download data from the URL.") from None
