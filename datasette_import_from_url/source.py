"""Preview a bounded sample and bind the confirmed import to it."""

import asyncio
import hashlib
import json
import math
import time
from contextlib import aclosing, asynccontextmanager
from typing import Literal

from itsdangerous import BadSignature
from jinja2.filters import do_filesizeformat
from pydantic import BaseModel, ConfigDict, Field
from sqlite_utils.utils import TypeTracker

from .errors import ImportProblem
from .metadata import TableMetadata
from .network import open_source, source_url
from .parsing import read_rows


class PublicSource(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    database: str
    url: str = Field(max_length=16384, description="Public data URL without secrets")
    table: str | None = Field(default=None, description="Existing table to import into")
    format: Literal["auto", "csv", "tsv", "json"] = "auto"
    json_key: str | None = None


class Source(PublicSource):
    headers: dict[str, str] = Field(default_factory=dict)


class Column(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    source: str
    key: str | None = Field(default=None, max_length=1024)
    name: str = Field(min_length=1, max_length=1024)
    type: str


class Confirmation(Source):
    metadata: TableMetadata = Field(default_factory=TableMetadata)
    token: str
    table_name: str = Field(min_length=1, max_length=1024)
    columns: list[Column] = Field(min_length=1, max_length=2000)
    pk: str | None = None
    upsert: bool = False


def detect_format(url, content_type, prefix):
    extension = url.path.rsplit(".", 1)[-1].lower()
    mime = content_type.partition(";")[0].strip().lower()
    if extension in ("ndjson", "jsonl", "json", "geojson"):
        return "json"
    if extension in ("csv", "tsv"):
        return extension
    if "json" in mime:
        return "json"
    if mime == "text/tab-separated-values":
        return "tsv"
    if prefix.removeprefix(b"\xef\xbb\xbf").lstrip().startswith((b"{", b"[")):
        return "json"
    if mime == "text/html":
        raise ImportProblem("This URL returned HTML. Use the direct link to the data.")
    return "tsv" if b"\t" in prefix.split(b"\n", 1)[0] else "csv"


async def sniff(chunks, source, content_type):
    if source.format != "auto":
        return source.format, chunks
    if source.json_key is not None:
        return "json", chunks
    url = source_url(source.url, source.headers)
    # A fragment can be as short as a single byte. Look far enough to handle
    # a split BOM, initial whitespace or a tab later in the first header.
    prefix = bytearray()
    async for chunk in chunks:
        prefix.extend(chunk)
        if len(prefix) >= 8192 or b"\n" in chunk or b"\r" in chunk:
            break
        if prefix.removeprefix(b"\xef\xbb\xbf").lstrip().startswith((b"{", b"[")):
            break

    async def replay():
        if prefix:
            yield bytes(prefix)
        async for chunk in chunks:
            yield chunk

    return detect_format(url, content_type, bytes(prefix)), replay()


async def _track_bytes(chunks, info, progress):
    # Count the original bytes, including the BOM and delimiters, before parsing.
    total = info.get("content_length")
    if not total or not 0 < total < 2**53:
        info["content_length"] = None  # Must fit in SQLite and a JS safe integer.
    info["bytes_read"] = 0
    async for chunk in chunks:
        info["bytes_read"] += len(chunk)
        if info["content_length"]:
            # CORS can hide a Content-Encoding header even when Fetch decodes
            # the body. Stop using the length if it proves inconsistent.
            if info["bytes_read"] > info["content_length"]:
                info["content_length"] = None
            await progress()
        yield chunk


@asynccontextmanager
async def download(source, info, *, preview, follow_redirects=True, progress=None):
    async with open_source(
        source.url,
        source.headers,
        preview=preview,
        info=info,
        follow_redirects=follow_redirects,
    ) as (
        chunks,
        content_type,
    ):
        if preview:
            info["format"], chunks = await sniff(chunks, source, content_type)
        elif progress is not None:
            chunks = _track_bytes(chunks, info, progress)
        async with aclosing(
            read_rows(
                chunks,
                format=info["format"],
                info=info,
                preview=preview,
                json_key=info.get("json_key", source.json_key),
            )
        ) as rows:
            yield rows


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def namespace(source, actor):
    # Bind the token to the source and initiating actor without embedding the
    # URL or credentials in the client-visible signed payload.
    return "import-from-url:" + digest(
        [source.model_dump(include=set(Source.model_fields)), (actor or {}).get("id")]
    )


def inferred_types(rows, fmt):
    if fmt != "json":
        tracker = TypeTracker()
        for _ in tracker.wrap(rows):
            pass
        return tracker.types
    types = {}
    for row in rows:
        for name, value in row.items():
            seen = types.setdefault(name, set())
            if value is not None:
                seen.add(type(value))
    return {
        key: "text"
        if not seen or seen - {int, float, bool}
        else "float"
        if float in seen
        else "integer"
        for key, seen in types.items()
    }


def _invalid_constant(value):
    # json.loads otherwise accepts NaN and Infinity, unlike JSON.parse.
    raise ValueError("Invalid JSON number")


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Number out of range")
    return number


def object_cell(value):
    """Accept native objects and JSON encoded in text cells. Blanks have no keys."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        value = value.strip()
        if not value or value == "null":
            return {}
        if value.startswith("{"):
            obj = json.loads(
                value, parse_constant=_invalid_constant, parse_float=_finite_float
            )
            # Reject unpaired surrogate escapes before returning preview keys
            # or binding child values to SQLite.
            if "\\u" in value:
                json.dumps(obj, ensure_ascii=False).encode("utf-8")
            return obj
    raise ValueError("Expected an object")


def unpack_candidates(rows, sources):
    """Discover one level of keys, bounded by the maximum table width."""
    remaining = 2000
    candidates = {}
    for source in sources:
        if not remaining:
            break
        try:
            objects = [object_cell(row.get(source)) for row in rows]
        except (ValueError, RecursionError):
            continue
        keys = set()
        for obj in objects:
            if len(obj) > remaining:
                break
            keys.update(obj)
            if len(keys) > remaining:
                break
        else:
            if keys and all(len(key) <= 1024 for key in keys):
                candidates[source] = inferred_types(objects, "json")
                remaining -= len(keys)
    return candidates


async def sample(ds, source, actor, *, follow_redirects=True):
    info = {}
    try:
        async with (
            asyncio.timeout(40),
            download(
                source, info, preview=True, follow_redirects=follow_redirects
            ) as stream,
        ):
            rows = [row async for row in stream]
    except TimeoutError:
        raise ImportProblem("The preview timed out.") from None
    if not rows:
        raise ImportProblem("No complete rows found in the first 1 MB.")
    types = inferred_types(rows, info["format"])
    if not types or len(types) > 2000 or any(len(k) > 1024 for k in types):
        raise ImportProblem(
            "Expected 1 to 2,000 columns with names up to 1,024 characters."
        )
    unpack = unpack_candidates(rows, types)
    content_length = info.pop("content_length", None)
    token = ds.sign(
        {
            "expires": time.time() + 1800,
            "info": info,
            "sources": list(types),
            "unpack": {name: list(keys) for name, keys in unpack.items()},
            "sample": [digest(row) for row in rows],
        },
        namespace=namespace(source, actor),
    )
    return {
        "token": token,
        "format": info["format"],
        "content_length": content_length,
        "size": do_filesizeformat(content_length)
        if content_length is not None
        else None,
        "rows": rows,
        "columns": [{"name": name, "type": t} for name, t in types.items()],
        "unpack": unpack,
        "limited": bool(info.get("truncated")),
        "json_key": info.get("json_key"),
        "pk": info.get("pk"),
    }


def verify(ds, source, actor):
    try:
        data = ds.unsign(source.token, namespace=namespace(source, actor))
        if data["expires"] < time.time():
            raise BadSignature("expired")
        return data
    except BadSignature:
        raise ImportProblem(
            "Invalid or expired preview. Preview the URL again."
        ) from None


async def confirmed_rows(source, preview, progress):
    # Exit the download context before the final database write. No socket
    # remains open while a potentially long transaction is in progress.
    async with download(
        source, preview["info"], preview=False, progress=progress
    ) as stream:
        for expected in preview["sample"]:
            row = await anext(stream, None)
            if row is None or digest(row) != expected:
                raise ImportProblem(
                    "The data changed since preview. Preview the URL again."
                )
            yield row
        async for row in stream:
            yield row
