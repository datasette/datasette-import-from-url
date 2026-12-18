"""Streaming readers for the tabular formats supported by Datasette Lite."""

import asyncio
import codecs
import csv
import io
from contextlib import suppress

import aiocsv
import ijson

from .errors import ImportProblem

PREVIEW_ROWS = 20
MAX_ROW_BYTES = 8 * 1024 * 1024


class _PreviewEnd(Exception):
    """The byte budget ran out. Don't flush a partial row as if this were EOF."""


async def _parts(chunks, info, preview):
    # A BOM can itself straddle chunks.
    prefix = b""
    async for chunk in chunks:
        if prefix is not None:
            chunk = prefix + chunk
            if len(chunk) < 3 and codecs.BOM_UTF8.startswith(chunk):
                prefix = chunk
                continue
            chunk = chunk.removeprefix(codecs.BOM_UTF8)
            prefix = None
        if chunk:
            yield chunk
        if preview and info.get("truncated"):
            return


class _Stream:
    """Adapt an async iterator to bounded binary reads or text reads for aiocsv."""

    def __init__(self, parts, info, preview):
        self.parts = parts
        self.info = info
        self.preview = preview
        self.buffer = memoryview(b"")
        self.decoder = None
        self.since_row = 0

    async def read(self, size):
        if not size:
            return b""
        while True:
            if not self.buffer:
                part = anext(self.parts, b"")
                if self.decoder:
                    # aiocsv's C iterator doesn't forward throw() to a suspended
                    # read. Give asyncio a task it can cancel to unwind the HTTP
                    # stream before the import finishes cleaning up.
                    part = asyncio.ensure_future(part)
                self.buffer = memoryview(await part)
            if not self.buffer:
                if self.preview and self.info.get("truncated"):
                    raise _PreviewEnd
                return self.decoder.decode(b"", final=True) if self.decoder else b""
            data = bytes(self.buffer[:size])
            self.buffer = self.buffer[size:]
            self.since_row += len(data)
            if self.since_row > MAX_ROW_BYTES:
                raise ImportProblem("A record exceeds the import size limit.")
            if self.decoder:
                data = self.decoder.decode(data)
            if data:
                return data


def _csv_delimiter(sample):
    # Lists inside a cell can contain more separators than the file itself.
    # Prefer a delimiter that splits the header and fits the sampled records.
    text = sample.decode("utf-8", errors="replace")
    candidates = {}
    for delimiter in (",", ";"):
        reader = csv.reader(
            io.StringIO(text, newline=""), delimiter=delimiter, strict=True
        )
        with suppress(csv.Error):  # A quoted record may extend past the sample.
            width = len(next(reader, []))
            if width > 1:
                candidates[delimiter] = False
                candidates[delimiter] = all(len(row) == width for row in reader if row)
    if len(candidates) == 1:
        return next(iter(candidates))
    if len(candidates) == 2 and candidates[","] != candidates[";"]:
        return "," if candidates[","] else ";"
    # Keep Datasette Lite's five-line heuristic for ambiguous samples.
    return ";" if sample.count(b";") > sample.count(b",") else ","


async def _delimited(stream, format, info):
    delimiter = "\t" if format == "tsv" else info.get("delimiter")
    if not delimiter:
        sample = bytearray()
        lines = returns = 0
        async for part in stream.parts:
            sample.extend(part)
            lines += part.count(b"\n")
            returns += part.count(b"\r")
            if max(lines, returns) >= 5 or len(sample) >= 1024 * 1024:
                break
        stream.buffer = memoryview(sample)
        newline = b"\n" if lines else b"\r"
        head = newline.join(sample.split(newline, 5)[:5])
        delimiter = _csv_delimiter(head)
    info["delimiter"] = delimiter
    stream.decoder = codecs.getincrementaldecoder("utf-8")(
        errors="ignore" if delimiter == ";" else "strict"
    )
    # aiocsv copies csv's process-wide field limit at construction time.
    old_limit = csv.field_size_limit(MAX_ROW_BYTES)
    try:
        reader = aiocsv.AsyncDictReader(stream, delimiter=delimiter, strict=True)
    finally:
        csv.field_size_limit(old_limit)
    async for row in reader:
        if None in row:
            raise ImportProblem(
                "A row has more fields than the header. Check the CSV or TSV format."
            )
        yield row


async def _events(stream):
    """Feed ijson incrementally and distinguish early preview closure from EOF."""
    ready = ijson.sendable_list()
    parser = ijson.basic_parse_coro(ready, multiple_values=True, use_float=True)
    try:
        while data := await stream.read(16384):
            try:
                parser.send(data)
            except ijson.JSONError:
                # An error after row twenty in this chunk is outside the preview.
                for event in ready:
                    yield event
                raise
            for event in ready:
                yield event
            ready.clear()
        parser.close()  # Check for an incomplete document at real EOF.
        for event in ready:
            yield event
    finally:
        with suppress(ijson.JSONError):
            parser.close()


async def _value(events, first, stream, *, skip=False):
    """Consume exactly one JSON value. Skip unselected subtrees without building them."""
    if first[0] not in ("start_map", "start_array"):
        return first[1]
    builder = ijson.ObjectBuilder()
    if not skip:
        builder.event(*first)
    depth = 1
    async for event, value in events:
        if event in ("start_map", "start_array"):
            depth += 1
            if depth > 128:
                raise ImportProblem("The JSON is nested too deeply.")
        elif event in ("end_map", "end_array"):
            depth -= 1
        if skip:
            stream.since_row = 0
        else:
            builder.event(event, value)
        if not depth:
            return builder.value


async def _objects(events, stream, *, keyed=False):
    """Read an array's objects or an object's keyed records."""
    async for event, value in events:
        if event == ("end_map" if keyed else "end_array"):
            return
        key = value
        first = await anext(events) if keyed else (event, value)
        if first[0] != "start_map":
            raise ImportProblem("Each JSON row must be an object.")
        row = await _value(events, first, stream)
        if keyed:
            row["_key"] = key
        yield row


async def _detect_object(events, stream, info):
    """Inspect a bounded first object to disambiguate wrappers, keyed data and NDJSON."""
    doc = {}
    complete = False
    next_document = None
    try:
        async for event, key in events:
            if event == "end_map":
                complete = True
                next_document = await anext(events, None)
                break
            first = await anext(events)
            if first[0] == "start_array":
                items = doc[key] = []
                async for item in events:
                    if item[0] == "end_array":
                        break
                    items.append(await _value(events, item, stream))
                    if len(items) == PREVIEW_ROWS and all(
                        isinstance(r, dict) for r in items
                    ):
                        info.update(mode="nested", json_key=key)
                        for row in items:
                            yield row
                        async for row in _objects(events, stream):
                            yield row
                        return
            else:
                doc[key] = await _value(events, first, stream)
                if len(doc) == PREVIEW_ROWS and all(
                    isinstance(r, dict) for r in doc.values()
                ):
                    info.update(mode="keyed", pk="_key")
                    for name, row in doc.items():
                        yield dict(row, _key=name)
                    async for row in _objects(events, stream, keyed=True):
                        yield row
                    return
    except _PreviewEnd:
        pass

    # A second document makes this NDJSON, even if the first looked keyed.
    if next_document is not None:
        info["mode"] = "ndjson"
        yield doc
        async for row in _documents(events, stream, next_document):
            yield row
    elif doc and all(isinstance(r, dict) for r in doc.values()):
        info.update(mode="keyed", pk="_key")
        for name, row in doc.items():
            yield dict(row, _key=name)
    else:
        arrays = {
            key: items
            for key, items in doc.items()
            if isinstance(items, list)
            and items
            and all(isinstance(r, dict) for r in items)
        }
        if arrays:
            key = max(arrays, key=lambda k: len(arrays[k]))
            info.update(mode="nested", json_key=key)
            for row in arrays[key]:
                yield row
        elif complete:
            info["mode"] = "ndjson"
            yield doc


async def _documents(events, stream, first):
    while first is not None:
        if first[0] != "start_map":
            raise ImportProblem("Each JSON row must be an object.")
        yield await _value(events, first, stream)
        first = await anext(events, None)


async def _json_rows(stream, info, json_key):
    # Use event depth, not dotted ijson prefixes. A JSON key can contain dots.
    events = _events(stream)
    first = await anext(events, None)
    if first is None:
        return
    mode = info.get("mode")
    key = json_key if json_key is not None else info.get("json_key")
    if key is not None:
        mode = "nested"
    if first[0] == "start_array" and mode in (None, "array"):
        info["mode"] = "array"
        async for row in _objects(events, stream):
            yield row
    elif first[0] != "start_map" or mode == "array":
        raise ImportProblem("Expected a JSON object or array of objects.")
    elif mode == "nested":
        info.update(mode=mode, json_key=key)
        found = False
        async for event, name in events:
            if event == "end_map":
                break
            start = await anext(events)
            if name != key:
                await _value(events, start, stream, skip=True)
                continue
            if found or start[0] != "start_array":
                raise ImportProblem("Expected a single array at the selected JSON key.")
            found = True
            async for row in _objects(events, stream):
                yield row
        if not found:
            raise ImportProblem("The selected JSON key was not found.")
    elif mode == "keyed":
        async for row in _objects(events, stream, keyed=True):
            yield row
    elif mode == "ndjson":
        async for row in _documents(events, stream, first):
            yield row
    else:
        async for row in _detect_object(events, stream, info):
            yield row
        return
    if await anext(events, None) is not None:
        raise ImportProblem("Unexpected data after the JSON document.")


async def read_rows(chunks, *, format, info, preview=False, json_key=None):
    """Record the detected dialect or JSON layout in info for the full import."""
    stream = _Stream(_parts(chunks, info, preview), info, preview)
    if format == "json":
        rows = _json_rows(stream, info, json_key)
    elif format in ("csv", "tsv"):
        rows = _delimited(stream, format, info)
    else:
        raise ImportProblem("Expected CSV, TSV or JSON.")
    count = 0
    try:
        async for row in rows:
            stream.since_row = 0
            count += 1
            if preview and count == PREVIEW_ROWS:
                info["truncated"] = True
                yield row
                return
            yield row
    except _PreviewEnd:
        return
    except (ijson.JSONError, csv.Error, UnicodeError, OverflowError, ValueError):
        raise ImportProblem(
            "The source is not valid UTF-8 data in the selected format."
        ) from None
