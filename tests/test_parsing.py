import asyncio
import codecs
import json

import pytest

from datasette_import_from_url.errors import ImportProblem
from datasette_import_from_url.parsing import read_rows

pytestmark = pytest.mark.asyncio


async def chunks(data, size=1):
    for i in range(0, len(data), size):
        yield data[i : i + size]


async def test_cancelling_csv_read_closes_blocked_download():
    waiting = asyncio.Event()
    closed = asyncio.Event()

    async def download():
        try:
            yield b"name,number\nA,1\n"
            waiting.set()
            await asyncio.Event().wait()
        finally:
            closed.set()

    rows = read_rows(download(), format="csv", info={"delimiter": ","})
    assert await anext(rows) == {"name": "A", "number": "1"}
    pending = asyncio.create_task(anext(rows))
    await asyncio.wait_for(waiting.wait(), timeout=2)
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert closed.is_set()


async def parse(data, info, format="json", *, preview=True, size=1, json_key=None):
    return [
        row
        async for row in read_rows(
            chunks(data, size),
            info=info,
            format=format,
            preview=preview,
            json_key=json_key,
        )
    ]


@pytest.mark.parametrize(
    "format, delimiter, source, expected",
    [
        (
            "csv",
            ",",
            'a,b\r\n1,"Café\r\n""hi"""\r\n\r\n2',
            [{"a": "1", "b": 'Café\r\n"hi"'}, {"a": "2", "b": None}],
        ),
        (
            "csv",
            ";",
            "city;population\nParis;2100000\nLyon;520000",
            [
                {"city": "Paris", "population": "2100000"},
                {"city": "Lyon", "population": "520000"},
            ],
        ),
        (
            "tsv",
            "\t",
            "city\tpopulation\nParis, France\t2100000\n",
            [{"city": "Paris, France", "population": "2100000"}],
        ),
    ],
)
async def test_delimited(format, delimiter, source, expected):
    info = {}
    data = codecs.BOM_UTF8 + source.encode()
    assert await parse(data, info, format) == expected
    assert info == {"delimiter": delimiter}
    assert await parse(data, info, format, preview=False) == expected


@pytest.mark.parametrize("delimiter, inside", [(",", ";"), (";", ",")])
async def test_lists_in_cells_do_not_determine_delimiter(delimiter, inside):
    places = (inside + " ").join(["Belfast", "Dubrovnik", "Fort Ricasoli"] * 10)
    data = (
        f"qid{delimiter}name{delimiter}places\r\n"
        f"Q1{delimiter}One{delimiter}\r\n"
        f"Q2{delimiter}Two{delimiter}{places}\r\n"
    ).encode()
    info = {}
    rows = await parse(data, info, "csv")
    assert info["delimiter"] == delimiter
    assert rows[1] == {"qid": "Q2", "name": "Two", "places": places}
    assert await parse(data, info, "csv", preview=False, size=1024) == rows


async def test_ambiguous_header_uses_first_five_physical_lines():
    data = b"a,b;c\n" + b"1,2\n" * 4 + b"3,;;;;;;;\n"
    info = {}
    assert (await parse(data, info, "csv", size=1024))[-1] == {
        "a": "3",
        "b;c": ";;;;;;;",
    }


async def test_quoted_header_ignores_embedded_semicolons():
    data = b'key,"places; nearby; attractions"\n1,a;b;c;d;e\n2,f;g;h;i;j\n'
    info = {}
    rows = await parse(data, info, "csv")
    assert rows[0] == {"key": "1", "places; nearby; attractions": "a;b;c;d;e"}


@pytest.mark.parametrize(
    "doc, expected, expected_info",
    [
        (
            '[{"a": 1, "b": true}, {"a": 2.5, "c": [null, "café"]}]',
            [{"a": 1, "b": True}, {"a": 2.5, "c": [None, "café"]}],
            {"mode": "array"},
        ),
        (
            '{"meta":{"count":2}, "short":[{"n":0}], "rows":[{"n":1},{"n":2}], "mixed":[{}, {}, 1]}',
            [{"n": 1}, {"n": 2}],
            {"mode": "nested", "json_key": "rows"},
        ),
        (
            '{"items":[{"x":1}], "other":[{"x":2}]}',
            [{"x": 1}],
            {"mode": "nested", "json_key": "items"},
        ),
        (
            '{"one":{"a":true,"_key":"other"},"two":{"b":true}}',
            [{"a": True, "_key": "one"}, {"b": True, "_key": "two"}],
            {"mode": "keyed", "pk": "_key"},
        ),
        ('{"a":{"b":2}}\n\n{"c":3}\n', [{"a": {"b": 2}}, {"c": 3}], {"mode": "ndjson"}),
        ('{"a": 1}', [{"a": 1}], {"mode": "ndjson"}),
    ],
)
async def test_json_variants(doc, expected, expected_info):
    info = {}
    data = codecs.BOM_UTF8 + doc.encode()
    assert await parse(data, info) == expected
    assert info == expected_info
    assert await parse(data, info, preview=False) == expected


async def test_explicit_array_with_dots():
    data = b'{"a":{"b":[{"wrong":1}]}, "a.b":[{"ok":1}], "longer":[{},{}]}'
    info = {}
    assert await parse(data, info, json_key="a.b") == [{"ok": 1}]
    assert info == {"mode": "nested", "json_key": "a.b"}
    assert await parse(data, info, preview=False) == [{"ok": 1}]
    with pytest.raises(ImportProblem):
        await parse(data, {}, json_key="missing")


@pytest.mark.parametrize(
    "format, data, mode",
    [
        ("csv", b"a,b\n" + b"1,2\n" * 20, None),
        ("json", b"[" + b'{"a":1},' * 20, "array"),
        ("json", b'{"short":[{}],"rows":[' + b'{"a":1},' * 20, "nested"),
        ("json", b"{" + b"".join(b'"%d":{"a":1},' % i for i in range(20)), "keyed"),
        ("json", b'{"a":1}\n' * 20, "ndjson"),
    ],
)
async def test_stops_immediately_at_twenty(format, data, mode):
    async def source():
        yield data
        pytest.fail("Read beyond the twentieth record")

    info = {}
    rows = [
        row async for row in read_rows(source(), format=format, info=info, preview=True)
    ]
    assert len(rows) == 20
    assert info.get("mode") == mode
    assert info["truncated"]


@pytest.mark.parametrize(
    "format, data, expected",
    [
        ("csv", b"a,b\n1,2\n3,4", [{"a": "1", "b": "2"}]),
        ("csv", b'a,b\n1,2\n3,"\n4', [{"a": "1", "b": "2"}]),
        ("csv", b"a,b\n1,2\n3,\xc3", [{"a": "1", "b": "2"}]),
        ("json", b'[{"a":1},{"b":', [{"a": 1}]),
        ("json", b'{"a":1}\n{"b":', [{"a": 1}]),
        ("json", b'{"data":[{"a":1},{"b":', [{"a": 1}]),
        ("json", b'{"x":{"a":1},"y":{"b":', [{"_key": "x", "a": 1}]),
    ],
)
async def test_drops_partial_last_record(format, data, expected):
    info = {}

    async def source():
        yield data[:3]
        info["truncated"] = True
        yield data[3:]
        pytest.fail("Read beyond byte limit")

    assert [
        row async for row in read_rows(source(), format=format, info=info, preview=True)
    ] == expected


@pytest.mark.parametrize(
    "data",
    [
        [{"n": i} for i in range(100)],
        {"rows": [{"n": i} for i in range(100)]},
        {str(i): {"n": i} for i in range(100)},
    ],
)
async def test_import_reuses_preview_and_streams(data):
    raw = json.dumps(data).encode()
    info = {}
    assert len(await parse(raw, info, size=37)) == 20
    reads = 0

    async def source():
        nonlocal reads
        async for part in chunks(raw, size=37):
            reads += 1
            yield part

    rows = read_rows(source(), format="json", info=info)
    assert (await anext(rows))["n"] == 0
    assert reads == 1
    assert [r["n"] async for r in rows] == list(range(1, 100))


@pytest.mark.parametrize(
    "format, data",
    [
        ("json", b'[{"a":1},secret]'),
        ("json", b'[{"secret":1}'),
        ("json", b'[1, "secret"]'),
        ("csv", b"a,b\n1,2,secret"),
        ("csv", b"a;b\n1;2;secret"),
        ("csv", b'a,b\n1,"secret'),
        ("csv", b"a,b\n1,secret\xff"),
    ],
)
async def test_bad_input_redacted(format, data):
    with pytest.raises(ImportProblem) as exc:
        await parse(data, {}, format, preview=False)
    assert "secret" not in str(exc.value)


async def test_preview_ignores_parse_errors_after_twentieth_record():
    data = b"[" + b'{"a":1},' * 20 + b"garbage"
    info = {}
    assert len(await parse(data, info, size=1024)) == 20
    with pytest.raises(ImportProblem):
        await parse(data, info, size=1024, preview=False)


async def test_skip_metadata_without_buffering(monkeypatch):
    monkeypatch.setattr("datasette_import_from_url.parsing.MAX_ROW_BYTES", 256)
    data = b'{"metadata":[' + b'{"x":1},' * 1000 + b'{}],"rows":[{"ok":1}]}'
    assert await parse(data, {}, json_key="rows", size=32) == [{"ok": 1}]


@pytest.mark.parametrize(
    "format, data",
    [
        ("csv", b"a,b\n1," + b"x" * 500),
        ("json", b'[{"a":"' + b"x" * 500 + b'"}]'),
        ("json", b'[{"a":' + b"[" * 200 + b"]" * 200 + b"}]"),
    ],
)
async def test_record_limits(monkeypatch, format, data):
    monkeypatch.setattr("datasette_import_from_url.parsing.MAX_ROW_BYTES", 256)
    with pytest.raises(ImportProblem):
        await parse(data, {}, format, preview=False, size=32)
