import asyncio
import json
from contextlib import asynccontextmanager

import pytest
import pytest_asyncio
from datasette.app import Datasette
from datasette.resources import TableResource

from datasette_import_from_url import BASE, jobs, source, writer

pytestmark = pytest.mark.asyncio
ROOT = {"id": "root"}
EDITOR = {"id": "editor"}
APPENDER = {"id": "appender"}
REQUEST = {
    "database": "data",
    "url": "https://example.org/sensitive/path/cities.v1.csv?signature=abc",
    "headers": {"Authorization": "Bearer opaque_value"},
}


@pytest_asyncio.fixture
async def ds(tmp_path):
    path = tmp_path / "data.db"
    path.touch()
    ds = Datasette(
        [str(path)],
        internal=str(tmp_path / "internal.db"),
        config={
            "databases": {
                "data": {
                    "permissions": {
                        "import-from-url": {
                            "id": ["root", "editor", "fetch-only", "appender"]
                        },
                        "create-table": {"id": ["root", "editor", "write-only"]},
                        "insert-row": {"id": ["root", "editor", "write-only"]},
                    },
                    "tables": {
                        "cities": {
                            "permissions": {
                                "insert-row": {
                                    "id": ["root", "editor", "write-only", "appender"]
                                }
                            }
                        }
                    },
                }
            }
        },
    )
    ds.root_enabled = True
    await ds.start_background_tasks()
    db = ds.get_database("data")
    await db.execute_write("create table cities (id integer primary key, name text)")
    await db.execute_write("insert into cities values (1, 'Old')")
    await ds.refresh_schemas()
    try:
        yield ds
    finally:
        await ds.invoke_shutdown()


@pytest.fixture
def download(monkeypatch):
    state = {"data": b"id,name,skip\n1,London,x\n2,Tokyo,y\n", "requests": []}

    @asynccontextmanager
    async def open_source(url, headers, *, preview, info, follow_redirects=True):
        state["requests"].append((url, headers, preview))
        if not preview and "length" in state:
            info["content_length"] = state["length"]

        async def chunks():
            if not preview and "wait" in state:
                await state["wait"].wait()
            data = state["data"]
            size = state.get("size", len(data) or 1)
            for i in range(0, len(data), size):
                if i and not preview and "resume" in state:
                    state["paused"].set()
                    await state["resume"].wait()
                yield data[i : i + size]

        try:
            yield chunks(), "text/plain"
        finally:
            if not preview:
                state["closed"] = True

    monkeypatch.setattr(source, "open_source", open_source)
    return state


async def preview(ds, body=REQUEST, actor=ROOT):
    response = await ds.client.post(BASE + "/preview", json=body, actor=actor)
    assert response.status_code == 200, response.text
    assert "no-store" in response.headers["cache-control"]
    return response.json()


def confirmation(result, body=REQUEST):
    columns = result["target_columns"] or result["columns"]
    return dict(
        body,
        token=result["token"],
        table_name=result["table_name"],
        columns=[
            {"name": c["name"], "source": c["name"], "type": c["type"]} for c in columns
        ],
        pk=result["pk"] if body.get("table") is None else None,
    )


async def start(ds, data, actor=ROOT):
    response = await ds.client.post(BASE + "/start", json=data, actor=actor)
    assert response.status_code == 202, response.text
    return response.json()["status_url"]


async def finish(ds, status_url, actor=ROOT):
    async with asyncio.timeout(5):
        while True:
            response = await ds.client.get(status_url, actor=actor)
            assert response.status_code == 200, response.text
            if response.json()["status"] in (
                "completed",
                "stopped",
                "failed",
                "cancelled",
            ):
                return response.json()
            await asyncio.sleep(0.01)


async def test_plugin_is_installed(ds):
    response = await ds.client.get("/-/plugins.json")
    assert "datasette-import-from-url" in {p["name"] for p in response.json()}


@pytest.mark.parametrize(
    "actor,allowed",
    [
        (ROOT, True),
        (EDITOR, True),
        ({"id": "write-only"}, False),
        ({"id": "fetch-only"}, False),
        (None, False),
    ],
)
async def test_action_menus_and_permissions(ds, download, actor, allowed):
    for table, description in (
        (None, "Create a new table from CSV, TSV or JSON."),
        ("cities", "Add rows to this table from CSV, TSV or JSON."),
    ):
        page = await ds.client.get("/data" + ("/cities" if table else ""), actor=actor)
        assert page.status_code == 200
        assert ("data-import-from-url=" in page.text) == allowed
        assert (description in page.text) == allowed
        response = await ds.client.post(
            BASE + "/preview", json=dict(REQUEST, table=table), actor=actor
        )
        assert response.status_code == (200 if allowed else 403)
    assert len(download["requests"]) == (2 if allowed else 0)


async def test_history_upgrade(ds):
    def upgrade(conn):
        conn.execute(
            "create table import_from_url_history (database_name text, "
            "staging_table text, finished_at text)"
        )
        conn.execute(
            "insert into import_from_url_history (database_name) values ('old')"
        )
        jobs._setup_history(conn)
        jobs._setup_history(conn)
        return tuple(
            conn.execute(
                "select database_name, bytes_read, content_length from import_from_url_history"
            ).fetchone()
        )

    assert await ds.get_database("data").execute_write_fn(upgrade) == ("old", 0, None)


async def test_download_progress_before_first_batch(ds, download):
    # Count raw bytes even when the first chunk splits a UTF-8 character.
    first = b"\xef\xbb\xbfid,city\n1,Bogot\xc3"
    data = first + b"\xa1\n2,Lima\n"
    download.update(
        data=data,
        length=len(data),
        size=len(first),
        paused=asyncio.Event(),
        resume=asyncio.Event(),
    )
    url = await start(ds, confirmation(await preview(ds)))
    try:
        await asyncio.wait_for(download["paused"].wait(), timeout=3)
        status = (await ds.client.get(url, actor=ROOT)).json()
        assert status["status"] == "running"
        assert status["bytes_read"] == len(first)
        assert status["content_length"] == len(data)
        assert status["row_count"] == 0 and "staging_url" not in status
        # No committed rows to keep yet. The download should continue.
        response = await ds.client.post(url + "/stop", json={}, actor=ROOT)
        assert response.status_code == 409
    finally:
        download["resume"].set()
    result = await finish(ds, url)
    assert result["status"] == "completed" and result["row_count"] == 2
    assert result["bytes_read"] == result["content_length"] == len(data)


@pytest.mark.parametrize("length", [0, 1, 2**64])
async def test_unusable_length_is_ignored(ds, download, length):
    download["length"] = length
    result = await finish(ds, await start(ds, confirmation(await preview(ds))))
    assert result["status"] == "completed" and result["row_count"] == 2
    assert "content_length" not in result


async def test_background_import_and_redaction(ds, download):
    download["wait"] = asyncio.Event()
    result = await preview(ds, actor=EDITOR)
    assert result["table_name"] == "cities_1"
    data = confirmation(result)
    data["pk"] = "id"
    data["columns"].pop()
    data["columns"][1]["name"] = "city"
    url = await start(ds, data, EDITOR)
    assert (await ds.client.get(url, actor=ROOT)).status_code == 404
    assert (await ds.client.get(url, actor=EDITOR)).json()["status"] in (
        "running",
        "pending",
    )
    assert not await ds.get_database("data").table_exists("cities_1")
    download["wait"].set()
    assert await finish(ds, url, EDITOR) == {
        "status": "completed",
        "row_count": 2,
        "table_name": "cities_1",
        "format": "csv",
        "source_origin": "https://example.org",
        "table_url": "/data/cities_1",
        "error": None,
    }
    assert download["requests"] == [
        (REQUEST["url"], REQUEST["headers"], p) for p in (True, False)
    ]
    db = ds.get_database("data")
    assert await db.primary_keys("cities_1") == ["id"]
    assert list((await db.execute("select * from cities_1 order by id")).dicts()) == [
        {"id": 1, "city": "London"},
        {"id": 2, "city": "Tokyo"},
    ]
    row = (
        await ds.get_internal_database().execute(
            "select * from import_from_url_history"
        )
    ).first()
    assert row["actor_id"] == "editor" and row["operation"] == "create"
    assert row["finished_at"] and row["source_origin"] == "https://example.org"
    raw = (
        json.dumps(dict(row)) + (await ds.client.get("/-/tasks.json", actor=ROOT)).text
    )
    for secret in ("opaque_value", "sensitive", "signature=abc"):
        assert secret not in raw


async def test_upsert_requires_update(ds, download):
    body = dict(REQUEST, table="cities")
    result = await preview(ds, body, EDITOR)
    assert not result["can_upsert"]
    data = confirmation(result, body)
    response = await ds.client.post(
        BASE + "/start", json=dict(data, upsert=True), actor=EDITOR
    )
    assert response.status_code == 403
    result = await preview(ds, body)
    assert result["can_upsert"]
    data = confirmation(result, body)
    failed = await finish(ds, await start(ds, data))
    assert failed["status"] == "failed" and "duplicate" in failed["error"]
    db = ds.get_database("data")
    assert list((await db.execute("select * from cities")).dicts()) == [
        {"id": 1, "name": "Old"}
    ]
    assert (await finish(ds, await start(ds, dict(data, upsert=True))))[
        "status"
    ] == "completed"
    assert list((await db.execute("select * from cities order by id")).dicts()) == [
        {"id": 1, "name": "London"},
        {"id": 2, "name": "Tokyo"},
    ]


async def test_bound_preview_and_column_validation(ds, download):
    data = confirmation(await preview(ds))
    for changes in (
        {"url": "https://example.org/other"},
        {"headers": {}},
        {"token": "invalid"},
        {"pk": "missing"},
        {"table_name": "CITIES"},
        {"columns": [{"name": "n", "source": "id", "type": "unknown"}]},
        {"columns": [{"name": "n", "source": "unknown", "type": "text"}]},
    ):
        res = await ds.client.post(
            BASE + "/start", actor=ROOT, json=dict(data, **changes)
        )
        assert res.status_code == 400, res.text
    assert (
        await ds.client.post(BASE + "/start", actor=EDITOR, json=data)
    ).status_code == 400
    assert len(download["requests"]) == 1
    download["data"] = b"id,name,skip\n1,Changed,x\n"
    status = await finish(ds, await start(ds, data))
    assert status["status"] == "failed" and "changed" in status["error"]
    assert not await ds.get_database("data").table_exists("cities_1")


@pytest.mark.parametrize(
    "content,expected,options",
    [
        (b'\xef\xbb\xbf  [{"a":1.4}]', [{"a": 1.4}], {}),
        (b"a\tb\n1\tTwo", [{"a": 1, "b": "Two"}], {}),
        (b'{"a":1}\n{"a":2}', [{"a": 1}, {"a": 2}], {}),
        (b'{"abc":{"v":true}}', [{"_key": "abc", "v": 1}], {}),
        (b'{"x":[{"k":1}],"y":[{"k":2},{"k":3}]}', [{"k": 2}, {"k": 3}], {}),
        (b'{"x":[{"k":1}],"y":[{"k":2},{"k":3}]}', [{"k": 1}], {"json_key": "x"}),
    ],
)
async def test_format_round_trip(ds, download, content, expected, options):
    download.update(data=content, size=1)
    body = dict(REQUEST, url="https://example.org/items", **options)
    data = confirmation(await preview(ds, body), body)
    status = await finish(ds, await start(ds, data))
    assert status["status"] == "completed", status
    db = ds.get_database("data")
    assert await db.primary_keys("items") == [data["pk"] or "id"]
    if data["pk"] is None:
        expected = [dict(id=i, **row) for i, row in enumerate(expected, 1)]
    assert list((await db.execute("select * from items")).dicts()) == expected


async def test_automatic_key_survives_vacuum(ds, download):
    download["data"] = b"id,name\n42,A\n42,B\n42,C\n"
    data = confirmation(await preview(ds))
    data.pop("pk")
    status = await finish(ds, await start(ds, data))
    assert status["status"] == "completed", status
    db = ds.get_database("data")
    assert await db.primary_keys("cities_1") == ["id_"]
    assert (await db.table_column_details("cities_1"))["id_"].type == "INTEGER"
    await db.execute_write("delete from cities_1 where name='B'")
    await db.execute_write("vacuum", transaction=False)
    assert list((await db.execute("select * from cities_1 order by id_")).dicts()) == [
        {"id_": 1, "id": 42, "name": "A"},
        {"id_": 3, "id": 42, "name": "C"},
    ]


async def test_append_keeps_existing_table_without_primary_key(ds, download):
    db = ds.get_database("data")
    await db.execute_write("create table places (name text)")
    body = dict(REQUEST, table="places")
    result = await preview(ds, body)
    assert not result["can_upsert"]
    status = await finish(ds, await start(ds, confirmation(result, body)))
    assert status["status"] == "completed", status
    assert await db.primary_keys("places") == []
    assert await db.table_columns("places") == ["name"]
    assert (await db.execute("select count(*) from places")).single_value() == 2


async def test_late_json_fields(ds, download):
    download["data"] = json.dumps(
        [{"a": i} for i in range(25)] + [{"a": 25, "ID": 42, "id_": "late"}]
    ).encode()
    body = dict(REQUEST, url="https://example.org/items.json")
    result = await preview(ds, body)
    assert result["limited"] and len(result["rows"]) == 20
    status = await finish(ds, await start(ds, confirmation(result, body)))
    assert status["row_count"] == 26, status
    db = ds.get_database("data")
    assert await db.primary_keys("items") == ["id__"]
    assert tuple(
        (await db.execute("select id__, ID, id_ from items where a=25")).first()
    ) == (26, 42, "late")


async def test_geojson_feature_collection(ds, download):
    features = [
        {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [-118.24, 34.05]},
            "properties": {"name": f"Location {i}", "films": ["A", "B"]},
        }
        for i in range(64)
    ]
    download.update(
        data=json.dumps({"type": "FeatureCollection", "features": features}).encode(),
        size=113,
    )
    body = dict(REQUEST, url="https://example.org/filming-locations.geojson")
    result = await preview(ds, body)
    assert result["json_key"] == "features"
    assert result["rows"] == features[:20]
    status = await finish(ds, await start(ds, confirmation(result, body)))
    assert status["status"] == "completed"
    assert status["row_count"] == len(features)
    rows = await ds.get_database("data").execute(
        'select * from "filming-locations" order by id'
    )
    assert [
        {
            "type": row["type"],
            "geometry": json.loads(row["geometry"]),
            "properties": json.loads(row["properties"]),
        }
        for row in rows
    ] == features


async def test_unpack_candidates_and_types(ds, download):
    rows = [
        {
            "details": {"price": 2, "active": True, "code": "004", "mixed": 3},
            "metadata": '{"name":"A"}',
            "mixed": {"a": 1},
            "invalid": '{"a":1}',
            "invalid_escape": r'{"\ud800":"a"}',
            "not_finite": '{"a":1e9999}',
            "not_json": '{"a":NaN}',
            "empty": {},
            "array": [{"a": 1}],
        },
        {
            "details": {"price": 2.5, "mixed": "b", "nested": {"a": 1}, "tags": []},
            "metadata": "  ",
            "mixed": 3,
            "invalid": '{"a":',
        },
        {"details": None, "metadata": '{"rank":1,"name":null}'},
        {"metadata": "null"},
    ]
    download["data"] = json.dumps(rows).encode()
    body = dict(REQUEST, format="json")
    result = await preview(ds, body)
    assert result["rows"] == rows
    assert result["unpack"] == {
        "details": {
            "price": "float",
            "active": "integer",
            "code": "text",
            "mixed": "text",
            "nested": "text",
            "tags": "text",
        },
        "metadata": {"name": "text", "rank": "integer"},
    }


async def test_unpack_selected_keys(ds, download):
    key = 'product."code"'
    rows = [
        {
            "item": {key: "001", "tags": ["a", "b"]},
            "item.tags": "literal",
            "store": {"tags": {"priority": 3}},
        },
        {"item": {key: "002"}},
    ]
    rows.extend({"item": {key: f"{i:03}"}} for i in range(3, 21))
    rows.append({"item": {key: "021", "late": True}})
    download.update(data=json.dumps(rows).encode(), size=7)
    body = dict(REQUEST, url="https://example.org/products.json")
    data = confirmation(await preview(ds, body), body)
    data["pk"] = "code"
    data["columns"] = [
        {"source": "item", "name": "raw", "type": "text"},
        {"source": "item", "key": key, "name": "code", "type": "text"},
        {"source": "item", "key": "tags", "name": "labels", "type": "text"},
        {"source": "item.tags", "name": "literal", "type": "text"},
        {"source": "store", "key": "tags", "name": "flags", "type": "text"},
    ]
    status = await finish(ds, await start(ds, data))
    assert status["status"] == "completed", status
    db = ds.get_database("data")
    assert await db.primary_keys("products") == ["code"]
    assert await db.table_columns("products") == [c["name"] for c in data["columns"]]
    products = await db.execute("select * from products order by code")
    first, second, *_, last = products.dicts()
    assert json.loads(first["labels"]) == ["a", "b"]
    assert json.loads(first["flags"]) == {"priority": 3}
    assert first["literal"] == "literal" and first["code"] == "001"
    assert second["labels"] is None and second["flags"] is None
    assert json.loads(last["raw"]) == rows[-1]["item"]


@pytest.mark.parametrize("fmt,delimiter", [("csv", b","), ("tsv", b"\t")])
async def test_unpack_delimited_upsert(ds, download, fmt, delimiter):
    content = b'id,payload\n1,"{""city"":""London""}"\n2,"{""city"":""Tokyo""}"\n3,\n'
    download.update(data=content.replace(b",", delimiter), size=1)
    body = dict(REQUEST, table="cities", format=fmt)
    result = await preview(ds, body)
    assert result["unpack"] == {"payload": {"city": "text"}}
    data = confirmation(result, body)
    data["upsert"] = True
    data["columns"][1].update(source="payload", key="city")
    status = await finish(ds, await start(ds, data))
    assert status["status"] == "completed", status
    rows = await ds.get_database("data").execute("select * from cities order by id")
    assert [tuple(row) for row in rows] == [(1, "London"), (2, "Tokyo"), (3, None)]


async def test_unpack_requires_previewed_keys(ds, download):
    download["data"] = b'[{"x":{"a":1},"y":{"b":2}}]'
    body = dict(REQUEST, format="json")
    data = confirmation(await preview(ds, body), body)
    column = {"source": "x", "key": "a", "name": "a", "type": "integer"}
    for columns in (
        [dict(column, key="b")],
        [column, dict(column, name="duplicate")],
    ):
        response = await ds.client.post(
            BASE + "/start", actor=ROOT, json=dict(data, columns=columns)
        )
        assert response.status_code == 400
    assert len(download["requests"]) == 1


async def test_unpack_late_invalid_object_rolls_back(ds, download):
    rows = [{"id": i, "payload": {"city": "Changed"}} for i in range(1, 1002)]
    rows.append({"id": 1002, "payload": "private malformed value"})
    download.update(data=json.dumps(rows).encode(), size=512)
    body = dict(REQUEST, table="cities", format="json")
    data = confirmation(await preview(ds, body), body)
    data["upsert"] = True
    data["columns"][1].update(source="payload", key="city")
    status = await finish(ds, await start(ds, data))
    assert status["status"] == "failed"
    assert "private" not in status["error"]
    rows = await ds.get_database("data").execute("select * from cities")
    assert [tuple(row) for row in rows] == [(1, "Old")]


@pytest.mark.parametrize("name_taken", [False, True])
async def test_stop_and_keep_new_table(ds, download, monkeypatch, name_taken):
    monkeypatch.setattr(writer, "BATCH_ROWS", 2)
    # Two batches have committed. The fifth row is buffered in memory and
    # the sixth hasn't arrived. The last progress report may be behind.
    first = b"id,name\n1,London\n2,Tokyo\n3,Rome\n4,Lima\n5,Paris\n"
    download.update(
        data=first + b"6,Berlin\n",
        size=len(first),
        paused=asyncio.Event(),
        resume=asyncio.Event(),
    )
    data = confirmation(await preview(ds, actor=EDITOR))
    data.update(table_name="towns", pk="id", metadata={"title": "Town names"})
    url = await start(ds, data, EDITOR)
    await asyncio.wait_for(download["paused"].wait(), timeout=3)
    db = ds.get_database("data")
    if name_taken:
        await db.execute_write("create table towns (original text)")
    assert (await ds.client.get(url + "/stop", actor=EDITOR)).status_code == 405
    assert (
        await ds.client.post(url + "/stop", data={"x": "y"}, actor=EDITOR)
    ).status_code == 415
    assert (await ds.client.post(url + "/stop", json={}, actor=ROOT)).status_code == 404
    response = await ds.client.post(url + "/stop", json={}, actor=EDITOR)
    assert response.status_code == 202 and response.json()["status"] == "stopping"
    # Once the choice is accepted, neither a retry nor discard can override it.
    for action in ("stop", "cancel"):
        response = await ds.client.post(f"{url}/{action}", json={}, actor=EDITOR)
        assert response.status_code == 409

    result = await finish(ds, url, EDITOR)
    assert download["closed"] and not download["resume"].is_set()
    assert set(await db.table_names()) == {"cities", "towns"}
    metadata = await ds.get_resource_metadata("data", "towns")
    if name_taken:
        assert result["status"] == "failed" and not result["table_url"]
        assert await db.table_columns("towns") == ["original"]
        assert not metadata
    else:
        assert result["status"] == "stopped" and result["row_count"] == 4
        assert result["table_url"] == "/data/towns" and "staging_url" not in result
        assert metadata == {"title": "Town names"}
        assert await db.primary_keys("towns") == ["id"]
        rows = await db.execute("select name from towns order by id")
        assert [row[0] for row in rows] == ["London", "Tokyo", "Rome", "Lima"]


async def test_stop_during_queued_batch(ds, download, monkeypatch):
    # Once queued, a batch can still commit after the owner clicks Stop.
    monkeypatch.setattr(writer, "BATCH_ROWS", 1)
    db = ds.get_database("data")
    real_write = db.execute_write_fn
    started, release = asyncio.Event(), asyncio.Event()
    writes = 0

    async def hold_second_write(fn, *args, **kwargs):
        nonlocal writes
        writes += 1
        if writes == 2:
            started.set()
            await release.wait()
        return await real_write(fn, *args, **kwargs)

    monkeypatch.setattr(db, "execute_write_fn", hold_second_write)
    download["data"] = b"city\nLondon\nTokyo\nParis\n"
    url = await start(ds, confirmation(await preview(ds)))
    try:
        await asyncio.wait_for(started.wait(), timeout=3)
        assert (await ds.client.get(url, actor=ROOT)).json()["row_count"] == 1
        response = await ds.client.post(url + "/stop", json={}, actor=ROOT)
        assert response.status_code == 202
    finally:
        release.set()
    result = await finish(ds, url)
    assert result["status"] == "stopped" and result["row_count"] == 2
    assert [
        r[0] for r in await db.execute("select city from cities_1 order by id")
    ] == ["London", "Tokyo"]


async def test_stop_rechecks_permissions(ds, download, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_ROWS", 1)
    first = b"id,name\n1,London\n"
    download.update(
        data=first + b"2,Paris\n",
        size=len(first),
        paused=asyncio.Event(),
        resume=asyncio.Event(),
    )
    body = dict(REQUEST, table="cities")
    data = confirmation(await preview(ds, body), body)
    url = await start(ds, dict(data, upsert=True))
    await asyncio.wait_for(download["paused"].wait(), timeout=3)

    async def deny(*args, **kwargs):
        raise jobs.ImportProblem("Permission revoked")

    monkeypatch.setattr(jobs, "authorized", deny)
    assert (await ds.client.post(url + "/stop", json={}, actor=ROOT)).status_code == 202
    result = await finish(ds, url)
    assert result["status"] == "failed" and "revoked" in result["error"]
    db = ds.get_database("data")
    assert await db.table_names() == ["cities"]
    assert (await db.execute("select name from cities")).single_value() == "Old"


@pytest.mark.parametrize("action", ["cancel", "stop", "finish"])
async def test_live_upsert_batches(ds, download, monkeypatch, action):
    monkeypatch.setattr(writer, "BATCH_ROWS", 2)
    first = b"id,name\n1,London\n2,Tokyo\n"
    download.update(
        data=first + b"3,Rome\n",
        size=len(first),
        paused=asyncio.Event(),
        resume=asyncio.Event(),
    )
    body = dict(REQUEST, table="cities")
    data = confirmation(await preview(ds, body), body)
    url = await start(ds, dict(data, upsert=True))
    await asyncio.wait_for(download["paused"].wait(), timeout=5)
    status = (await ds.client.get(url, actor=ROOT)).json()
    assert status["status"] == "running" and status["row_count"] == 2
    staging = status["staging_url"]
    assert staging.startswith("/data/_import_")
    db = ds.get_database("data")
    name = staging.split("/")[-1]
    assert name in await db.hidden_table_names()
    rows = await ds.client.get(staging + ".json?_shape=array", actor=ROOT)
    assert [row["name"] for row in rows.json()] == ["London", "Tokyo"]
    assert (await ds.client.get(staging + ".json", actor=EDITOR)).status_code == 403

    # The target still contains its original data and accepts concurrent writes.
    async def cities():
        rows = await db.execute("select id, name from cities order by id")
        return [tuple(row) for row in rows]

    assert await cities() == [(1, "Old")]
    async with asyncio.timeout(3):
        await db.execute_write("insert into cities values (4, 'Other writer')")

    async def request_cancel(actor):
        return (await ds.client.post(url + "/cancel", actor=actor, json={})).status_code

    assert await request_cancel(EDITOR) == 404
    if action == "cancel":
        assert await request_cancel(ROOT) == 202
        assert (await finish(ds, url))["status"] == "cancelled"
        assert await cities() == [(1, "Old"), (4, "Other writer")]
    elif action == "stop":
        response = await ds.client.post(url + "/stop", json={}, actor=ROOT)
        assert response.status_code == 202
        result = await finish(ds, url)
        assert result["status"] == "stopped" and result["row_count"] == 2
        assert result["table_url"] == "/data/cities"
        assert await cities() == [(1, "London"), (2, "Tokyo"), (4, "Other writer")]
    else:
        download["resume"].set()
        assert (await finish(ds, url))["status"] == "completed"
        assert await request_cancel(ROOT) == 409
        assert await cities() == [
            (1, "London"),
            (2, "Tokyo"),
            (3, "Rome"),
            (4, "Other writer"),
        ]
    assert download["closed"]
    assert not await db.table_exists(name)


@pytest.mark.parametrize("stop", [True, False])
async def test_append_without_create_permission(ds, download, monkeypatch, stop):
    response = await ds.client.post(BASE + "/preview", json=REQUEST, actor=APPENDER)
    assert response.status_code == 403
    monkeypatch.setattr(writer, "BATCH_ROWS", 1)
    first = b"id,name\n2,Paris\n"
    download.update(
        data=first + b"3,Lagos\n",
        size=len(first),
        paused=asyncio.Event(),
        resume=asyncio.Event(),
    )
    body = dict(REQUEST, table="cities")
    data = confirmation(await preview(ds, body, APPENDER), body)
    url = await start(ds, data, APPENDER)
    await asyncio.wait_for(download["paused"].wait(), timeout=3)
    status = (await ds.client.get(url, actor=APPENDER)).json()
    staging = status["staging_url"]
    assert (await ds.client.get(staging, actor=APPENDER)).status_code == 200
    for actor in (EDITOR, ROOT, None):
        assert (await ds.client.get(staging, actor=actor)).status_code == 403
    stage = TableResource("data", staging.split("/")[-1])
    for actor in (APPENDER, ROOT):
        assert not await ds.allowed(action="insert-row", resource=stage, actor=actor)
        assert not await ds.allowed(action="drop-table", resource=stage, actor=actor)
    assert (await ds.client.get(url + "/cancel", actor=APPENDER)).status_code == 405
    assert (
        await ds.client.post(url + "/cancel", actor=APPENDER, data={"x": "y"})
    ).status_code == 415
    if stop:
        response = await ds.client.post(url + "/stop", json={}, actor=APPENDER)
        assert response.status_code == 202
    else:
        download["resume"].set()
    result = await finish(ds, url, APPENDER)
    assert result["status"] == ("stopped" if stop else "completed")
    assert result["row_count"] == (1 if stop else 2)
    db = ds.get_database("data")
    assert await db.table_names() == ["cities"]
    rows = await db.execute("select name from cities order by id")
    assert [row[0] for row in rows] == (
        ["Old", "Paris"] if stop else ["Old", "Paris", "Lagos"]
    )


async def test_cancel_during_download(ds, download, monkeypatch):
    download["wait"] = asyncio.Event()
    registered = []
    register = ds.add_background_task

    def capture(func, name):
        registered.append(register(func, name))
        return registered[-1]

    monkeypatch.setattr(ds, "add_background_task", capture)
    url = await start(ds, confirmation(await preview(ds)))
    async with asyncio.timeout(3):
        while len(download["requests"]) < 2:
            await asyncio.sleep(0.01)
    registered[0].cancel()
    assert (await finish(ds, url))["status"] == "cancelled"
    assert not await ds.get_database("data").table_exists("cities_1")


async def test_cancel_before_background_task_starts(ds, download, monkeypatch):
    queued = []
    monkeypatch.setattr(ds, "add_background_task", lambda fn, name: queued.append(fn))
    url = await start(ds, confirmation(await preview(ds)))
    assert (
        await ds.client.post(url + "/cancel", json={}, actor=ROOT)
    ).status_code == 202
    with pytest.raises(asyncio.CancelledError):
        await queued[0](ds)
    assert (await finish(ds, url))["status"] == "cancelled"
    assert len(download["requests"]) == 1  # Preview only.


async def test_cancel_too_late_to_stop_publication(ds, download, monkeypatch):
    publishing = asyncio.Event()
    proceed = asyncio.Event()
    publish = writer._publish

    async def pause(*args):
        publishing.set()
        await proceed.wait()
        return await publish(*args)

    monkeypatch.setattr(writer, "_publish", pause)
    url = await start(ds, confirmation(await preview(ds)))
    await asyncio.wait_for(publishing.wait(), timeout=3)
    try:
        assert (await ds.client.get(url, actor=ROOT)).json()["status"] == "writing"
        for action in ("stop", "cancel"):
            response = await ds.client.post(f"{url}/{action}", json={}, actor=ROOT)
            assert response.status_code == 409
    finally:
        proceed.set()
    assert (await finish(ds, url))["status"] == "completed"


async def test_failed_download_does_not_publish(ds, download):
    download["data"] = b"id,name\n" + b"1,test\n" * 25
    result = await preview(ds)
    download["data"] += b'2,"unfinished'
    status = await finish(ds, await start(ds, confirmation(result)))
    assert status["status"] == "failed"
    assert not await ds.get_database("data").table_exists("cities_1")


async def test_incomplete_and_wrong_method(ds, download):
    assert (await ds.client.get(BASE + "/preview", actor=ROOT)).status_code == 405
    assert (
        await ds.client.post(BASE + "/start", actor=ROOT, data={"url": "x"})
    ).status_code == 415
    assert (
        await ds.client.post(BASE + "/start", actor=ROOT, json=REQUEST)
    ).status_code == 400
    assert not download["requests"]


@pytest.mark.parametrize(
    "suffix,headers,changes,auto",
    [
        ("", {}, {}, True),
        ("?signature=private", {}, {}, False),
        ("#private", {}, {}, False),
        ("", REQUEST["headers"], {}, False),
        ("", {}, {"metadata": {"source_url": ""}}, False),
    ],
)
async def test_default_source_url(ds, download, suffix, headers, changes, auto):
    body = dict(REQUEST, url="https://example.org/plain.csv" + suffix, headers=headers)
    data = confirmation(await preview(ds, body, EDITOR), body)
    data.update(table_name="renamed", **changes)
    status = await finish(ds, await start(ds, data, EDITOR), EDITOR)
    assert status["status"] == "completed"
    assert await ds.get_resource_metadata("data", "renamed") == (
        {"source_url": body["url"]} if auto else {}
    )
    assert not await ds.get_resource_metadata("data", "plain")


async def test_import_table_metadata(ds, download):
    data = confirmation(await preview(ds))
    metadata = {
        "title": "World cities",
        "description": "Cities <b>worldwide</b>",
        "source": "City catalog",
        "source_url": "https://example.org/catalog",
        "license": "CC0",
        "license_url": "https://example.org/license",
        "about": "About this dataset",
        "about_url": "https://example.org/about",
    }
    status = await finish(ds, await start(ds, dict(data, metadata=metadata)))
    assert status["status"] == "completed"
    assert await ds.get_resource_metadata("data", data["table_name"]) == metadata
    page = await ds.client.get(status["table_url"], actor=ROOT)
    assert 'href="https://example.org/catalog"' in page.text
    assert "Cities &lt;b&gt;worldwide&lt;/b&gt;" in page.text


async def test_invalid_table_metadata(ds, download):
    data = confirmation(await preview(ds))
    for metadata in (
        {"source_url": "javascript:alert(1)"},
        {"license_url": "data:text/html,hello"},
        {"about_url": "https://user:private@example.org/"},
        {"description_html": "<b>raw HTML</b>"},
    ):
        response = await ds.client.post(
            BASE + "/start", actor=ROOT, json=dict(data, metadata=metadata)
        )
        assert response.status_code == 400
    assert len(download["requests"]) == 1


async def test_append_preserves_attribution_and_checks_permission(ds, download):
    download["data"] = b"id,name\n2,Paris\n"
    body = {"database": "data", "table": "cities", "url": "https://example.org/new.csv"}
    original = "https://example.org/original"
    await ds.set_resource_metadata("data", "cities", "source_url", original)
    data = confirmation(await preview(ds, body, APPENDER), body)
    response = await ds.client.post(
        BASE + "/start", actor=APPENDER, json=dict(data, metadata={"source_url": ""})
    )
    assert response.status_code == 403
    status = await finish(ds, await start(ds, data, APPENDER), APPENDER)
    assert status["status"] == "completed"
    assert await ds.get_resource_metadata("data", "cities") == {"source_url": original}


async def test_existing_metadata_changes_only_after_success(ds, download):
    body = dict(REQUEST, table="cities")
    original = {"source_url": "https://example.org/old", "license": "CC0"}
    for key, value in original.items():
        await ds.set_resource_metadata("data", "cities", key, value)
    data = confirmation(await preview(ds, body), body)
    data["metadata"] = {"source_url": "", "title": "Locations"}
    # The first row conflicts with an existing key, so the append fails.
    assert (await finish(ds, await start(ds, data)))["status"] == "failed"
    assert await ds.get_resource_metadata("data", "cities") == original
    status = await finish(ds, await start(ds, dict(data, upsert=True)))
    assert status["status"] == "completed"
    assert await ds.get_resource_metadata("data", "cities") == {
        "license": "CC0",
        "title": "Locations",
    }


async def test_metadata_write_failure_preserves_completed_import(
    ds, download, monkeypatch
):
    async def failure(*args):
        raise RuntimeError("private storage error")

    monkeypatch.setattr(ds, "set_resource_metadata", failure)
    data = confirmation(await preview(ds))
    data["metadata"] = {"source": "City records"}
    result = await finish(ds, await start(ds, data))
    assert result["status"] == "completed"
    assert result["row_count"] == 2
    assert result["table_url"] == "/data/cities_1"
    assert "metadata" in result["error"] and "private" not in result["error"]
