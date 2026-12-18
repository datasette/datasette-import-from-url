import asyncio
import json
from unittest.mock import AsyncMock, call

import pytest
import pytest_asyncio
from datasette.app import Datasette

from datasette_import_from_url import writer
from datasette_import_from_url.errors import ImportProblem

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def db(tmp_path):
    path = tmp_path / "data.db"
    path.touch()
    ds = Datasette([str(path)])
    await ds.invoke_startup()
    try:
        yield ds.get_database("data")
    finally:
        await ds.invoke_shutdown()


def plan(existing=False, **options):
    return {
        "table_name": "items",
        "table": "items" if existing else None,
        "format": "json",
        "columns": [
            {"source": "n", "name": "id", "type": "INTEGER" if existing else "integer"},
            {"source": "code", "name": "label", "type": "TEXT" if existing else "text"},
        ],
        "pk": None if existing else "id",
        "pks": ["id"] if existing else [],
        "sources": ["n", "code", "skip"],
        **options,
    }


async def stream(*rows):
    for row in rows:
        yield row


async def run(db, config, rows, **kwargs):
    return await writer.write_rows(
        db.ds,
        db,
        {"id": "alice"},
        config,
        rows,
        kwargs.get("progress", AsyncMock()),
        kwargs.get("before_write", AsyncMock()),
    )


async def test_incremental_stage_and_late_keys(db, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_ROWS", 2)
    progress = AsyncMock()
    before_write = AsyncMock()
    events = AsyncMock()
    monkeypatch.setattr(db.ds, "track_event", events)

    async def rows():
        yield {"n": 1, "code": "0123", "skip": "unused"}
        yield {"n": 2, "code": "🐕", 'a"b': {"items": [1, 2]}, "price": 2}
        progress.assert_awaited_once_with(2)
        assert not await db.table_exists("items")
        (stage,) = await db.table_names()
        assert stage.startswith("_import_")
        assert (await db.execute(f"select count(*) from {stage}")).single_value() == 2
        yield {"n": 3, 'a"b': [3], "price": 3.5}

    assert (
        await run(db, plan(), rows(), progress=progress, before_write=before_write) == 3
    )
    assert progress.await_args_list == [call(2), call(3)]
    before_write.assert_awaited_once_with(3)
    assert [c.args[0].name for c in events.await_args_list] == [
        "rename-table",
        "create-table",
        "insert-rows",
    ]
    assert await db.primary_keys("items") == ["id"]
    data = list((await db.execute("select * from items order by id")).dicts())
    assert data[0] == {"id": 1, "label": "0123", 'a"b': None, "price": None}
    assert data[1]["label"] == "🐕"
    assert json.loads(data[1]['a"b']) == {"items": [1, 2]}
    assert json.loads(data[2]['a"b']) == [3]
    assert data[2]["price"] == 3.5
    assert data[2]["label"] is None


async def test_byte_limit_and_cancel(db, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_BYTES", 10)
    progress = AsyncMock()

    async def rows():
        yield {"n": 3, "code": "big enough"}
        progress.assert_awaited_once_with(1)
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await run(db, plan(), rows(), progress=progress)
    assert not await db.table_names()


async def test_add_late_columns_between_batches(db, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_ROWS", 1)
    config = plan(pk=None)
    config["columns"].pop(0)
    rows = stream(
        {"code": "A"},
        {"code": "B", "ID": 55, 'a"b': 1.5},
        {"code": "C", "id_": "late"},
    )
    assert await run(db, config, rows) == 3
    assert await db.primary_keys("items") == ["id__"]
    assert [
        tuple(r) for r in await db.execute("select * from items order by id__")
    ] == [
        (1, "A", None, None, None),
        (2, "B", 55, 1.5, None),
        (3, "C", None, None, "late"),
    ]


async def test_publish_name_taken_during_import(db, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_ROWS", 1)

    async def rows():
        yield {"n": 1}
        await db.execute_write("create table items (original)")

    with pytest.raises(ImportProblem):
        await run(db, plan(), rows())
    assert await db.table_names() == ["items"]
    assert await db.table_columns("items") == ["original"]


@pytest.mark.parametrize("bad_row", [{"n": 1}, {"n": None}, {"n": 2, "LABEL": 3}])
async def test_create_rolls_back_on_failure(db, bad_row, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_ROWS", 1)
    with pytest.raises(ImportProblem):
        await run(db, plan(), stream({"n": 1}, bad_row))
    assert not await db.table_names()


async def test_append_rolls_back_even_when_table_replaces_by_default(db):
    await db.execute_write(
        "create table items(id integer primary key on conflict replace, label text)"
    )
    await db.execute_write("insert into items values (2, 'original')")
    with pytest.raises(ImportProblem, match="duplicate"):
        await run(db, plan(True), stream({"n": 1}, {"n": 2, "code": "unwanted"}))
    assert [tuple(r) for r in await db.execute("select * from items")] == [
        (2, "original")
    ]
    assert await db.table_names() == ["items"]


async def test_upsert_merges_in_input_order_with_rowid_column(db, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_ROWS", 1)
    await db.execute_write("create table items (id integer primary key, rowid text)")
    config = plan(True, upsert=True)
    config["columns"][1]["name"] = "rowid"
    await run(db, config, stream({"n": 1, "code": "Zulu"}, {"n": 1, "code": "Alpha"}))
    assert (await db.execute("select rowid from items")).single_value() == "Alpha"
    assert await db.table_names() == ["items"]


async def test_existing_table_uses_column_validator(db, monkeypatch):
    await db.execute_write("create table items(id integer primary key, label text)")
    validator = AsyncMock()
    validator.validate.return_value = "Bad value SECRET"
    monkeypatch.setattr(
        db.ds, "get_column_types", AsyncMock(return_value={"label": validator})
    )
    with pytest.raises(ImportProblem, match="Row 1") as error:
        await run(db, plan(True), stream({"n": 1, "code": "SECRET"}))
    validator.validate.assert_awaited_once_with("SECRET", db.ds)
    assert "SECRET" not in str(error.value)
    assert not (await db.execute("select * from items")).rows


async def test_upsert_composite_primary_key_and_unmapped_columns(db):
    await db.execute_write(
        "create table items(id integer, label text, v integer, other text default 'new', primary key(label, id))"
    )
    await db.execute_write("insert into items values(1, 'A', 42, 'preserved')")
    config = plan(True, upsert=True, pks=["label", "id"])
    config["columns"].append({"source": "value", "name": "v", "type": "INTEGER"})
    rows = stream(
        {"n": 1, "code": "A", "value": 7, "other": "ignore"},
        {"n": 1, "code": "B", "value": 8},
    )
    assert await run(db, config, rows) == 2
    assert [
        tuple(r) for r in await db.execute("select * from items order by label")
    ] == [(1, "A", 7, "preserved"), (1, "B", 8, "new")]
    # Upserting only the key columns should leave the existing row unchanged.
    config["columns"].pop()
    assert await run(db, config, stream({"n": 1, "code": "A"})) == 1
    assert (await db.execute("select v from items where label = 'A'")).first()[0] == 7


@pytest.mark.parametrize("key", [None, "", 2])
async def test_upsert_requires_matching_non_null_pk(db, key):
    await db.execute_write("create table items(id integer primary key, label text)")
    config = plan(True, upsert=True)
    if key == 2:
        config["pks"] = ["label"]  # Schema changed after preview.
    with pytest.raises(ImportProblem, match="primary key"):
        await run(db, config, stream({"n": 1}, {"n": key}))
    assert not (await db.execute("select * from items")).rows


@pytest.mark.parametrize("publishing", [False, True])
async def test_cancel_queued_batch_or_final_rename(db, monkeypatch, publishing):
    started = asyncio.Event()
    ready = asyncio.Event()
    final = asyncio.Event()
    real_write = db.execute_write_fn

    async def before_write(count):
        final.set()

    async def waiting_write(fn):
        if final.is_set() == publishing:
            started.set()
            await ready.wait()
        return await real_write(fn)

    monkeypatch.setattr(db, "execute_write_fn", waiting_write)
    task = asyncio.create_task(
        run(db, plan(), stream({"n": 1}), before_write=before_write)
    )
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()
    ready.set()
    if publishing:
        assert await task == 1
        assert (await db.execute("select id from items")).first()[0] == 1
    else:
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not await db.table_names()


async def test_append_quoted_identifiers_untyped_column_and_default(db):
    await db.execute_write(
        """create table "their ""table" (
             "an ""id" integer primary key, "select", note text default 'private'
           )"""
    )
    name = 'their "table'
    config = plan(
        True,
        table_name=name,
        table=name,
        pks=['an "id'],
        columns=[
            {"source": "n", "name": 'an "id', "type": "INTEGER"},
            {"source": "code", "name": "select", "type": ""},
        ],
    )
    assert (
        await run(db, config, stream({"n": 1, "code": "0123", "note": "ignore"})) == 1
    )
    assert tuple((await db.execute('select * from "their ""table"')).first()) == (
        1,
        "0123",
        "private",
    )


async def test_error_log_omits_values_and_trigger_message(db, capsys):
    await db.execute_write("create table items(id integer primary key, label text)")
    await db.execute_write(
        "create trigger error before insert on items begin select raise(abort, 'SECRET'); end"
    )
    with pytest.raises(ImportProblem) as error:
        await run(db, plan(True), stream({"n": 1, "code": "SECRET"}))
    assert "SECRET" not in str(error.value)
    assert "SECRET" not in capsys.readouterr().err


async def test_before_write_denial_does_not_create_table(db):
    denied = AsyncMock(side_effect=ImportProblem("Access revoked"))
    with pytest.raises(ImportProblem, match="Access revoked"):
        await run(db, plan(), stream({"n": 1}), before_write=denied)
    assert not await db.table_names()
