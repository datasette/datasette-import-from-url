"""Commit short batches to a private working table, then rename or merge it."""

import asyncio
import json
import logging
import uuid
from contextlib import contextmanager

from datasette.column_types import SQLiteType
from datasette.events import CreateTableEvent, InsertRowsEvent, UpsertRowsEvent
from datasette.utils import escape_sqlite, sqlite3, table_column_details
from datasette.utils.sqlite import check_structured_write_table
from sqlite_utils.utils import types_for_column_types

from .errors import ImportProblem
from .source import object_cell

BATCH_BYTES = 1024 * 1024
BATCH_ROWS = 1000
SQL_TYPES = {"integer": "INTEGER", "float": "REAL", "text": "TEXT"}


def _cell(value):
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return value


async def _load_batches(datasette, plan, rows, stage, validators, progress):
    sources = [(c["source"], c.get("key")) for c in plan["columns"]]
    unpack = {source for source, key in sources if key is not None}
    types = stage.types
    numeric = [
        i
        for i, declared in enumerate(types.values())
        if SQLiteType.from_declared_type(declared)
        in (SQLiteType.INTEGER, SQLiteType.REAL)
    ]
    checks = [(i, validators[k]) for i, k in enumerate(types) if k in validators]
    previewed = set(plan["sources"])  # Includes columns explicitly skipped.
    names = {name.lower() for name in types}
    include_extra = plan["table"] is None and plan["format"] == "json"
    required = plan["pks"] if plan.get("upsert") else [plan["pk"]]
    indexes = [i for i, name in enumerate(types) if name in required]
    extra = {}
    batch = []
    size = 0
    count = 0

    async def flush():
        # Infer each late key from the batch where it first appeared. Subsequent
        # batches keep that affinity, just as they do for previewed columns.
        for name, kind in types_for_column_types(extra).items():
            types[name] = {int: "integer", bool: "integer", float: "float"}.get(
                kind, "text"
            )
        previewed.update(extra)
        extra.clear()
        await stage.append(batch)
        batch.clear()
        await progress(count)

    async for row in rows:
        count += 1
        if include_extra:
            for key, value in row.items():
                if key in previewed:
                    continue
                if key not in extra:
                    if not key.strip() or "\0" in key or len(key) > 1024:
                        raise ImportProblem("Invalid column name after the preview.")
                    if key.lower() in names:
                        raise ImportProblem(
                            "A later JSON key conflicts with a column name."
                        )
                    if len(names) >= 2000:
                        raise ImportProblem("Cannot import more than 2,000 columns.")
                    sources.append((key, None))
                    names.add(key.lower())
                    extra[key] = set()
                extra[key].add(type(value))
        # Parse each selected object just once per streamed row, after checking
        # the original preview digests. Never materialize the whole download.
        try:
            objects = {source: object_cell(row.get(source)) for source in unpack}
        except (ValueError, RecursionError):
            raise ImportProblem(
                f"Row {count} contains a value that cannot be unpacked as a JSON object."
            ) from None
        values = [
            _cell(row.get(source) if key is None else objects[source].get(key))
            for source, key in sources
        ]
        for i in numeric:
            if values[i] == "":
                values[i] = None
        for i, validator in checks:
            if await validator.validate(values[i], datasette):
                raise ImportProblem(f"Row {count} failed column type validation.")
        if any(values[i] is None for i in indexes):
            raise ImportProblem(f"Row {count} is missing a primary key value.")
        batch.append(values)
        size += sum(len(v.encode("utf-8")) if isinstance(v, str) else 8 for v in values)
        if len(batch) >= BATCH_ROWS or size >= BATCH_BYTES:
            await flush()
            size = 0
    if not count:
        raise ImportProblem("There were no rows to import.")
    if batch:
        await flush()


def _upsert_clause(types, pks):
    keys = ", ".join(map(escape_sqlite, pks))
    updates = [escape_sqlite(name) for name in types if name not in pks]
    action = "NOTHING"
    if updates:
        action = "UPDATE SET " + ", ".join(f"{k} = excluded.{k}" for k in updates)
    return f" ON CONFLICT ({keys}) DO {action}"


def _automatic_key(types):
    if len(types) >= 2000:
        raise ImportProblem(
            "Choose a primary key or skip a column to make room for the automatic ID."
        )
    names = {name.lower() for name in types}
    key = "id"
    while key in names:
        key += "_"
    return key


@contextmanager
def _write_errors():
    try:
        yield
    except sqlite3.IntegrityError:
        raise ImportProblem(
            "A duplicate key or other constraint prevented the import. No changes were made."
        ) from None
    except (sqlite3.Error, ValueError, OverflowError):
        # Datasette's write thread logs exceptions. Do not expose trigger messages
        # or imported values in those logs or in the import history.
        raise ImportProblem(
            "Could not write the rows to the destination table."
        ) from None


def _merge(conn, stage, plan, types, count):
    table = plan["table_name"]
    check_structured_write_table(conn, table)
    columns = table_column_details(conn, table)
    if any(
        name not in columns or (columns[name].type or "") != kind
        for name, kind in types.items()
    ):
        raise ImportProblem("The destination table changed. Preview again.")
    upsert = plan.get("upsert")
    pks = plan["pks"]
    if upsert:
        actual = sorted((c.pk_position, c.name) for c in columns if c.pk_position)
        if (
            not pks
            or pks != [name for _, name in actual]
            or not set(pks) <= types.keys()
        ):
            raise ImportProblem("Upserting requires all primary key columns.")

    # WHERE disambiguates SQLite's ON CONFLICT from a join constraint. Process
    # duplicate keys in input order so that the last upsert wins.
    names = ", ".join(map(escape_sqlite, types))
    sql = (
        f"INSERT OR ABORT INTO main.{escape_sqlite(table)} ({names}) "
        f"SELECT {names} FROM main.{stage} WHERE 1"
    )
    mapped = {name.lower() for name in types}
    for alias in ("rowid", "_rowid_", "oid"):
        if alias not in mapped:
            sql += f" ORDER BY {alias}"
            break
    if upsert:
        sql += _upsert_clause(types, pks)
    cursor = conn.execute(sql)
    if cursor.rowcount != count and not (upsert and len(pks) == len(types)):
        raise ImportProblem("Some rows were rejected. No changes were made.")


class _Stage:
    def __init__(self, db, name, plan):
        self.db = db
        self.name = name
        self.quoted = escape_sqlite(name)
        self.plan = plan
        self.identity = None
        self.types = {c["name"]: c["type"] for c in plan["columns"]}
        self.count = 0
        self.width = 0
        self.auto_key = None

    def _identity(self, conn):
        row = conn.execute(
            "SELECT rootpage, sql FROM main.sqlite_master WHERE type='table' AND name=?",
            [self.name],
        ).fetchone()
        return tuple(row) if row else None

    def _check(self, conn):
        if self._identity(conn) != self.identity:
            raise ImportProblem("The working table changed during the import.")

    def _columns(self, conn, types, auto_key):
        create = self.plan["table"] is None
        pk = self.plan["pk"]
        definitions = []
        for name, kind in list(types.items())[self.width :]:
            # Existing targets apply their own affinities during the merge.
            # Keep the input values unchanged until then.
            column = escape_sqlite(name)
            if create:
                column += " " + SQL_TYPES[kind]
                if name == pk:
                    column += " PRIMARY KEY NOT NULL"
            definitions.append(column)
        if self.identity is None:
            if auto_key:
                definitions.insert(0, f"{auto_key} INTEGER PRIMARY KEY")
            conn.execute(f"CREATE TABLE main.{self.quoted} ({', '.join(definitions)})")
        else:
            if auto_key != self.auto_key:
                # A late JSON key has claimed the automatic primary key's name.
                conn.execute(
                    f"ALTER TABLE main.{self.quoted} RENAME COLUMN {self.auto_key} TO {auto_key}"
                )
            for definition in definitions:
                conn.execute(f"ALTER TABLE main.{self.quoted} ADD COLUMN {definition}")

    async def append(self, batch):
        types = self.types
        auto_key = None
        if self.plan["table"] is None and self.plan["pk"] is None:
            auto_key = _automatic_key(types)
        names = ", ".join(map(escape_sqlite, types))
        places = ", ".join("?" for _ in types)
        sql = f"INSERT OR ABORT INTO main.{self.quoted} ({names}) VALUES ({places})"

        def insert(conn):
            with _write_errors():
                if self.identity is not None:
                    self._check(conn)
                if self.width != len(types):
                    self._columns(conn, types, auto_key)
                    # A key first seen mid-batch is absent from earlier rows.
                    for values in batch:
                        values.extend([None] * (len(types) - len(values)))
                if conn.executemany(sql, batch).rowcount != len(batch):
                    raise ImportProblem(
                        "Some rows were rejected. No changes were made."
                    )
                return self._identity(conn)

        # A cancelled await cannot remove a job from Datasette's writer queue.
        # Settle the transaction before deciding which table belongs to us.
        async def commit():
            self.identity = await self.db.execute_write_fn(insert)
            self.count += len(batch)
            self.width = len(types)
            self.auto_key = auto_key

        write = asyncio.create_task(commit())
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError:
            await write
            raise

    def publish(self, conn):
        with _write_errors():
            self._check(conn)
            if self.plan["table"] is None:
                name = self.plan["table_name"]
                conn.execute(
                    f"ALTER TABLE main.{self.quoted} RENAME TO {escape_sqlite(name)}"
                )
                return conn.execute(
                    "SELECT sql FROM main.sqlite_master WHERE type='table' AND name=?",
                    [name],
                ).fetchone()[0]
            _merge(conn, self.quoted, self.plan, self.types, self.count)
            conn.execute(f"DROP TABLE main.{self.quoted}")

    def discard(self, conn):
        with _write_errors():
            self._check(conn)
            conn.execute(f"DROP TABLE main.{self.quoted}")


async def _publish(datasette, db, actor, plan, stage):
    count = stage.count
    schema = await db.execute_write_fn(stage.publish)
    stage.identity = None
    table = plan["table_name"]
    try:
        if schema:
            await datasette.refresh_schemas(force=True)
            await datasette.track_event(CreateTableEvent(actor, db.name, table, schema))
        if plan.get("upsert"):
            await datasette.track_event(UpsertRowsEvent(actor, db.name, table, count))
        else:
            await datasette.track_event(
                InsertRowsEvent(
                    actor, db.name, table, count, ignore=False, replace=False
                )
            )
    except Exception:  # noqa: BLE001
        # A failing event hook cannot roll back a committed import.
        logging.getLogger(__name__).warning("Could not notify Datasette of the import")
    return count


async def write_rows(
    datasette,
    db,
    actor,
    plan,
    rows,
    progress,
    before_write,
    *,
    staging_table=None,
    keep_on_cancel=None,
):
    validators = {}
    if plan["table"] is not None:
        validators = await datasette.get_column_types(db.name, plan["table"])
    elif plan.get("upsert"):
        raise ImportProblem("Upserting requires an existing table.")
    stage = _Stage(db, staging_table or "_import_" + uuid.uuid4().hex, plan)
    try:
        try:
            await _load_batches(datasette, plan, rows, stage, validators, progress)
            await before_write(stage.count)
        except asyncio.CancelledError:
            if not stage.count or not keep_on_cancel or not await keep_on_cancel():
                raise
            # Discard any buffered rows. Recheck permissions even if the
            # interruption raced the original transition to publication.
            await before_write(stage.count)
        # Once publication starts, report the real outcome even on shutdown.
        write = asyncio.create_task(_publish(datasette, db, actor, plan, stage))
        try:
            return await asyncio.shield(write)
        except asyncio.CancelledError:
            return await write
    finally:
        if stage.identity is not None:
            await db.execute_write_fn(stage.discard)
