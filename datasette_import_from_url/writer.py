"""Stage the stream outside the target database, then insert it atomically."""

import asyncio
import json
import logging
import tempfile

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


async def _stage(datasette, plan, rows, file, validators, progress):
    sources = [(c["source"], c.get("key")) for c in plan["columns"]]
    unpack = {source for source, key in sources if key is not None}
    types = {c["name"]: c["type"] for c in plan["columns"]}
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
    extra = {}
    batch = bytearray()
    count = 0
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
        batch.extend(json.dumps(values, ensure_ascii=False).encode("utf-8"))
        batch.extend(b"\n")
        if count % BATCH_ROWS == 0 or len(batch) >= BATCH_BYTES:
            await asyncio.to_thread(file.write, batch)
            batch.clear()
            await progress(count)
    if not count:
        raise ImportProblem("There were no rows to import.")
    if batch:
        await asyncio.to_thread(file.write, batch)
        await progress(count)

    for name, kind in types_for_column_types(extra).items():
        types[name] = {int: "integer", bool: "integer", float: "float"}.get(
            kind, "text"
        )
    return count, types


def _staged_rows(file, width, required):
    file.seek(0)
    for number, line in enumerate(file, 1):
        values = json.loads(line)
        # Keys first seen later in the JSON stream were appended on the right.
        values.extend([None] * (width - len(values)))
        if any(values[i] is None for i in required):
            raise ImportProblem(f"Row {number} is missing a primary key value.")
        yield values


def _upsert_clause(types, pks):
    keys = ", ".join(map(escape_sqlite, pks))
    updates = [escape_sqlite(name) for name in types if name not in pks]
    action = "NOTHING"
    if updates:
        action = "UPDATE SET " + ", ".join(f"{k} = excluded.{k}" for k in updates)
    return f" ON CONFLICT ({keys}) DO {action}"


def _insert(conn, file, plan, types, count):
    table = plan["table_name"]
    create = plan["table"] is None
    pk = plan["pk"]
    upsert = plan.get("upsert", False)
    pks = plan.get("pks")
    if create and upsert:
        raise ImportProblem("Upserting requires an existing table.")
    quoted = escape_sqlite(table)
    schema = None
    try:
        if create:
            declarations = []
            if pk is None:
                # All late JSON keys are known now. Omit this column from
                # INSERT so SQLite allocates a stable key for each row.
                if len(types) >= 2000:
                    raise ImportProblem(
                        "Choose a primary key or skip a column to make room for the automatic ID."
                    )
                names_in_use = {name.lower() for name in types}
                auto_key = "id"
                while auto_key in names_in_use:
                    auto_key += "_"
                declarations.append(f"{escape_sqlite(auto_key)} INTEGER PRIMARY KEY")
            for name, kind in types.items():
                declaration = f"{escape_sqlite(name)} {SQL_TYPES[kind]}"
                if name == pk:
                    declaration += " PRIMARY KEY NOT NULL"
                declarations.append(declaration)
            schema = f"CREATE TABLE {quoted} ({', '.join(declarations)})"
            conn.execute(schema)
        else:
            check_structured_write_table(conn, table)
            columns = table_column_details(conn, table)
            if any(
                name not in columns or (columns[name].type or "") != kind
                for name, kind in types.items()
            ):
                raise ImportProblem("The destination table changed. Preview again.")
            if upsert:
                actual = sorted(
                    (c.pk_position, c.name) for c in columns if c.pk_position
                )
                if (
                    not pks
                    or pks != [name for _, name in actual]
                    or not set(pks) <= types.keys()
                ):
                    raise ImportProblem("Upserting requires all primary key columns.")

        required = pks if upsert else ([pk] if create and pk else [])
        indexes = [i for i, name in enumerate(types) if name in required]
        names = ", ".join(map(escape_sqlite, types))
        places = ", ".join("?" for _ in types)
        # Override even a UNIQUE constraint declared ON CONFLICT REPLACE.
        sql = f"INSERT OR ABORT INTO main.{quoted} ({names}) VALUES ({places})"
        if upsert:
            sql += _upsert_clause(types, pks)
        cursor = conn.executemany(sql, _staged_rows(file, len(types), indexes))
        if cursor.rowcount != count and not (upsert and len(pks) == len(types)):
            raise ImportProblem("Some rows were rejected. No changes were made.")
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
    return schema


async def _publish(datasette, db, actor, plan, file, count, types):
    def insert(conn):
        return _insert(conn, file, plan, types, count)

    schema = await db.execute_write_fn(insert)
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


async def write_rows(datasette, db, actor, plan, rows, progress, before_write):
    validators = {}
    if plan["table"] is not None:
        validators = await datasette.get_column_types(db.name, plan["table"])
    with tempfile.TemporaryFile() as file:
        count, types = await _stage(datasette, plan, rows, file, validators, progress)
        await before_write(count)

        # Cancelling the await does not stop a queued SQLite write. Keep the
        # file open and record the actual outcome once this transaction starts.
        write = asyncio.create_task(
            _publish(datasette, db, actor, plan, file, count, types)
        )
        try:
            return await asyncio.shield(write)
        except asyncio.CancelledError:
            return await write
