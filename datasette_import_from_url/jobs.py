"""Supervised imports. Only non-secret progress and destination data go to SQLite."""

import asyncio
import contextvars
import logging
import time
import uuid
from contextlib import aclosing

from .errors import ImportProblem
from .network import source_url
from .permissions import authorized
from .source import confirmed_rows
from .writer import write_rows


async def setup_history(datasette):
    await datasette.get_internal_database().execute_write("""
        create table if not exists import_from_url_history (
            id text primary key,
            actor_id text,
            database_name text not null,
            table_name text not null,
            source_origin text not null,
            format text not null,
            operation text not null,
            status text not null,
            row_count integer not null default 0,
            created_at text not null default current_timestamp,
            finished_at text,
            error text
        )
    """)


def actor_id(actor):
    value = (actor or {}).get("id")
    return str(value) if value is not None else None


async def enqueue(ds, actor, source, preview, plan):
    job_id = uuid.uuid4().hex
    url = source_url(source.url, source.headers)
    operation = (
        "create" if source.table is None else "upsert" if source.upsert else "append"
    )
    await ds.get_internal_database().execute_write(
        """insert into import_from_url_history
           (id, actor_id, database_name, table_name, source_origin, format, operation, status)
           values (?, ?, ?, ?, ?, ?, ?, 'pending')""",
        [
            job_id,
            actor_id(actor),
            source.database,
            source.table_name,
            f"{url.scheme}://{url.netloc.decode()}",
            plan["format"],
            operation,
        ],
    )
    # Datasette retains finished callables for /-/tasks. Pop the inputs on
    # launch and avoid inheriting the request context and permission cache.
    inputs = [(actor, source, preview, plan)]

    async def run(datasette):
        await run_job(datasette, job_id, *inputs.pop())

    contextvars.Context().run(
        ds.add_background_task, run, name=f"import-from-url-{job_id}"
    )
    return job_id


async def run_job(ds, job_id, actor, source, preview, plan):
    internal = ds.get_internal_database()
    last_update = 0
    count = 0

    async def status(state, error=None):
        await internal.execute_write(
            """update import_from_url_history set status=?, row_count=?, error=?,
               finished_at=case when ? in ('completed', 'cancelled', 'failed')
               then current_timestamp end where id=?""",
            [state, count, error, state, job_id],
        )

    async def progress(n):
        nonlocal last_update, count
        count = n
        if time.monotonic() - last_update >= 0.5:
            last_update = time.monotonic()
            await status("running")

    async def check():
        return await authorized(
            ds,
            actor,
            source.database,
            source.table,
            create_name=source.table_name,
            upsert=source.upsert,
        )

    async def before_write(n):
        nonlocal count
        count = n
        if await check() is not db:
            raise ImportProblem("The destination database changed. Preview again.")
        await status("writing")

    try:
        await status("running")
        db = await check()
        async with aclosing(confirmed_rows(source, preview)) as rows:
            count = await write_rows(ds, db, actor, plan, rows, progress, before_write)
    except asyncio.CancelledError:
        await status("cancelled")
        raise
    except ImportProblem as ex:
        await status("failed", str(ex))
    except Exception as ex:  # noqa: BLE001
        # Network, parser and SQLite exceptions can all contain credentials
        # or response data. Do not pass those exceptions to the task log.
        logging.getLogger(__name__).error(
            "Import %s failed (%s)", job_id, type(ex).__name__
        )
        await status("failed", "Unable to complete this import.")
    else:
        await status("completed")
