"""Supervised imports. Only non-secret progress and destination data go to SQLite."""

import asyncio
import contextvars
import logging
import time
import uuid
from contextlib import aclosing

from .errors import ImportProblem
from .metadata import save_metadata
from .network import source_url
from .permissions import authorized
from .source import confirmed_rows
from .writer import write_rows


async def setup_history(datasette):
    await datasette.get_internal_database().execute_write_fn(_setup_history)
    datasette._import_from_url_tasks = {}


def _setup_history(conn):
    # Run the migration under a single write lock if several workers start up.
    conn.execute("""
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
            error text,
            staging_table text,
            bytes_read integer not null default 0,
            content_length integer
        )
    """)
    columns = {
        row[1] for row in conn.execute("pragma table_info(import_from_url_history)")
    }
    for name, definition in (
        ("staging_table", "text"),
        ("bytes_read", "integer not null default 0"),
        ("content_length", "integer"),
    ):
        if name not in columns:
            conn.execute(
                f"alter table import_from_url_history add column {name} {definition}"
            )
    conn.execute("""
        create index if not exists import_from_url_active
        on import_from_url_history(database_name, staging_table)
        where finished_at is null
    """)


def actor_id(actor):
    value = (actor or {}).get("id")
    return str(value) if value is not None else None


async def enqueue(ds, actor, source, preview, plan):
    job_id = uuid.uuid4().hex
    staging_table = "_import_" + uuid.uuid4().hex
    url = source_url(source.url, source.headers)
    operation = (
        "create" if source.table is None else "upsert" if source.upsert else "append"
    )
    await ds.get_internal_database().execute_write(
        """insert into import_from_url_history
           (id, actor_id, database_name, table_name, source_origin, format, operation, staging_table, status)
           values (?, ?, ?, ?, ?, ?, ?, ?, 'pending')""",
        [
            job_id,
            actor_id(actor),
            source.database,
            source.table_name,
            f"{url.scheme}://{url.netloc.decode()}",
            plan["format"],
            operation,
            staging_table,
        ],
    )
    # Datasette retains finished callables for /-/tasks. Pop the inputs on
    # launch and avoid inheriting the request context and permission cache.
    inputs = [(actor, source, preview, plan)]

    async def run(datasette):
        tasks = datasette._import_from_url_tasks
        tasks[job_id] = asyncio.current_task()
        try:
            await run_job(datasette, job_id, staging_table, *inputs.pop())
        finally:
            tasks.pop(job_id, None)

    contextvars.Context().run(
        ds.add_background_task, run, name=f"import-from-url-{job_id}"
    )
    return job_id


async def request_stop(ds, job_id, *, keep):
    # The first choice wins, including races with normal publication. Only
    # allow keeping rows once a batch has committed to the working table.
    result = await ds.get_internal_database().execute_write(
        """update import_from_url_history set status=?
           where id=? and status in ('pending', 'running')
             and (not ? or (status='running' and row_count > 0))""",
        ["stopping" if keep else "cancelling", job_id, keep],
    )
    if not result.rowcount:
        return False
    # Interrupt a stalled network read promptly. A job that hasn't launched
    # yet or runs in another worker will pick up the history change itself.
    task = ds._import_from_url_tasks.get(job_id)
    if task and not task.cancelling():
        task.cancel()
    return True


async def run_job(ds, job_id, staging_table, actor, source, preview, plan):
    internal = ds.get_internal_database()
    info = preview["info"]
    last_update = 0
    count = 0
    stopped = False

    async def status(state, error=None):
        values = [state, count, info.get("bytes_read", 0), info.get("content_length")]
        if state in ("running", "writing"):
            result = await internal.execute_write(
                """update import_from_url_history
                   set status=?, row_count=?, bytes_read=?, content_length=?
                   where id=? and status in ('pending', 'running')""",
                [*values, job_id],
            )
            if not result.rowcount:
                ds._import_from_url_tasks.pop(job_id, None)
                raise asyncio.CancelledError
            return
        await internal.execute_write(
            """update import_from_url_history
               set status=?, row_count=?, bytes_read=?, content_length=?, error=?,
                   finished_at=current_timestamp where id=?""",
            [*values, error, job_id],
        )

    async def progress(n=None):
        # Downloads and committed batches share a write throttle. Publish the
        # first batch immediately so the staging link becomes available.
        nonlocal last_update, count
        first_batch = n is not None and count == 0
        if n is not None:
            count = n
        now = time.monotonic()
        if first_batch or now - last_update >= 0.5:
            last_update = now
            await status("running")

    async def check():
        return await authorized(
            ds,
            actor,
            source.database,
            source.table,
            create_name=source.table_name,
            upsert=source.upsert,
            edit_metadata=bool(source.metadata.model_fields_set),
        )

    async def keep_on_cancel():
        nonlocal stopped
        # A shutdown, a discard, and an explicit stop can all interrupt the
        # same await. Only the owner's recorded stop authorizes publication.
        row = (
            await internal.execute(
                "select status from import_from_url_history where id=?", [job_id]
            )
        ).first()
        if not row or row["status"] != "stopping":
            return False
        await rows.aclose()
        stopped = True
        return True

    async def before_write(n):
        nonlocal count
        count = n
        if await check() is not db:
            raise ImportProblem("The destination database changed. Preview again.")
        # A stop already claimed publication in request_stop().
        if not stopped:
            await status("writing")

    try:
        await status("running")
        db = await check()
        async with aclosing(confirmed_rows(source, preview, progress)) as rows:
            count = await write_rows(
                ds,
                db,
                actor,
                plan,
                rows,
                progress,
                before_write,
                staging_table=staging_table,
                keep_on_cancel=keep_on_cancel,
            )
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
        # Metadata lives in internal.db. Once the destination commits, a
        # metadata failure must not invite a retry that would duplicate rows.
        outcome = "stopped" if stopped else "completed"
        try:
            await save_metadata(ds, source)
        except Exception:  # noqa: BLE001 - the table has already committed
            await status(
                outcome,
                "Rows imported, but some table metadata could not be saved.",
            )
        else:
            await status(outcome)
