from datasette import PayloadTooLarge, Response, hookimpl
from datasette.permissions import Action, PermissionSQL
from datasette.resources import DatabaseResource, TableResource
from jinja2.filters import do_filesizeformat
from pydantic import ValidationError

from .errors import ImportProblem
from .jobs import actor_id, enqueue, request_stop, setup_history
from .metadata import TableMetadata, default_source_url
from .network import source_url
from .permissions import Denied, authorized, make_plan, target_columns
from .source import Confirmation, Source, sample, verify

BASE = "/-/import-from-url"


@hookimpl
def register_agent_tools(datasette):
    # This hook and the tool classes are provided by optional datasette-agent.
    from .agent_tools import get_agent_tools

    return get_agent_tools()


@hookimpl
def register_actions():
    return [
        Action(
            name="import-from-url",
            description="Fetch public URLs on the server for data imports",
            resource_class=DatabaseResource,
            also_requires="view-database",
        )
    ]


@hookimpl
def startup(datasette):
    return setup_history(datasette)


@hookimpl
def permission_resources_sql(datasette, action):
    # Underscores hide tables from the default listing. Enforce access for
    # direct links too, even on a site with public tables or default-deny.
    if not hasattr(datasette, "_import_from_url_tasks"):
        return None
    if datasette.actions[action].resource_class is not TableResource:
        return None
    return PermissionSQL(
        sql="""
        select database_name as parent, staging_table as child,
            case when :action = 'view-table' and actor_id = cast(:actor_id as text)
                 then 1 else 0 end as allow,
            'Only the importer can inspect a working table' as reason
        from import_from_url_history
        where finished_at is null and staging_table is not null
    """
    )


@hookimpl
def register_routes():
    return [
        (BASE + "/preview$", preview_view),
        (BASE + "/start$", start_view),
        (BASE + "/jobs/(?P<job_id>[0-9a-f]{32})$", status_view),
        (BASE + "/jobs/(?P<job_id>[0-9a-f]{32})/(?P<action>cancel|stop)$", stop_view),
    ]


def action(ds, actor, database, table=None):
    async def actions():
        try:
            await authorized(ds, actor, database, table, use=False)
        except ImportProblem:
            return []
        attrs = {"data-import-from-url": ds.urls.path(BASE), "data-database": database}
        if table is not None:
            attrs["data-table"] = table
            description = "Add rows to this table from CSV, TSV or JSON."
        else:
            description = "Create a new table from CSV, TSV or JSON."
        return [
            {
                "type": "button",
                "label": "Import from URL",
                "description": description,
                "attrs": attrs,
            }
        ]

    return actions


@hookimpl
def database_actions(datasette, actor, database):
    return action(datasette, actor, database)


@hookimpl
def table_actions(datasette, actor, database, table):
    return action(datasette, actor, database, table)


@hookimpl
def extra_js_urls(datasette, view_name):
    if view_name in ("database", "table"):
        return [datasette.static("import.js", plugin=__name__)]


@hookimpl
def extra_css_urls(datasette, view_name):
    if view_name in ("database", "table"):
        return [datasette.static("import.css", plugin=__name__)]


def respond(data, status=200):
    return Response.json(data, status=status, headers={"Cache-Control": "no-store"})


def post(model):
    def decorator(view):
        async def wrapped(datasette, request):
            if request.method != "POST":
                return respond({"error": "POST required."}, 405)
            if (
                request.headers.get("content-type", "").split(";")[0].strip().lower()
                != "application/json"
            ):
                return respond({"error": "Expected application/json."}, 415)
            try:
                data = model.model_validate_json(await request.post_body())
                return await view(datasette, request.actor, data)
            except PayloadTooLarge:
                return respond({"error": "Request too large."}, 413)
            except ValidationError as ex:
                if any(error["loc"][:1] == ("metadata",) for error in ex.errors()):
                    return respond(
                        {
                            "error": "Check the table metadata. Links must use HTTP or HTTPS without credentials."
                        },
                        400,
                    )
                return respond(
                    {"error": "Invalid request. Check the URL and column settings."},
                    400,
                )
            except ImportProblem as ex:
                return respond(
                    {"error": str(ex)}, 403 if isinstance(ex, Denied) else 400
                )

        return wrapped

    return decorator


async def suggest_table(db, url):
    base = url.path.split("/")[-1].split(".")[0].strip() or "table"
    existing = {s.lower() for s in await db.table_names() + await db.view_names()}
    name = base
    i = 0
    while name.lower() in existing:
        i += 1
        name = f"{base}_{i}"
    return name


@post(Source)
async def preview_view(ds, actor, source):
    data = await preview_data(ds, actor, source)
    # Keep existing table metadata out of the separate Agent preview.
    data["metadata"] = None
    if source.table is None:
        data["metadata"] = {}
    elif await ds.allowed(
        action="alter-table",
        actor=actor,
        resource=TableResource(source.database, source.table),
    ):
        current = await ds.get_resource_metadata(source.database, source.table)
        data["metadata"] = {
            k: v for k, v in current.items() if k in TableMetadata.model_fields and v
        }
    data["default_source_url"] = default_source_url(source)
    return respond(data)


async def preview_data(ds, actor, source, *, follow_redirects=True):
    db = await authorized(ds, actor, source.database, source.table)
    url = source_url(source.url, source.headers)
    result = await sample(ds, source, actor, follow_redirects=follow_redirects)
    name = source.table or await suggest_table(db, url)
    target = await target_columns(db, source.table)
    result.update(
        table_name=name,
        target_columns=target,
        can_upsert=bool(
            target
            and any(c["pk"] for c in target)
            and await ds.allowed_check(
                action="update-row", actor=actor, resource=TableResource(db.name, name)
            )
        ),
    )
    return result


@post(Confirmation)
async def start_view(ds, actor, source):
    db = await authorized(
        ds,
        actor,
        source.database,
        source.table,
        create_name=source.table_name,
        upsert=source.upsert,
        edit_metadata=bool(source.metadata.model_fields_set),
    )
    preview = verify(ds, source, actor)
    plan = await make_plan(db, source, preview)
    job_id = await enqueue(ds, actor, source, preview, plan)
    return respond({"status_url": ds.urls.path(f"{BASE}/jobs/{job_id}")}, 202)


async def owned_job(datasette, request):
    row = (
        await datasette.get_internal_database().execute(
            "select * from import_from_url_history where id = ?",
            [request.url_vars["job_id"]],
        )
    ).first()
    if (
        not row
        or actor_id(request.actor) != row["actor_id"]
        or not await datasette.allowed(
            action="import-from-url",
            actor=request.actor,
            resource=DatabaseResource(row["database_name"]),
        )
    ):
        return None
    return row


async def stop_view(datasette, request):
    if request.method != "POST":
        return respond({"error": "POST required."}, 405)
    if (
        request.headers.get("content-type", "").partition(";")[0].strip().lower()
        != "application/json"
    ):
        return respond({"error": "Expected application/json."}, 415)
    row = await owned_job(datasette, request)
    if row is None:
        return respond({"error": "Import not found."}, 404)
    keep = request.url_vars["action"] == "stop"
    if not await request_stop(datasette, row["id"], keep=keep):
        message = (
            "There are no rows to keep yet, or the import is already finishing."
            if keep
            else "This import can no longer be cancelled."
        )
        return respond({"error": message}, 409)
    return respond({"status": "stopping" if keep else "cancelling"}, 202)


async def status_view(datasette, request):
    if request.method != "GET":
        return respond({"error": "GET required."}, 405)
    row = await owned_job(datasette, request)
    if row is None:
        return respond({"error": "Import not found."}, 404)
    table_url = None
    if row["status"] in ("completed", "stopped") and await datasette.allowed(
        action="view-table",
        actor=request.actor,
        resource=TableResource(row["database_name"], row["table_name"]),
    ):
        table_url = datasette.urls.table(row["database_name"], row["table_name"])
    data = {
        "status": row["status"],
        "row_count": row["row_count"],
        "table_name": row["table_name"],
        "format": row["format"],
        "source_origin": row["source_origin"],
        "error": row["error"],
        "table_url": table_url,
    }
    if row["content_length"]:
        data.update(
            bytes_read=row["bytes_read"],
            content_length=row["content_length"],
            downloaded=do_filesizeformat(row["bytes_read"]),
            size=do_filesizeformat(row["content_length"]),
        )
    if (
        row["status"] == "running"
        and row["row_count"]
        and row["staging_table"]
        and await datasette.allowed(
            action="view-table",
            actor=request.actor,
            resource=TableResource(row["database_name"], row["staging_table"]),
        )
    ):
        data["staging_url"] = datasette.urls.table(
            row["database_name"], row["staging_table"]
        )
    return respond(data)
