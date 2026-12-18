"""Use Datasette's action system for both the network and SQLite operations."""

from datasette.resources import DatabaseResource, TableResource
from datasette.utils.sqlite import check_structured_write_table

from .errors import ImportProblem


class Denied(ImportProblem):
    pass


async def authorized(
    ds,
    actor,
    database,
    table,
    *,
    create_name=None,
    upsert=False,
    edit_metadata=False,
    use=True,
):
    db = ds.databases.get(database)
    if not db or not db.is_mutable:
        raise Denied("A writable database is required.")
    resource = DatabaseResource(database)
    actions = ["import-from-url"]
    if table is None:
        actions.append("create-table")
    decisions = await ds.allowed_check_many(
        actor=actor, resource=resource, actions=actions
    )
    target = table if table is not None else create_name
    if target is not None:
        resource = TableResource(database, target)
    required = ["insert-row"]
    if table is not None:
        required.append("view-table")
        if edit_metadata:
            required.append("alter-table")
    if upsert:
        required.append("update-row")
    decisions.update(
        await ds.allowed_check_many(actor=actor, resource=resource, actions=required)
    )
    if not all(decisions.values()):
        raise Denied("You do not have permission to import into this destination.")
    if table is not None:
        if not await db.table_exists(table):
            raise ImportProblem("Destination table not found.")
        try:
            await db.execute_fn(lambda conn: check_structured_write_table(conn, table))
        except ValueError:
            raise ImportProblem("Choose an ordinary table for the import.") from None
    if use:
        for decision in decisions.values():
            decision.used()
    return db


async def target_columns(db, table):
    if table is None:
        return None
    columns = await db.table_column_details(table)
    pks = [c for c in columns if c.pk_position]
    return [
        {
            "name": c.name,
            "type": c.type or "",
            "pk": bool(c.pk_position),
            "required": bool(
                c.notnull
                and c.default_value is None
                and not (
                    len(pks) == 1
                    and c.pk_position
                    and (c.type or "").upper() == "INTEGER"
                )
            ),
        }
        for c in columns
        if not c.hidden and not c.generated
    ]


async def make_plan(db, confirmed, preview):
    name = confirmed.table_name
    if (
        not name.strip()
        or any(c in name for c in ("\x00", "\n", "\r"))
        or name.lower().startswith("sqlite_")
    ):
        raise ImportProblem("Choose a valid table name.")
    columns = confirmed.columns
    # A literal column named "a.b" is distinct from key "b" inside "a".
    sources = {(c.source, c.key) for c in columns}
    allowed = {(source, None) for source in preview["sources"]}
    for source, keys in preview.get("unpack", {}).items():
        allowed.update((source, key) for key in keys)
    names = {c.name for c in columns}
    if (
        len(sources) != len(columns)
        or not sources.issubset(allowed)
        or len({n.lower() for n in names}) != len(columns)
        or any(not n.strip() or "\x00" in n for n in names)
    ):
        raise ImportProblem("Choose unique column names and previewed source columns.")

    pks = []
    if confirmed.table is None:
        if confirmed.upsert or any(
            c.type not in ("text", "integer", "float") for c in columns
        ):
            raise ImportProblem("Invalid options for creating a table.")
        if confirmed.pk is not None and confirmed.pk not in names:
            raise ImportProblem("Select an imported column for the primary key.")
        if (
            await db.execute(
                "select 1 from sqlite_master where name = ? collate nocase", [name]
            )
        ).first():
            raise ImportProblem("That name is in use. Choose another table name.")
    else:
        if name != confirmed.table or confirmed.pk is not None:
            raise ImportProblem(
                "The table and primary key must match the existing table."
            )
        target = await target_columns(db, name)
        types = {c["name"]: c["type"] for c in target}
        if any(types.get(c.name) != c.type for c in columns):
            raise ImportProblem("Map to writable columns of the existing table.")
        pks = await db.primary_keys(name)
        if confirmed.upsert and (not pks or not names.issuperset(pks)):
            raise ImportProblem("Upserting requires all primary key columns.")
        if any(c["required"] and c["name"] not in names for c in target):
            raise ImportProblem("Map all required columns.")
    return {
        "table": confirmed.table,
        "table_name": name,
        "pk": confirmed.pk,
        "pks": pks,
        "columns": [c.model_dump() for c in columns],
        "upsert": confirmed.upsert,
        "sources": preview["sources"],
        "format": preview["info"]["format"],
    }
