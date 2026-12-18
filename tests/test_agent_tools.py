"""Run with uv run --with datasette-agent python -m pytest tests/test_agent_tools.py."""

import json
from html import unescape
from urllib.parse import parse_qs

import pytest

agent_tools = pytest.importorskip("datasette_agent.tools")
pytest_plugins = ("test_import_from_url",)
pytestmark = pytest.mark.asyncio
ROOT = {"id": "root"}
SOURCE = {"database": "data", "url": "https://example.org/data?q=A+B&a=%20#part"}


async def call(ds, arguments, *, actor=ROOT, interactive=False):
    tools = {t.name: t for t in await agent_tools.get_agent_tools(ds)}
    return json.loads(
        await agent_tools.execute_agent_tool(
            tools["show_import_url_form"],
            ds,
            actor,
            arguments={**SOURCE, **arguments},
            supports_browser_tasks=interactive,
        )
    )


async def test_guide_and_tool_schemas(ds):
    tools = {t.name: t for t in await agent_tools.get_agent_tools(ds)}
    guide = json.loads(
        await agent_tools.execute_agent_tool(
            tools["import_url_docs"], ds, ROOT, arguments={}
        )
    )["guide"]
    for name in ("preview_import_url", "show_import_url_form"):
        assert name in guide
        schema = tools[name].input_schema
        assert set(schema["required"]) == {"database", "url"}
        assert "headers" not in schema["properties"]


@pytest.mark.parametrize("interactive", [True, False])
async def test_suggest_new_table(ds, download, interactive):
    result = await call(
        ds,
        {
            "format": "json",
            "json_key": "results + more",
            "table_name": "<orders>",
            "unpack": ["customer", "details"],
            "pk": "customer.id",
            "name": {"customer.id": "customer_id", "details.a&b": "x+y"},
            "type": {"details.a&b": "text"},
            "skip": ["customer", "details.old"],
        },
        interactive=interactive,
    )
    assert result["ok"]
    path = result["path"]
    page, params = path.split("#import-from-url?")
    assert page == "/data"
    assert parse_qs(params) == {
        "url": [SOURCE["url"]],
        "format": ["json"],
        "json_key": ["results + more"],
        "table_name": ["<orders>"],
        "unpack": ["customer", "details"],
        "pk": ["customer.id"],
        "name.customer.id": ["customer_id"],
        "name.details.a&b": ["x+y"],
        "type.details.a&b": ["text"],
        "skip": ["customer", "details.old"],
    }
    assert path in unescape(result["_html"])
    assert "data-agent-panel-link" in result["_html"]
    assert "&lt;orders&gt;" in result["_html"]
    assert result.get("_panel_url") == (path if interactive else None)
    assert not download["requests"]
    assert not await ds.get_database("data").table_exists("<orders>")
    assert not (
        await ds.get_internal_database().execute(
            "select * from import_from_url_history"
        )
    ).rows


async def test_suggest_existing_table(ds, download, monkeypatch):
    db = ds.get_database("data")
    table = "items / locations #1"
    await db.execute_write(
        f'create table "{table}" (id integer primary key, name text)'
    )
    await ds.refresh_schemas()
    monkeypatch.setitem(ds._settings, "base_url", "/prefix/")
    monkeypatch.setattr(db, "route", "public route")
    result = await call(ds, {"table": table, "name": {"city": "name"}, "upsert": True})
    assert result["ok"]
    page, params = result["path"].split("#import-from-url?")
    assert page == ds.urls.table("data", table)
    assert page.startswith("/prefix/")
    assert parse_qs(params) == {
        "url": [SOURCE["url"]],
        "name.city": ["name"],
        "upsert": ["1"],
    }
    assert not download["requests"]


async def test_explicit_generated_key(ds):
    result = await call(ds, {"pk": ""})
    assert parse_qs(result["path"].split("?")[1], keep_blank_values=True)["pk"] == [""]


@pytest.mark.parametrize(
    "actor, options",
    [
        (None, {}),
        ({"id": "write-only"}, {"table": "cities"}),
        ({"id": "fetch-only"}, {}),
        ({"id": "editor"}, {"table": "cities", "upsert": True}),
        (ROOT, {"table": "missing"}),
        (ROOT, {"table": "cities", "pk": "id"}),
        (ROOT, {"upsert": True}),
        (ROOT, {"pk": "id", "skip": ["id"]}),
        (ROOT, {"type": {"id": "unsupported"}}),
        (ROOT, {"format": "csv", "json_key": "cities"}),
        (ROOT, {"url": "http://127.0.0.1/"}),
        (ROOT, {"url": "https://user:private@example.org/"}),
        (ROOT, {"headers": {"Authorization": "private"}}),
        (ROOT, {"token": "private"}),
    ],
)
async def test_rejected_suggestion(ds, download, actor, options):
    result = await call(ds, options, actor=actor, interactive=True)
    assert set(result) == {"ok", "error"}
    assert not result["ok"]
    assert "private" not in result["error"]
    assert not download["requests"]
