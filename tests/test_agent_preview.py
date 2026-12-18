"""Exercise Agent's real tool execution, suspension and approval replay."""

import json
from contextlib import asynccontextmanager
from html import escape

import httpcore2
import pytest

tools = pytest.importorskip("datasette_agent.tools")
questions = pytest.importorskip("datasette_agent.questions")
pytest_plugins = ("test_import_from_url",)
pytestmark = pytest.mark.asyncio
ROOT = {"id": "root"}
URL = "https://example.org/orders.json?limit=20&order=created"


async def preview(ds, *, actor=ROOT, arguments=None, **kwargs):
    tool = next(
        t for t in await tools.get_agent_tools(ds) if t.name == "preview_import_url"
    )
    result = await tools.execute_agent_tool(
        tool,
        ds,
        actor,
        arguments={"database": "data", "url": URL, **(arguments or {})},
        **kwargs,
    )
    return json.loads(result)


async def test_question_before_fetch_and_single_use_approval(ds, download):
    download["data"] = b'{"orders":[{"order_id":10,"customer":{"id":"001"}}]}'
    conversation = await ds.client.post(
        "/-/agent/api/conversations", json={}, actor=ROOT
    )
    call = {
        "conversation_id": conversation.json()["conversation_id"],
        "tool_call_id": "preview",
        "supports_questions": True,
        "auto_approve": True,
    }
    with pytest.raises(questions.QuestionPending) as pending:
        await preview(ds, **call)
    question = pending.value.question
    assert question["question_type"] == "boolean"
    assert question["options"] is None
    assert escape(URL) in question["html"]
    assert "<a " not in question["html"]
    assert "model" in question["prompt"]
    assert not download["requests"]

    internal = ds.get_internal_database()
    await internal.execute_write(
        "update agent_questions set status = 'answered', answer_json = ? where id = ?",
        [json.dumps(True), question["id"]],
    )
    # A different target must require its own approval, even on a reused call ID.
    with pytest.raises(questions.QuestionPending):
        await preview(ds, arguments={"url": URL + "&extra=1"}, **call)
    assert not download["requests"]
    result = await preview(ds, **call)
    assert result["ok"]
    assert result["rows"] == [{"order_id": 10, "customer": {"id": "001"}}]
    assert result["format"] == "json"
    assert result["json_key"] == "orders"
    assert result["unpack"] == {"customer": {"id": "text"}}
    assert "token" not in result and "headers" not in result
    with pytest.raises(questions.QuestionPending):
        await preview(ds, **call)
    assert download["requests"] == [(URL, {}, True)]
    assert not (await internal.execute("select * from import_from_url_history")).rows


@pytest.mark.parametrize("answer", [None, False, "Fetch preview", "yes", 1])
async def test_cannot_implicitly_approve(ds, download, answer):
    callback = (lambda q: answer) if answer is not None else None
    result = await preview(ds, auto_approve=True, ask_user_callback=callback)
    assert not result["ok"]
    assert not download["requests"]


@pytest.mark.parametrize(
    "actor,arguments",
    [
        (None, {}),
        ({"id": "fetch-only"}, {}),
        ({"id": "write-only"}, {"table": "cities"}),
        (ROOT, {"url": "http://127.0.0.1/"}),
        (ROOT, {"url": "https://user:private@example.org/"}),
        (ROOT, {"headers": {"Authorization": "private"}}),
        (ROOT, {"format": "csv", "json_key": "items"}),
        (ROOT, {"table": "missing"}),
    ],
)
async def test_invalid_request_is_rejected_before_asking(
    ds, download, actor, arguments
):
    result = await preview(
        ds,
        actor=actor,
        arguments=arguments,
        ask_user_callback=lambda q: pytest.fail("asked"),
    )
    assert not result["ok"]
    assert "private" not in result["error"]
    assert not download["requests"]


async def test_cli_shows_rewritten_url_and_returns_destination(ds, download):
    url = "https://github.com/user/repo/blob/main/file.csv"

    def approve(q):
        assert not download["requests"]
        assert q["question_type"] == "boolean"
        assert url in q["text"]
        assert "https://raw.githubusercontent.com/user/repo/main/file.csv" in q["text"]
        return True

    result = await preview(
        ds,
        arguments={"url": url, "table": "cities"},
        ask_user_callback=approve,
        auto_approve=True,
    )
    assert result["ok"]
    assert result["rows"][0]["name"] == "London"
    assert result["target_columns"][0]["pk"]
    assert result["can_upsert"]


async def test_does_not_follow_redirects(ds, monkeypatch):
    calls = []

    @asynccontextmanager
    async def stream(pool, method, url, *, headers, extensions):
        calls.append(url)
        assert len(calls) == 1
        yield httpcore2.Response(
            302, headers={"Location": "https://other.example.org/data"}
        )

    monkeypatch.setattr(httpcore2.AsyncConnectionPool, "stream", stream)
    result = await preview(ds, ask_user_callback=lambda q: True)
    assert len(calls) == 1
    assert not result["ok"]
    assert "redirect" in result["error"]


async def test_model_output_keeps_schema_and_limits_rows(ds, download):
    download["data"] = json.dumps(
        [{"id": i, "item": {"notes": "x" * 2000}} for i in range(30)]
    ).encode()
    result = await preview(ds, ask_user_callback=lambda q: True)
    assert result["previewed_rows"] == 20
    assert result["limited"]
    assert 0 < len(result["rows"]) < 20
    assert result["unpack"] == {"item": {"notes": "text"}}
    assert len(json.dumps(result, separators=(",", ":"))) <= 10000
