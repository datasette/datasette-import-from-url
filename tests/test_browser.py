"""Optional browser integration tests. Run with uv run --with playwright pytest tests/test_browser.py."""

import asyncio
from contextlib import asynccontextmanager
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
import pytest_asyncio
from datasette.app import Datasette

from datasette_import_from_url import source, writer

playwright = pytest.importorskip("playwright.async_api")
pytestmark = pytest.mark.asyncio
expect = playwright.expect
DATABASE = "http://localhost/prefix/data"
STREAM_START = b"city\n" + b"Paris\n" * (writer.BATCH_ROWS + 1)
STREAM_END = b"Rome\n" * writer.BATCH_ROWS


@pytest.fixture
def finish_stream():
    return asyncio.Event()


@pytest_asyncio.fixture
async def browser_app(tmp_path, monkeypatch, finish_stream):
    path = tmp_path / "data.db"
    path.touch()
    ds = Datasette([str(path)], settings={"base_url": "/prefix/"})
    ds.root_enabled = True
    fetches = []

    @asynccontextmanager
    async def open_source(url, headers, *, preview, info, follow_redirects=True):
        fetches.append((url, headers, preview))
        if preview and url.endswith(("places.csv", "stream.csv")):
            # The preview's length can be stale or absent on the full download.
            info["content_length"] = 12_345_678
        elif url.endswith("sized-stream.csv"):
            info["content_length"] = len(STREAM_START) + len(STREAM_END)

        async def chunks():
            if url.endswith("arrays.json"):
                yield b'{"longest":[{"n":1},{"n":2}],"places":[{"city":"Rome"}]}'
            elif url.endswith("orders.json"):
                yield (
                    b'[{"id":1,"details":{"id":"A","score":3,"city":"Leeds"},'
                    b'"other":{"city":"Oslo"},"mixed":{"a":1}},'
                    b'{"id":2,"details":{"id":"B","score":4},'
                    b'"other":{"city":"Bergen"},"mixed":2}]'
                )
            elif url.endswith(".json"):
                yield b'{"item":{"ID":42,"id_":7}}'
            elif url.endswith("orders.csv"):
                yield (
                    b'payload\n"{""id"":""A"",""score"":3}"\n'
                    b'"{""id"":""B"",""score"":4}"\n'
                )
            elif url.startswith("https://example.org/initial.csv"):
                yield b"id,label,unused,notes\n1,Paris,x,y\n"
            elif url.endswith("places.csv"):
                yield b"id,label,unused\n1,Paris,x\n"
            elif url.endswith("duplicates.csv"):
                yield b"code,city\n1,Paris\n1,Lyon\n"
            elif url.endswith("stream.csv"):
                yield STREAM_START
                if not preview:
                    # Pause after a committed batch so we can inspect progress.
                    await finish_stream.wait()
                if url.endswith("sized-stream.csv"):
                    yield STREAM_END
            else:
                yield b"key,label\n1,Lyon\n2,Nice\n"

        yield chunks(), "application/json" if url.endswith(".json") else "text/csv"

    monkeypatch.setattr(source, "open_source", open_source)

    async def dispatch(route):
        # Deliver the real Datasette UI and routes through ASGI without a socket.
        req = route.request
        response = await ds.client.request(
            req.method,
            req.url,
            avoid_path_rewrites=True,
            actor={"id": "root"},
            content=req.post_data_buffer,
            headers={"Content-Type": req.headers.get("content-type", "")},
        )
        await route.fulfill(
            status=response.status_code,
            content_type=response.headers.get("content-type"),
            body=response.content,
        )

    await ds.invoke_startup()
    try:
        async with playwright.async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()
            page.set_default_timeout(5000)
            await page.context.route("**/*", dispatch)
            dialog = page.get_by_role("dialog", name="Import from URL")
            yield page, dialog, ds.get_database("data"), fetches
            await browser.close()
    finally:
        await ds.invoke_shutdown()


async def test_create_then_upsert(browser_app):
    page, dialog, db, fetches = browser_app
    await page.goto(DATABASE)

    async def preview(url):
        await page.locator(".page-action-menu summary").click()
        await page.get_by_role("menuitem", name="Import from URL").click()
        await dialog.get_by_label("URL", exact=True).fill(url)
        await dialog.locator(".ifu-source summary").click()
        await dialog.get_by_label("Custom HTTP headers").fill(
            "Authorization: Bearer sample"
        )
        await dialog.get_by_role("button", name="Preview rows").click()

    first = "https://example.org/places.csv"
    second = "http://example.org/updates.csv"
    await preview(first)
    await dialog.get_by_role("cell", name="Paris").wait_for()
    await expect(dialog.locator(".ifu-summary")).to_have_text(
        "CSV · 1 row · 12.3 MB total"
    )
    key = dialog.get_by_role("combobox", name="Primary key")
    chosen = key.locator("option:checked")
    assert await chosen.inner_text() == "Add id_ (integer primary key)"
    await dialog.get_by_label("Name for unused").fill("ID_")
    assert await chosen.inner_text() == "Add id__ (integer primary key)"
    await dialog.get_by_label("Type for unused").select_option(label="Skip column")
    assert await chosen.inner_text() == "Add id_ (integer primary key)"
    await key.select_option(label="id")
    await dialog.get_by_label("Name for id").fill("place_id")
    assert await chosen.inner_text() == "place_id"
    assert (
        await key.locator("option").first.inner_text() == "Add id (integer primary key)"
    )
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").click()
    await page.wait_for_url("**/prefix/data/places")
    await page.get_by_text("Paris", exact=True).first.wait_for()

    await preview(second)
    await expect(dialog.locator(".ifu-summary")).to_have_text("CSV · 2 rows")
    await dialog.get_by_label("Destination for key").select_option("place_id")
    upsert = dialog.get_by_role("checkbox", name="Update rows")
    assert not await upsert.is_checked()
    await upsert.check()
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").wait_for()

    # Keyed JSON suggests _key, but the user can opt into a generated ID.
    third = "https://example.org/keyed.json"
    await page.goto(DATABASE)
    await preview(third)
    assert await chosen.inner_text() == "_key"
    await key.select_option(label="Add id__ (integer primary key)")
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").wait_for()
    assert await db.primary_keys("keyed") == ["id__"]

    assert fetches == [
        (url, {"Authorization": "Bearer sample"}, preview)
        for url in (first, second, third)
        for preview in (True, False)
    ]
    result = await db.execute("select * from places order by place_id")
    assert [dict(row) for row in result] == [
        {"place_id": 1, "label": "Lyon"},
        {"place_id": 2, "label": "Nice"},
    ]


async def test_confirm_before_discarding_import(browser_app):
    page, dialog, db, fetches = browser_app
    await page.goto(DATABASE + "#import-from-url")
    await expect(dialog).to_be_visible()
    confirm = page.get_by_role("alertdialog", name="Discard this import setup?")
    # An untouched form can close immediately.
    await page.mouse.click(2, 2)
    await expect(page).to_have_url(DATABASE)
    await expect(confirm).not_to_be_visible()

    await page.goto(DATABASE + "#import-from-url?url=https://example.org/places.csv")
    await dialog.locator(".ifu-source summary").click()
    headers = dialog.get_by_label("Custom HTTP headers")
    await headers.fill("Authorization: Bearer sample")
    await page.mouse.click(2, 2)
    await confirm.get_by_role("button", name="Keep editing").click()
    await expect(headers).to_have_value("Authorization: Bearer sample")
    assert "sample" not in page.url
    assert not fetches

    await dialog.get_by_role("button", name="Preview rows").click()
    name = dialog.get_by_label("Table name")
    await name.fill("towns")
    await dialog.get_by_label("Name for label").fill("city")
    await page.mouse.click(2, 2)
    await confirm.get_by_role("button", name="Keep editing").click()
    await expect(name).to_have_value("towns")
    await expect(dialog.get_by_label("Name for label")).to_have_value("city")
    assert len(fetches) == 1
    await page.mouse.click(2, 2)
    await confirm.get_by_role("button", name="Discard").click()
    await expect(page).to_have_url(DATABASE)
    await expect(dialog).not_to_be_visible()
    assert not await db.table_exists("towns")

    # The explicit Cancel button has the same behavior as Datasette's Insert.
    await page.goto(DATABASE + "#import-from-url")
    await dialog.get_by_label("URL", exact=True).fill("https://example.org/places.csv")
    await dialog.get_by_role("button", name="Cancel", exact=True).click()
    await expect(page).to_have_url(DATABASE)
    await expect(confirm).not_to_be_visible()


async def test_back_to_preview_after_failed_import(browser_app):
    page, dialog, db, fetches = browser_app
    await page.goto(
        DATABASE + "#import-from-url?url=https://example.org/duplicates.csv"
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    name = dialog.get_by_label("Table name")
    key = dialog.get_by_role("combobox", name="Primary key")
    column = dialog.get_by_label("Name for city")
    title = dialog.get_by_label("Title", exact=True)
    start = dialog.get_by_role("button", name="Start import")
    back = dialog.get_by_role("button", name="Back")
    await name.fill("towns")
    await key.select_option(label="code")
    await column.fill("place")
    await dialog.locator(".ifu-metadata summary").click()
    await title.fill("French towns")
    await start.click()
    await expect(dialog.get_by_role("alert")).to_contain_text("duplicate key")
    assert not await db.table_exists("towns")
    await page.mouse.click(2, 2)
    confirm = page.get_by_role("alertdialog")
    await confirm.get_by_role("button", name="Keep editing").click()

    # Simulate returning from the staging table with the failed job in history.
    await page.evaluate(
        "history.replaceState({ importFromUrlJob: 'a'.repeat(32), other: 1 }, '')"
    )
    await back.click()
    assert await page.evaluate("history.state") == {"other": 1}
    await expect(dialog.get_by_role("alert")).not_to_be_visible()
    await expect(name).to_have_value("towns")
    await expect(key.locator("option:checked")).to_have_text("code")
    await expect(column).to_have_value("place")
    await expect(title).to_have_value("French towns")
    await key.select_option(label="Add id (integer primary key)")
    await start.click()
    await dialog.get_by_role("link", name="View table").wait_for()
    await expect(back).not_to_be_visible()
    assert [preview for _, _, preview in fetches] == [True, False, False]
    assert await db.primary_keys("towns") == ["id"]
    rows = await db.execute("select id, code, place from towns order by id")
    assert [tuple(row) for row in rows] == [(1, 1, "Paris"), (2, 1, "Lyon")]


async def test_backdrop_leaves_background_job_running(browser_app, finish_stream):
    page, dialog, db, _ = browser_app
    await page.goto(DATABASE + "#import-from-url?url=https://example.org/stream.csv")
    await dialog.get_by_role("button", name="Preview rows").click()
    await dialog.get_by_label("Table name").fill("towns")
    await dialog.get_by_role("button", name="Start import").click()
    await expect(dialog.get_by_role("link", name="View rows so far")).to_be_visible()
    await page.mouse.click(2, 2)
    await expect(page).to_have_url(DATABASE)
    await expect(page.get_by_role("alertdialog")).not_to_be_visible()
    finish_stream.set()
    async with asyncio.timeout(5):
        while not await db.table_exists("towns"):
            await asyncio.sleep(0.01)
    assert (await db.execute("select count(*) from towns")).single_value() == 1001


async def test_view_rows_and_cancel_import(browser_app):
    page, dialog, db, _ = browser_app
    await page.goto(
        DATABASE + "#import-from-url?url=https://example.org/stream.csv"
        "&metadata.source=City+records&table_name=city_records&expected_rows=2500"
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    await dialog.get_by_role("button", name="Start import").click()
    rows = dialog.get_by_role("link", name="View rows so far")
    await expect(rows).to_be_visible()
    context = dialog.locator(".ifu-context")
    await expect(context.locator("strong")).to_have_text("City records")
    await expect(context).to_contain_text("CSV from example.org")
    await expect(context.locator("code")).to_have_text("city_records")
    await expect(dialog.locator(".ifu-percent")).to_have_text("40%")
    assert await rows.get_attribute("target") is None
    await rows.click()
    await page.get_by_text("Paris", exact=True).first.wait_for()
    assert page.url.startswith(DATABASE + "/_import_")
    assert len(page.context.pages) == 1
    assert not await db.table_exists("city_records")

    await page.go_back()
    await expect(rows).to_be_visible()
    await expect(context.locator("strong")).to_have_text("City records")
    await expect(context.locator("code")).to_have_text("city_records")
    await expect(dialog.locator(".ifu-percent")).to_have_text("40%")
    await expect(dialog.get_by_role("button", name="Close")).to_be_visible()
    await dialog.get_by_role("button", name="Cancel and discard").click()
    await expect(dialog.get_by_role("status")).to_have_text("Import cancelled.")
    await expect(rows).not_to_be_visible()
    assert not await db.table_names()

    await dialog.get_by_role("button", name="Close").click()
    await expect(page).to_have_url(DATABASE)
    await page.goto(DATABASE + "#import-from-url")
    await expect(dialog.get_by_role("button", name="Preview rows")).to_be_visible()


@pytest.mark.parametrize("width", [390, 1100])
async def test_stop_and_keep_rows(browser_app, width):
    page, dialog, db, _ = browser_app
    await page.set_viewport_size({"width": width, "height": 740})
    await page.goto(
        DATABASE + "#import-from-url?url=https://example.org/stream.csv&table_name=kept"
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    await dialog.get_by_role("button", name="Start import").click()
    keep = dialog.get_by_role("button", name="Stop and keep rows")
    discard = dialog.get_by_role("button", name="Cancel and discard")
    await expect(keep).to_be_visible()
    await expect(discard).to_be_visible()
    await expect(dialog.get_by_role("button", name="Close")).to_be_visible()
    assert await dialog.evaluate("el => el.scrollWidth <= el.clientWidth")
    await keep.click()
    await expect(dialog.get_by_role("status")).to_have_text("Kept 1,000 rows.")
    await expect(keep).not_to_be_visible()
    await expect(discard).not_to_be_visible()
    await expect(
        dialog.get_by_role("link", name="View rows so far")
    ).not_to_be_visible()
    await dialog.get_by_role("link", name="View table").click()
    await expect(page).to_have_url(DATABASE + "/kept")
    assert await db.table_names() == ["kept"]
    assert (await db.execute("select count(*) from kept")).single_value() == 1000


@pytest.mark.parametrize("hint", ["", "&expected_rows=2500"])
async def test_progress_uses_full_download_length(browser_app, finish_stream, hint):
    page, dialog, _, _ = browser_app
    await page.goto(
        DATABASE + "#import-from-url?url=https://example.org/sized-stream.csv" + hint
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(dialog.locator(".ifu-summary")).to_contain_text("12.3 MB total")
    await dialog.get_by_role("button", name="Start import").click()
    await expect(dialog.get_by_role("link", name="View rows so far")).to_be_visible()
    progress = dialog.get_by_role("progressbar")
    status = dialog.get_by_role("status")
    total = len(STREAM_START) + len(STREAM_END)
    await expect(progress).to_have_attribute("max", str(total))
    await expect(progress).to_have_attribute("value", str(len(STREAM_START)))
    await expect(dialog.locator(".ifu-percent")).to_have_text("54%")
    await expect(status).to_have_text("Loaded 1,000 rows · 6.0 kB of 11.0 kB")

    finish_stream.set()
    await expect(status).to_have_text("Imported 2,001 rows.")
    await expect(progress).not_to_be_visible()


@pytest.mark.parametrize(
    "estimate,existing",
    [("2500", False), ("500", True), ("", False), ("0", True), ("12.5", False)],
)
async def test_expected_rows_is_only_a_hint(
    browser_app, finish_stream, estimate, existing
):
    page, dialog, db, _ = browser_app
    if existing:
        await db.execute_write("create table stream(city text)")
    url = DATABASE + ("/stream" if existing else "")
    url += "#import-from-url?url=https://example.org/stream.csv"
    if estimate:
        url += "&expected_rows=" + estimate
    await page.goto(url)
    await dialog.get_by_role("button", name="Preview rows").click()
    await dialog.get_by_role("button", name="Start import").click()
    await expect(dialog.get_by_role("link", name="View rows so far")).to_be_visible()
    progress = dialog.get_by_role("progressbar")
    status = dialog.get_by_role("status")
    percent = dialog.locator(".ifu-percent")
    if estimate in ("2500", "500"):
        await expect(progress).to_have_attribute("max", estimate)
        await expect(progress).to_have_attribute("value", str(min(1000, int(estimate))))
        await expect(status).to_contain_text(f"{int(estimate):,} expected")
        if estimate == "2500":
            await expect(percent).to_be_visible()
            await expect(percent).to_have_text("40%")
        else:
            await expect(percent).not_to_be_visible()
    else:
        assert "expected_rows" not in page.url
        assert await progress.get_attribute("value") is None
        await expect(percent).not_to_be_visible()
        await expect(status).to_have_text("Loaded 1,000 rows so far…")

    finish_stream.set()
    await expect(status).to_have_text("Imported 1,001 rows.")
    await expect(dialog.get_by_role("link", name="View table")).to_be_visible()
    await expect(progress).not_to_be_visible()
    assert (await db.execute("select count(*) from stream")).first()[0] == 1001


async def test_link_create_then_upsert(browser_app):
    page, dialog, db, fetches = browser_app
    url = "https://example.org/initial.csv?city=New+York&code=A%2BB"
    await page.goto(
        DATABASE
        + "#import-from-url?"
        + urlencode({"url": url})
        + "&format=csv&table_name=places&pk=id&name.id=place_id&type.id=text"
        + "&skip=unused&skip=notes&headers=Authorization%3A+sample&token=ignored"
    )
    await expect(dialog.get_by_label("URL", exact=True)).to_have_value(url)
    await expect(dialog.get_by_label("Format")).to_have_value("csv")
    await expect(dialog.get_by_label("Custom HTTP headers")).to_have_value("")
    assert "headers=" not in page.url and "token=" not in page.url
    assert not fetches
    preview = dialog.get_by_role("button", name="Preview rows")
    start = dialog.get_by_role("button", name="Start import")
    view = dialog.get_by_role("link", name="View table")
    await preview.click()
    await expect(dialog.get_by_label("Table name")).to_have_value("places")
    await expect(dialog.get_by_label("Name for id")).to_have_value("place_id")
    await expect(dialog.get_by_label("Type for id")).to_have_value("text")
    await expect(dialog.locator(".ifu-pk option:checked")).to_have_text("place_id")
    for column in ("unused", "notes"):
        await expect(dialog.get_by_label(f"Type for {column}")).to_have_value("")
    assert fetches == [(url, {}, True)]

    # Linked settings are editable. The import uses the reviewed table name.
    await dialog.get_by_label("Table name").fill("cities")
    await start.click()
    await view.wait_for()
    await expect(dialog.locator(".ifu-context")).to_have_text(
        "CSV from example.org → cities"
    )
    assert await db.primary_keys("cities") == ["place_id"]
    assert dict((await db.execute("select * from cities")).first()) == {
        "place_id": "1",
        "label": "Paris",
    }

    updates = "https://example.org/updates.csv"
    await page.goto(
        f"{DATABASE}/cities#import-from-url?url={updates}&name.key=place_id&upsert=1"
    )
    await preview.click()
    await expect(dialog.get_by_label("Destination for key")).to_have_value("place_id")
    await expect(dialog.get_by_role("checkbox", name="Update rows")).to_be_checked()
    await start.click()
    await view.wait_for()
    result = await db.execute("select * from cities order by place_id")
    assert [tuple(row) for row in result] == [("1", "Lyon"), ("2", "Nice")]


async def test_link_json_and_navigation(browser_app):
    page, dialog, _, fetches = browser_app
    base = DATABASE + "?_size=10"
    await page.goto(base + "#import-from-url")
    await expect(dialog).to_be_visible()
    url = "https://example.org/arrays.json"
    await page.goto(
        f"{base}#import-from-url?url={url}&format=json&json_key=places&pk=city"
    )
    await expect(dialog.get_by_label("JSON array key")).to_have_value("places")
    await expect(dialog.get_by_label("Format")).to_have_value("json")
    assert not fetches
    for attempt in range(2):
        if attempt:
            await dialog.get_by_role("button", name="Back").click()
        await dialog.get_by_role("button", name="Preview rows").click()
        await expect(dialog.get_by_role("cell", name="Rome")).to_be_visible()
        await expect(dialog.locator(".ifu-pk option:checked")).to_have_text("city")
    await page.keyboard.press("Escape")
    await page.get_by_role("alertdialog").get_by_role("button", name="Discard").click()
    await expect(dialog).not_to_be_visible()
    await expect(page).to_have_url(base)
    assert fetches == [(url, {}, True)] * 2


async def test_unpack_preview_and_share(browser_app):
    page, dialog, db, fetches = browser_app
    url = "https://example.org/orders.json"
    await page.goto(f"{DATABASE}#import-from-url?url={url}")
    preview = dialog.get_by_role("button", name="Preview rows")
    await preview.click()
    details = dialog.get_by_role("checkbox", name="Unpack JSON from details")
    other = dialog.get_by_role("checkbox", name="Unpack JSON from other")
    await expect(details).not_to_be_checked()
    await expect(
        dialog.get_by_role("checkbox", name="Unpack JSON from mixed")
    ).to_have_count(0)
    name = dialog.get_by_label("Name for details.id")
    score = dialog.get_by_label("Type for details.score")
    raw = dialog.get_by_label("Type for details", exact=True)
    raw_other = dialog.get_by_label("Type for other", exact=True)
    await expect(name).to_have_count(0)
    await expect(raw).to_have_value("text")
    await details.check()
    await expect(raw).to_have_value("")
    await expect(name).to_have_value("details_id")
    await expect(score).to_have_value("integer")
    await expect(dialog.get_by_role("cell", name="Leeds", exact=True)).to_be_visible()
    await name.fill("code")
    await score.select_option("float")
    await dialog.get_by_role("combobox", name="Primary key").select_option(label="code")

    # Rebuild the preview from the same sample, preserving edits and the key.
    await other.check()
    await expect(raw_other).to_have_value("")
    await other.uncheck()
    await expect(raw_other).to_have_value("text")
    await expect(dialog.get_by_label("Name for other.city")).to_have_count(0)
    await other.check()
    await raw_other.select_option("text")
    await expect(dialog.get_by_label("Name for details.city")).to_have_value(
        "details_city"
    )
    await expect(dialog.get_by_label("Name for other.city")).to_have_value("other_city")
    await expect(dialog.locator(".ifu-pk option:checked")).to_have_text("code")
    assert fetches == [(url, {}, True)]
    params = parse_qs(urlsplit(page.url).fragment.split("?", 1)[1])
    assert params["unpack"] == ["details", "other"]
    assert params["name.details.id"] == ["code"]
    assert params["type.details.score"] == ["float"]
    assert "skip" not in params
    assert params["type.other"] == ["text"]
    assert params["pk"] == ["details.id"]

    await page.reload()
    await expect(dialog).to_be_visible()
    assert fetches == [(url, {}, True)]
    await preview.click()
    await expect(details).to_be_checked()
    await expect(other).to_be_checked()
    await expect(name).to_have_value("code")
    await expect(score).to_have_value("float")
    await expect(raw).to_have_value("")
    await expect(raw_other).to_have_value("text")
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").wait_for()
    assert await db.primary_keys("orders") == ["code"]
    assert "details" not in await db.table_columns("orders")
    result = await db.execute(
        "select id, code, score, typeof(score), details_city, other_city, "
        "json_extract(other, '$.city') from orders order by id"
    )
    assert [tuple(row) for row in result] == [
        (1, "A", 3.0, "real", "Leeds", "Oslo", "Oslo"),
        (2, "B", 4.0, "real", None, "Bergen", "Bergen"),
    ]


@pytest.mark.parametrize(
    "options, destination",
    [
        ("", ""),
        ("&name.payload=payload", "payload"),
        ("&name.payload=payload&skip=payload", ""),
    ],
)
async def test_unpack_csv_into_existing_table(browser_app, options, destination):
    page, dialog, db, _ = browser_app
    await db.execute_write(
        "create table orders (code text primary key, score integer, payload text)"
    )
    await db.execute_write(
        "insert into orders values ('A', 1, json_object('id', 'original'))"
    )
    await page.goto(
        DATABASE + "/orders#import-from-url?url=https://example.org/orders.csv"
        "&unpack=payload&name.payload.id=code&upsert=1" + options
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(
        dialog.get_by_label("Destination for payload", exact=True)
    ).to_have_value(destination)
    await expect(dialog.get_by_label("Destination for payload.id")).to_have_value(
        "code"
    )
    await expect(dialog.get_by_label("Destination for payload.score")).to_have_value(
        "score"
    )
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").wait_for()
    result = await db.execute(
        "select code, score, json_extract(payload, '$.id') from orders order by code"
    )
    assert [tuple(row) for row in result] == [
        ("A", 3, "A" if destination else "original"),
        ("B", 4, "B" if destination else None),
    ]


async def test_agent_panel_opens_suggestion_without_fetching(browser_app):
    tools = pytest.importorskip("datasette_agent.tools")
    messages = pytest.importorskip("datasette_agent.messages")
    page, _, db, fetches = browser_app
    actor = {"id": "root"}
    ds = db.ds
    response = await ds.client.post("/-/agent/api/conversations", json={}, actor=actor)
    conversation = response.json()["conversation_id"]
    tool = next(
        t for t in await tools.get_agent_tools(ds) if t.name == "show_import_url_form"
    )
    url = "https://example.org/orders.csv"
    result = await tools.execute_agent_tool(
        tool,
        ds,
        actor,
        conversation_id=conversation,
        supports_browser_tasks=True,
        arguments={
            "database": "data",
            "url": url,
            "table_name": "orders",
            "unpack": ["payload"],
            "pk": "payload.id",
            "name": {"payload.id": "order_id"},
        },
    )
    await messages.insert_message(
        ds.get_internal_database(),
        conversation,
        messages.make_tool_message_dict(tool.name, result, "suggestion"),
    )
    await page.goto(f"http://localhost/prefix/-/agent/{conversation}")
    dialog = page.frame_locator(".agent-panel-frame-ready").get_by_role(
        "dialog", name="Import from URL"
    )
    await expect(dialog.get_by_label("URL", exact=True)).to_have_value(url)
    assert not fetches
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(dialog.get_by_label("Unpack JSON from payload")).to_be_checked()
    await expect(dialog.locator(".ifu-pk option:checked")).to_have_text("order_id")
    await expect(dialog.get_by_label("Type for payload", exact=True)).to_have_value("")
    assert fetches == [(url, {}, True)]
    assert not await db.table_exists("orders")


async def test_share_column_settings_without_pasted_url(browser_app):
    page, dialog, _, fetches = browser_app
    base = DATABASE + "?_size=10"
    await page.goto(base)
    await page.locator(".page-action-menu summary").click()
    await page.get_by_role("menuitem", name="Import from URL").click()
    await expect(page).to_have_url(base + "#import-from-url")
    source = "https://example.org/initial.csv?x=one&y=two+three"
    await dialog.get_by_label("URL", exact=True).fill(source)
    await dialog.locator(".ifu-source summary").click()
    await dialog.get_by_label("Custom HTTP headers").fill(
        "Authorization: Bearer private"
    )
    await dialog.get_by_label("Format").select_option("csv")
    await expect(page).to_have_url(base + "#import-from-url?format=csv")
    await dialog.get_by_role("button", name="Preview rows").click()
    await dialog.get_by_label("Table name").fill("new places")
    await dialog.get_by_role("combobox", name="Primary key").select_option(label="id")
    await dialog.get_by_label("Name for id").fill("City & ID")
    await dialog.get_by_label("Type for id").select_option("text")
    for column in ("unused", "notes"):
        await dialog.get_by_label(f"Type for {column}").select_option("")
    await dialog.get_by_label("Type for notes").select_option("text")
    shared = page.url
    assert parse_qs(urlsplit(shared).fragment.split("?", 1)[1]) == {
        "format": ["csv"],
        "table_name": ["new places"],
        "pk": ["id"],
        "name.id": ["City & ID"],
        "type.id": ["text"],
        "skip": ["unused"],
        "type.notes": ["text"],
    }
    await page.go_back()
    await expect(page).to_have_url(base)
    await expect(dialog).not_to_be_visible()
    await page.go_forward()
    await expect(page).to_have_url(shared)
    await expect(dialog.get_by_label("Custom HTTP headers")).to_have_value("")
    assert fetches == [(source, {"Authorization": "Bearer private"}, True)]
    await expect(dialog.get_by_label("URL", exact=True)).to_have_value("")
    await dialog.get_by_label("URL", exact=True).fill(source)
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(dialog.get_by_label("Table name")).to_have_value("new places")
    await expect(dialog.locator(".ifu-pk option:checked")).to_have_text("City & ID")
    await expect(dialog.get_by_label("Type for unused")).to_have_value("")
    assert fetches[-1] == (source, {}, True)


async def test_link_with_unavailable_options(browser_app):
    page, dialog, db, fetches = browser_app
    await db.execute_write("create table towns (label text)")
    await page.goto(
        DATABASE + "/towns#import-from-url?url=https://example.org/updates.csv"
        "&name.key=missing&upsert=1&table_name=elsewhere"
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(dialog.get_by_role("alert")).to_contain_text("No destination")
    await expect(dialog.get_by_role("alert")).to_contain_text("Upsert is unavailable")
    await expect(dialog.get_by_label("Destination for key")).to_have_value("")
    await expect(dialog.get_by_label("Update rows")).not_to_be_checked()
    await expect(dialog.get_by_label("Table name")).not_to_be_visible()
    assert "elsewhere" not in page.url
    assert fetches == [("https://example.org/updates.csv", {}, True)]


async def test_link_override_suggested_key_and_handle_missing_columns(browser_app):
    page, dialog, _, _ = browser_app
    link = DATABASE + "#import-from-url?url=https://example.org/keyed.json"
    await page.goto(link + "&pk=&type.ID=invalid&skip=absent")
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(dialog.locator(".ifu-pk option:checked")).to_have_text(
        "Add id__ (integer primary key)"
    )
    await expect(dialog.get_by_role("alert")).to_contain_text(
        "No source column “absent”"
    )
    await expect(dialog.get_by_role("alert")).to_contain_text("Unknown type for “ID”")
    await expect(dialog.get_by_label("Type for ID", exact=True)).to_have_value(
        "integer"
    )
    await page.goto(link + "&pk=_key&skip=_key")
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(dialog.get_by_role("alert")).to_contain_text("Cannot use “_key”")
    await expect(dialog.locator(".ifu-pk")).to_have_value("")
    await page.goto(DATABASE + "#other")
    await expect(dialog).not_to_be_visible()
    await expect(page).to_have_url(DATABASE + "#other")


async def test_public_metadata_and_back(browser_app):
    page, dialog, db, _ = browser_app
    public = "https://example.org/catalog/places"
    params = {
        "url": "https://example.org/places.csv",
        "metadata.source_url": public,
        "metadata.source": "City & County",
    }
    await page.goto(DATABASE + "#import-from-url?" + urlencode(params))
    preview = dialog.get_by_role("button", name="Preview rows")
    await preview.click()
    summary = dialog.locator(".ifu-metadata summary")
    await expect(summary).to_contain_text(public)
    await summary.click()
    await expect(dialog.get_by_label("Source", exact=True)).to_have_value(
        "City & County"
    )
    await dialog.get_by_label("Title", exact=True).fill("Places")
    await dialog.get_by_label("Description").fill("City locations")
    await dialog.get_by_role("button", name="Back").click()
    assert "metadata.title=Places" in page.url
    assert parse_qs(urlsplit(page.url).fragment.split("?", 1)[1])["url"] == [
        params["url"]
    ]
    await preview.click()
    await expect(dialog.get_by_label("Source URL", exact=True)).to_have_value(public)
    await expect(dialog.get_by_label("Title", exact=True)).to_have_value("Places")
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").wait_for()
    await expect(dialog.locator(".ifu-context strong")).to_have_text("Places")
    assert await db.ds.get_resource_metadata("data", "places") == {
        "title": "Places",
        "description": "City locations",
        "source_url": public,
        "source": "City & County",
    }


async def test_replacing_linked_url_removes_previous_attribution(browser_app):
    page, dialog, _, _ = browser_app
    await page.goto(
        DATABASE + "#import-from-url?url=https://example.org/places.csv"
        "&metadata.source=Places&metadata.source_url=https://example.org/catalog"
        "&expected_rows=500"
    )
    await expect(dialog.locator(".ifu-source input[type=checkbox]")).to_have_count(0)
    await dialog.get_by_label("URL", exact=True).fill(
        "https://example.org/initial.csv?signature=private"
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    await expect(page).to_have_url(DATABASE + "#import-from-url")
    await dialog.locator(".ifu-metadata summary").click()
    await expect(dialog.get_by_label("Source", exact=True)).to_have_value("")
    await expect(dialog.get_by_label("Source URL", exact=True)).to_have_value("")


async def test_clear_automatic_source_link(browser_app):
    page, dialog, db, _ = browser_app
    await page.goto(DATABASE + "#import-from-url")
    source = "https://example.org/places.csv"
    await dialog.get_by_label("URL", exact=True).fill(source)
    await dialog.get_by_role("button", name="Preview rows").click()
    await dialog.locator(".ifu-metadata summary").click()
    link = dialog.get_by_label("Source URL", exact=True)
    await expect(link).to_have_value(source)
    assert "example.org" not in page.url
    await link.fill("")
    await dialog.get_by_label("License", exact=True).fill("CC0")
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").wait_for()
    assert await db.ds.get_resource_metadata("data", "places") == {"license": "CC0"}


async def test_existing_metadata_precedes_link_suggestions(browser_app):
    page, dialog, db, _ = browser_app
    await db.execute_write("create table places(label text)")
    await db.ds.set_resource_metadata(
        "data", "places", "source_url", "https://example.org/existing"
    )
    await page.goto(
        DATABASE
        + "/places#import-from-url?url=https://example.org/places.csv&metadata.source_url=https://example.org/other&metadata.source=Other"
    )
    await dialog.get_by_role("button", name="Preview rows").click()
    await dialog.locator(".ifu-metadata summary").click()
    await expect(dialog.get_by_label("Source URL", exact=True)).to_have_value(
        "https://example.org/existing"
    )
    await expect(dialog.get_by_label("Source", exact=True)).to_have_value("")
    await dialog.get_by_label("Source URL", exact=True).fill(
        "https://example.org/corrected"
    )
    await dialog.get_by_role("button", name="Start import").click()
    await dialog.get_by_role("link", name="View table").wait_for()
    assert await db.ds.get_resource_metadata("data", "places") == {
        "source_url": "https://example.org/corrected"
    }
