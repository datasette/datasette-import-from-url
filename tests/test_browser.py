"""Optional browser integration test. Run with uv run --with playwright pytest tests/test_browser.py."""

from contextlib import asynccontextmanager

import pytest
from datasette.app import Datasette

from datasette_import_from_url import source

playwright = pytest.importorskip("playwright.async_api")


@pytest.mark.asyncio
async def test_create_then_upsert(tmp_path, monkeypatch):
    path = tmp_path / "data.db"
    path.touch()
    ds = Datasette([str(path)], settings={"base_url": "/prefix/"})
    ds.root_enabled = True
    fetches = []

    @asynccontextmanager
    async def open_source(url, headers, *, preview, info):
        fetches.append((url, headers, preview))

        async def chunks():
            if url.endswith(".json"):
                yield b'{"item":{"ID":42,"id_":7}}'
            elif url.endswith("places.csv"):
                yield b"id,label,unused\n1,Paris,x\n"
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
            await page.route("**/*", dispatch)
            await page.goto("http://localhost/prefix/data")
            dialog = page.get_by_role("dialog", name="Import from URL")

            async def preview(url):
                await page.locator(".page-action-menu summary").click()
                await page.get_by_role("menuitem", name="Import from URL").click()
                await dialog.get_by_label("URL", exact=True).fill(url)
                await dialog.locator("summary").click()
                await dialog.get_by_label("Custom HTTP headers").fill(
                    "Authorization: Bearer sample"
                )
                await dialog.get_by_role("button", name="Preview rows").click()

            first = "https://example.org/places.csv"
            second = "https://example.org/updates.csv"
            await preview(first)
            await dialog.get_by_role("cell", name="Paris").wait_for()
            key = dialog.get_by_role("combobox", name="Primary key")
            chosen = key.locator("option:checked")
            assert await chosen.inner_text() == "Add id_ (integer primary key)"
            await dialog.get_by_label("Name for unused").fill("ID_")
            assert await chosen.inner_text() == "Add id__ (integer primary key)"
            await dialog.get_by_label("Type for unused").select_option(
                label="Skip column"
            )
            assert await chosen.inner_text() == "Add id_ (integer primary key)"
            await key.select_option(label="id")
            await dialog.get_by_label("Name for id").fill("place_id")
            assert await chosen.inner_text() == "place_id"
            assert (
                await key.locator("option").first.inner_text()
                == "Add id (integer primary key)"
            )
            await dialog.get_by_role("button", name="Start import").click()
            await dialog.get_by_role("link", name="View table").click()
            await page.wait_for_url("**/prefix/data/places")
            await page.get_by_text("Paris", exact=True).first.wait_for()

            await preview(second)
            await dialog.get_by_label("Destination for key").select_option("place_id")
            upsert = dialog.get_by_role("checkbox", name="Update rows")
            assert not await upsert.is_checked()
            await upsert.check()
            await dialog.get_by_role("button", name="Start import").click()
            await dialog.get_by_role("link", name="View table").wait_for()

            # Keyed JSON suggests _key, but the user can opt into a generated ID.
            third = "https://example.org/keyed.json"
            await page.goto("http://localhost/prefix/data")
            await preview(third)
            assert await chosen.inner_text() == "_key"
            await key.select_option(label="Add id__ (integer primary key)")
            await dialog.get_by_role("button", name="Start import").click()
            await dialog.get_by_role("link", name="View table").wait_for()
            assert await ds.get_database("data").primary_keys("keyed") == ["id__"]
            await browser.close()

        assert fetches == [
            (url, {"Authorization": "Bearer sample"}, preview)
            for url in (first, second, third)
            for preview in (True, False)
        ]
        result = await ds.get_database("data").execute(
            "select * from places order by place_id"
        )
        assert [dict(row) for row in result] == [
            {"place_id": 1, "label": "Lyon"},
            {"place_id": 2, "label": "Nice"},
        ]
    finally:
        await ds.invoke_shutdown()
