"""Binders: the /binders pages and their pre-order lists (owner, 2026-11-14; binders.py)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from storefront.app import binders
from storefront.app.main import BINDERS_DIR, create_app

DESIGN = """---
title: Test Navy
line: Pokémon
color: #18233f
accent: #d6b25e
stamp: T1
sizes: 12=36.99, 4=24.99
ships: Spring 2027
limit: 2
sort: 1
{extra}
---
Some **details**.
"""


def write(folder: Path, slug: str, extra: str = "", text: str | None = None) -> None:
    (folder / f"{slug}.md").write_text(text if text is not None else DESIGN.format(extra=extra), encoding="utf-8")


@pytest.fixture()
def shop(imported, tmp_path):
    folder = tmp_path / "binders"
    folder.mkdir()
    write(folder, "test-navy")
    write(folder, "test-demo", "demo: true")
    write(folder, "test-closed", "status: closed")
    write(folder, "broken", text="---\ntitle: Broken\nsizes: twelve\n---\n")
    with TestClient(create_app(imported, binders_dir=folder), follow_redirects=False) as client:
        yield client


def waitlist(settings) -> list[tuple]:
    with sqlite3.connect(settings.db_path) as conn:
        return conn.execute("SELECT email, binder, pockets FROM binder_waitlist ORDER BY id").fetchall()


def test_parse_reads_sizes_capacity_and_colours():
    b = binders.parse("test-navy", DESIGN.format(extra=""))
    assert [(s.pockets, s.price_cents, s.capacity) for s in b.sizes] == [(4, 2499, 160), (12, 3699, 480)]
    assert (b.color, b.accent, b.line_slug, b.status, b.limit, b.demo) == ("#18233f", "#d6b25e", "pokemon", "list", 2, False)
    assert b.from_cents == 2499 and b.size(99).pockets == 4 and "<strong>details</strong>" in b.html


def test_bad_colours_fall_back_and_bad_files_are_refused():
    b = binders.parse("x", DESIGN.format(extra="").replace("#18233f", "red\" onload=\"x"))
    assert b.color == binders.DEFAULT_COLOR
    for bad in ("sizes: 9=0", "status: maybe", "limit: two"):
        with pytest.raises(binders.BinderError):
            binders.parse("x", DESIGN.format(extra=bad).replace("sizes: 12=36.99, 4=24.99\n", "") if bad.startswith("sizes") else DESIGN.format(extra=bad))
    with pytest.raises(binders.BinderError):
        binders.parse("Bad Name", DESIGN.format(extra=""))


def test_the_shipped_demo_designs_all_load():
    found = binders.load(BINDERS_DIR)
    assert len(found) >= 4 and len(found) == len(list(BINDERS_DIR.glob("*.md")))


def test_grid_tabs_and_nav(shop):
    html = shop.get("/binders").text
    assert html.count('class="binder-tile"') == 3          # the broken file is skipped
    assert 'href="/binders"' in shop.get("/").text           # menu link
    assert "Test Navy" in shop.get("/binders?line=pokemon").text
    assert shop.get("/binders?line=nope").status_code == 200
    assert shop.get("/binders?size=12").text.count('class="binder-tile"') == 3


def test_design_page_sizes_and_list_form(shop):
    html = shop.get("/binders/test-navy?size=12").text
    assert "$36.99" in html and "480" in html and 'value="12"' in html
    assert "$24.99" in shop.get("/binders/test-navy?size=7").text   # unknown size: smallest
    assert shop.get("/binders/nope").status_code == 404
    assert 'action="/binders/test-closed/list"' not in shop.get("/binders/test-closed").text


def test_join_a_binder_list(shop, imported):
    r = shop.post("/binders/test-navy/list", data={"email": " Fan@Example.com ", "pockets": "12"})
    assert r.status_code == 303 and r.headers["location"] == "/binders/test-navy?size=12&joined=1#list"
    shop.post("/binders/test-navy/list", data={"email": "fan@example.com", "pockets": "12"})   # again
    shop.post("/binders/test-navy/list", data={"email": "fan@example.com", "pockets": "4"})
    assert waitlist(imported) == [("fan@example.com", "test-navy", 12), ("fan@example.com", "test-navy", 4)]
    assert "You're on the list" in shop.get("/binders/test-navy?size=12&joined=1").text


def test_bad_input_traps_and_closed_lists(shop, imported):
    assert "error=1" in shop.post("/binders/test-navy/list", data={"email": "nope"}).headers["location"]
    shop.post("/binders/test-navy/list", data={"email": "bot@example.com", "website": "x"})
    shop.post("/binders/test-closed/list", data={"email": "late@example.com"})
    shop.post("/binders/test-navy/list", data={"email": "odd@example.com", "pockets": "99999"})
    assert waitlist(imported) == [("odd@example.com", "test-navy", 4)]
    assert shop.post("/binders/nope/list", data={"email": "a@example.com"}).status_code == 404


def test_demo_designs_are_noindex_and_left_out_of_the_sitemap(imported, tmp_path):
    folder = tmp_path / "b"
    folder.mkdir()
    write(folder, "test-navy")
    write(folder, "test-demo", "demo: true")
    indexed = imported.__class__(**{**imported.__dict__, "allow_indexing": True})
    with TestClient(create_app(indexed, binders_dir=folder)) as client:
        assert '<meta name="robots" content="noindex">' in client.get("/binders/test-demo").text
        assert '<meta name="robots"' not in client.get("/binders/test-navy").text
        sitemap = client.get("/sitemap.xml").text
        assert "/binders/test-navy<" in sitemap and "test-demo" not in sitemap and "/binders<" in sitemap
