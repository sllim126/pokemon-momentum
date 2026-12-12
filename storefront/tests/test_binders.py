"""Binders: the /binders pages and their sign-up lists (Phase 5, owner 2026-12-04; binders.py)."""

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
stage: sample
shell: #18233f
border: #0b0f1c
zipper: #d6b25e
pull: #d6b25e
lining: #d6b25e
code: SV9.5
sizes: 12x26=36.99, 4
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
    write(folder, "test-closed", "status: closed")
    write(folder, "test-kpdh", text=DESIGN.format(extra="").replace("line: Pokémon", "line: KPDH")
          .replace("stage: sample", "stage: design").replace("sizes: 12x26=36.99, 4", "sizes: 9"))
    write(folder, "broken", text="---\ntitle: Broken\nshell: #000000\nsizes: twelve\n---\n")
    with TestClient(create_app(imported, binders_dir=folder), follow_redirects=False) as client:
        yield client


def waitlist(settings) -> list[tuple]:
    with sqlite3.connect(settings.db_path) as conn:
        return conn.execute("SELECT email, binder, pockets FROM binder_waitlist ORDER BY id").fetchall()


def test_parse_reads_sizes_pages_prices_and_colours():
    b = binders.parse("test-navy", DESIGN.format(extra=""))
    # 4-pocket takes the usual 20 pages and has no price yet; 12-pocket says 26 pages.
    assert [(s.pockets, s.pages, s.price_cents, s.capacity) for s in b.sizes] == [(4, 20, None, 160), (12, 26, 3699, 624)]
    assert (b.colours["shell"], b.colours["pages"], b.line_slug, b.stage, b.status, b.limit) == (
        "#18233f", binders.DEFAULT_COLOURS["pages"], "pokemon", "sample", "list", 2)
    assert (b.code, b.code_lines, b.photos) == ("SV9.5", ("SV", "9.5"), ())
    assert b.from_cents == 3699 and b.size(99).pockets == 4 and "<strong>details</strong>" in b.html
    no_prices = binders.parse("x", DESIGN.format(extra="").replace("12x26=36.99, 4", "4, 9, 12"))
    assert no_prices.from_cents is None and [s.pages for s in no_prices.sizes] == [20, 20, 26]
    assert no_prices.size(None).pockets == 9 and no_prices.size(7).pockets == 9   # opens on 9
    assert b.size(None).pockets == 4                     # no 9-pocket: the smallest


def test_bad_colours_fall_back_and_bad_files_are_refused():
    b = binders.parse("x", DESIGN.format(extra="").replace("zipper: #d6b25e", "zipper: red\" onload=\"x"))
    assert b.colours["zipper"] == binders.DEFAULT_COLOURS["zipper"]
    assert binders.parse("x", DESIGN.format(extra="").replace("border: #0b0f1c", "border: Rainbow")).colours["border"] == "rainbow"
    for bad in ("status: maybe", "limit: two", "stage: final", "photos: Front!"):
        with pytest.raises(binders.BinderError):
            binders.parse("x", DESIGN.format(extra=bad))
    for sizes in ("sizes: 9=0", "sizes: nine", "sizes:"):
        with pytest.raises(binders.BinderError):
            binders.parse("x", DESIGN.format(extra="").replace("sizes: 12x26=36.99, 4", sizes))
    with pytest.raises(binders.BinderError):   # the shell colour is required
        binders.parse("x", DESIGN.format(extra="").replace("shell: #18233f", "shell: navy"))
    with pytest.raises(binders.BinderError):
        binders.parse("Bad Name", DESIGN.format(extra=""))


def test_the_shipped_designs_all_load_with_sign_up_sizes_and_no_prices():
    found = binders.load(BINDERS_DIR)
    assert len(found) == len(list(BINDERS_DIR.glob("*.md"))) >= 2
    for b in found.values():
        # Owner, 2026-12-04: lists offer 9 and 12 (no 4-pocket), opening on 9; no price until
        # the factory quote; limit 2. The exception is ME2.5, the master-set binder: 12-pocket
        # only, 28 pages.
        sizes = [(s.pockets, s.pages) for s in b.sizes]
        assert sizes == ([(12, 28)] if b.slug == "me2-5" else [(9, 20), (12, 26)]), b.slug
        assert b.default_size.pockets == (12 if b.slug == "me2-5" else 9), b.slug
        assert b.from_cents is None and b.limit == 2, b.slug
    # The selling point: room for the whole 642-card master set, more than a 624-card XL.
    assert found["me2-5"].sizes[0].capacity == 672
    assert {"fry-day", "jack-o-lantern"} <= {b.slug for b in found.values() if b.stage == "sample"}


def test_grid_filters_and_nav(shop):
    html = shop.get("/binders").text
    assert html.count('class="binder-tile"') == 3          # the broken file is skipped
    assert 'href="/binders"' in shop.get("/").text           # menu link
    assert "Sample approved" in html and "In design" in html and "Pre-order list open" in html
    assert "From $36.99" in html
    assert shop.get("/binders?line=kpdh").text.count('class="binder-tile"') == 1
    assert shop.get("/binders?line=nope").status_code == 200
    assert shop.get("/binders?size=12").text.count('class="binder-tile"') == 2


def test_design_page_sizes_prices_and_list_form(shop):
    html = shop.get("/binders/test-navy?size=12").text
    assert "$36.99" in html and "624" in html and "26 double-sided pages" in html and 'value="12"' in html
    assert "SV over 9.5" in html and "Poke6s mark pressed" in html
    small = shop.get("/binders/test-navy?size=7").text      # unknown size: the smallest
    assert "Price announced when pre-orders open" in small and "160" in small and "$36.99" not in small
    assert shop.get("/binders/nope").status_code == 404
    assert 'action="/binders/test-closed/list"' not in shop.get("/binders/test-closed").text
    assert "no sample made yet" in shop.get("/binders/test-kpdh").text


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


def test_designs_are_indexed_and_in_the_sitemap(imported, tmp_path):
    folder = tmp_path / "b"
    folder.mkdir()
    write(folder, "test-navy")
    indexed = imported.__class__(**{**imported.__dict__, "allow_indexing": True})
    with TestClient(create_app(indexed, binders_dir=folder)) as client:
        assert '<meta name="robots"' not in client.get("/binders/test-navy").text
        sitemap = client.get("/sitemap.xml").text
        assert "/binders/test-navy<" in sitemap and "/binders<" in sitemap


def test_rainbow_borders_get_their_own_gradient_ids(shop, tmp_path, imported):
    folder = tmp_path / "rb"
    folder.mkdir()
    write(folder, "test-rainbow", text=DESIGN.format(extra="").replace("border: #0b0f1c", "border: rainbow"))
    with TestClient(create_app(imported, binders_dir=folder)) as client:
        html = client.get("/binders/test-rainbow").text
    # front, spine and open drawings on one page: three gradients, three different ids.
    assert all(f'id="rb-test-rainbow-{view}"' in html for view in ("front", "spine", "open"))
    assert 'fill="url(#rb-test-rainbow-front)"' in html


def test_photos_replace_the_drawings_when_their_files_exist(imported, tmp_path):
    folder = tmp_path / "ph"
    folder.mkdir()
    write(folder, "test-navy", "photos: front, open, back, missing")
    shots = folder / "photos" / "test-navy"
    shots.mkdir(parents=True)
    for name in ("front", "open", "back"):
        for width in binders.PHOTO_WIDTHS:
            (shots / f"{name}-{width}.webp").write_bytes(b"RIFF0000WEBP")
    (shots / "missing-1200.webp").write_bytes(b"x")          # no 480 px file: skipped
    write(folder, "test-plain")
    found = binders.load(folder)
    assert found["test-navy"].photos == ("front", "open", "back") and found["test-plain"].photos == ()
    with TestClient(create_app(imported, binders_dir=folder)) as client:
        html = client.get("/binders/test-navy").text
        assert 'src="/binder-photos/test-navy/front-1200.webp"' in html and "missing" not in html
        assert 'alt="Test Navy binder, back cover with the Poke6s mark"' in html
        assert "Mock-up images, for reference only" in html and "photos of the real binder" in html and 'class="binder-art"' not in html
        assert 'class="binder-art"' in client.get("/binders/test-plain").text     # drawings without photos
        assert '/binder-photos/test-navy/front-480.webp' in client.get("/binders").text
        r = client.get("/binder-photos/test-navy/open-480.webp")
        assert r.status_code == 200 and r.headers["content-type"] == "image/webp"
        assert client.get("/binder-photos/../test-navy.md").status_code == 404


def test_the_spine_code_is_stacked_and_carries_no_set_word():
    b = binders.parse("x", DESIGN.format(extra="").replace("code: SV9.5", "code: ME2.5"))
    assert b.code_lines == ("ME", "2.5") and b.lettering == binders.GOLD_FOIL
    yellow = binders.parse("x", DESIGN.format(extra="lettering: #F5C400"))
    assert yellow.lettering == "#f5c400"
    assert binders.parse("x", DESIGN.format(extra="lettering: yellow")).lettering == binders.GOLD_FOIL
    for f in BINDERS_DIR.glob("*.md"):   # owner, 2026-12-04: era code only on the spine
        assert "\nword:" not in f.read_text(encoding="utf-8"), f.name
