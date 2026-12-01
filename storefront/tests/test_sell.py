"""Sell to Poke6s (app/sell.py): the collection and bulk pages, kept out of search engines; the
forms' checks, photos re-encoded without location data, bulk estimates from the private rates
file, the Discord ping without details, spam limits, the admin's list and request page, and
deleting answered requests after a year."""

from __future__ import annotations

import io
import json
import re
from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient
from PIL import Image

from storefront.admin.main import create_admin_app
from storefront.app import notify, sell
from storefront.app.db import connect

from storefront.tests.test_admin import HOME, config, password_hash, sign_in  # noqa: F401

# Made-up rates: the real ones are the owner's and live only in the private rates file.
RATES = {"bulk": {"common_uncommon": 10, "holo_reverse": 30, "ex_v": 0.25, "vstar_vmax": 0.5, "full_art": 2}}
CONTACT = {"name": "Brock Harrison", "email": "Brock@Example.com", "location": "Pewter City, UT", "pay": "paypal",
           "agree": "1", "notes": ""}
COLLECTION = {**CONTACT, "what": "sealed", "description": "Two sealed Evolving Skies booster boxes",
              "how_many": "under_50", "how_soon": "flexible", "link": ""}
BULK = {**CONTACT, "count_common_uncommon": "2,000", "count_holo_reverse": "500", "count_ex_v": "10",
        "count_vstar_vmax": "0", "count_full_art": "3",
        **{f"rule_{key}": "1" for key, _text in sell.BULK_RULES}}


def photo(fmt: str = "JPEG", gps: bool = False) -> bytes:
    image = Image.new("RGB", (3000, 2000), (200, 40, 40))
    out = io.BytesIO()
    if gps:
        exif = Image.Exif()
        exif[0x8825] = {2: (40.0, 33.0, 0.0)}   # GPSInfo: a latitude
        image.save(out, fmt, exif=exif)
    else:
        image.save(out, fmt)
    return out.getvalue()


def requests(settings) -> list[dict]:
    with connect(settings.db_path) as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM sell_requests ORDER BY id")]


def set_rates(settings, rates=RATES) -> None:
    (settings.data_dir / sell.RATES_FILE).write_text(json.dumps(rates), encoding="utf-8")


def test_pages_are_indexed_and_linked(client, imported):
    sitemap = client.get("/sitemap.xml").text
    # The test site blocks indexing everywhere, so compare with an ordinary page: same robots line.
    robots = re.search(r'<meta name="robots"[^>]*>', client.get("/shop").text)
    robots = robots.group(0) if robots else None
    for path in ("/sell-your-collection", "/sell-your-bulk"):
        page = client.get(path)
        found = re.search(r'<meta name="robots"[^>]*>', page.text)
        assert page.status_code == 200 and (found.group(0) if found else None) == robots
        assert page.headers["cache-control"] == "private, no-store"
        assert path + "</loc>" in sitemap
    assert 'href="/sell-your-collection"' in client.get("/").text   # the footer link
    collection = client.get("/sell-your-collection").text
    assert 'action="/sell/collection"' in collection and 'enctype="multipart/form-data"' in collection
    assert 'name="website"' in collection and "don't send anything until we've replied" in collection


def test_bulk_page_needs_the_private_rates(client, imported):
    page = client.get("/sell-your-bulk").text
    assert "rates are being updated" in page and 'action="/sell/bulk"' not in page
    assert client.post("/sell/bulk", data=BULK).status_code == 400
    set_rates(imported)
    page = client.get("/sell-your-bulk").text
    assert "$10.00 per 1,000 cards" in page and "$0.50 each" in page and 'action="/sell/bulk"' in page
    # A rate that makes no sense switches the form off again.
    set_rates(imported, {"bulk": {**RATES["bulk"], "ex_v": -1}})
    assert sell.load_rates(imported.data_dir) is None


def test_bulk_request_is_saved_with_its_estimate(client, imported, monkeypatch):
    pings = []
    monkeypatch.setattr(notify, "discord", lambda settings, text: pings.append(text))
    set_rates(imported)
    response = client.post("/sell/bulk", data=BULK)
    assert response.status_code == 303 and response.headers["location"] == "/sell-your-bulk/thanks"
    saved = requests(imported)[0]
    # 2,000 x $10/1,000 + 500 x $30/1,000 + 10 x $0.25 + 3 x $2.00 = 20 + 15 + 2.50 + 6
    assert saved["kind"] == "bulk" and saved["estimate_cents"] == 4350 and saved["email"] == "brock@example.com"
    assert json.loads(saved["details"])["counts"]["common_uncommon"] == 2000
    assert pings == ["New buy request #1 (bulk) on poke6s.com: someone wants to sell us cards. Read it on the admin Overview."]
    assert "Brock" not in pings[0] and "@" not in pings[0]
    thanks = client.get("/sell-your-bulk/thanks")
    assert thanks.status_code == 200 and "got your counts" in thanks.text and "noindex" in thanks.text


def test_bulk_form_checks(client, imported, monkeypatch):
    monkeypatch.setattr(notify, "discord", lambda settings, text: None)
    set_rates(imported)
    missing_rule = {k: v for k, v in BULK.items() if k != "rule_english"}
    response = client.post("/sell/bulk", data=missing_rule)
    assert response.status_code == 400 and "all four confirmations" in response.text
    assert 'value="Pewter City, UT"' in response.text   # what was typed comes back
    assert "whole number" in client.post("/sell/bulk", data={**BULK, "count_ex_v": "-3"}).text
    zero = {**BULK, **{f"count_{key}": "0" for key, _l, _u in sell.BULK}}
    assert "at least one category" in client.post("/sell/bulk", data=zero).text
    assert "like to be paid" in client.post("/sell/bulk", data={**BULK, "pay": "bitcoin"}).text
    assert requests(imported) == []


def test_collection_request_keeps_photos_without_location(client, imported, monkeypatch):
    pings = []
    monkeypatch.setattr(notify, "discord", lambda settings, text: pings.append(text))
    files = [("photos", ("a.jpg", photo(gps=True), "image/jpeg")), ("photos", ("b.png", photo("PNG"), "image/png"))]
    response = client.post("/sell/collection", data=COLLECTION, files=files)
    assert response.status_code == 303 and response.headers["location"] == "/sell-your-collection/thanks"
    saved = requests(imported)[0]
    assert saved["kind"] == "collection" and saved["photos"] == 2 and saved["estimate_cents"] is None
    folder = sell.photos_dir(imported.data_dir, 1)
    with Image.open(folder / "1.jpg") as stored:
        assert stored.format == "JPEG" and max(stored.size) == sell.PHOTO_LONG_SIDE
        assert 0x8825 not in stored.getexif()   # no GPS
    # Private: the public site doesn't serve the folder.
    assert client.get("/sell_photos/1/1.jpg").status_code == 404
    assert pings == ["New buy request #1 (collection) on poke6s.com: someone wants to sell us cards. Read it on the admin Overview."]


def test_collection_form_checks(client, imported, monkeypatch):
    monkeypatch.setattr(notify, "discord", lambda settings, text: None)
    good = [("photos", ("a.jpg", photo(), "image/jpeg"))]
    no_photo = client.post("/sell/collection", data=COLLECTION)
    assert no_photo.status_code == 400 and "at least one photo" in no_photo.text
    assert "Two sealed Evolving Skies" in no_photo.text
    fake = [("photos", ("a.jpg", b"not really a photo", "image/jpeg"))]
    assert "a photo we can open" in client.post("/sell/collection", data=COLLECTION, files=fake).text
    too_many = [("photos", (f"{n}.jpg", photo(), "image/jpeg")) for n in range(sell.MAX_PHOTOS + 1)]
    assert client.post("/sell/collection", data=COLLECTION, files=too_many).status_code == 400
    assert "tick what you" in client.post("/sell/collection", data={**COLLECTION, "what": "cars"},
                                                     files=good).text
    assert "https://" in client.post("/sell/collection", data={**COLLECTION, "link": "javascript:alert(1)"},
                                     files=good).text
    assert "street address" in client.post("/sell/collection", data={**COLLECTION, "location": ""}, files=good).text
    assert "yours to sell" in client.post("/sell/collection", data={**COLLECTION, "agree": ""}, files=good).text
    assert requests(imported) == []


def test_bots_other_sites_and_floods(client, imported, monkeypatch):
    monkeypatch.setattr(notify, "discord", lambda settings, text: None)
    set_rates(imported)
    assert client.post("/sell/bulk", data={**BULK, "website": "spam.example"}).status_code == 303
    assert requests(imported) == []
    assert client.post("/sell/bulk", data=BULK, headers={"Origin": "https://evil.example"}).status_code == 403
    assert client.post("/sell/other", data=BULK).status_code == 404
    for _ in range(3):
        assert client.post("/sell/bulk", data=BULK).status_code == 303
    assert client.post("/sell/bulk", data=BULK).status_code == 429
    assert len(requests(imported)) == 3


def test_admin_lists_shows_and_answers(imported, config, monkeypatch):  # noqa: F811
    with connect(imported.db_path) as conn:
        sell.add(conn, imported.data_dir, "collection", sell.clean_collection(_Form(COLLECTION))[0], [photo()])
        sell.add(conn, imported.data_dir, "bulk", sell.clean_bulk(_Form(BULK), sell.load_rates(_rated(imported)))[0])
    with TestClient(create_admin_app(imported, config), client=HOME, follow_redirects=False) as client:
        assert client.get("/sell/1/photo/1").status_code == 303   # signed out: to the login page
        home = sign_in(client).get("/").text
        assert "Buy requests (2 to answer)" in home and "2 buy requests to answer" in home
        assert "Sealed product" in home and "bulk, 2,513 cards" in home and "$43.50" in home
        detail = client.get("/sell/1").text
        assert "Two sealed Evolving Skies" in detail and "PayPal" in detail and 'src="/sell/1/photo/1"' in detail
        assert "mailto:brock@example.com" in detail
        image = client.get("/sell/1/photo/1")
        assert image.status_code == 200 and image.headers["content-type"] == "image/jpeg"
        assert client.get("/sell/1/photo/2").status_code == 404 and client.get("/sell/9").status_code == 404
        assert "Estimate at the rates shown that day" in client.get("/sell/2").text
        token = detail.split('name="form_token" value="')[1].split('"')[0]
        response = client.post("/sell/1/answered", data={"form_token": token})
        assert response.status_code == 303 and response.headers["location"] == "/#sell"
        assert "Buy requests (1 to answer)" in client.get("/").text
        assert client.post("/sell/2/answered", data={"form_token": "nope"}).status_code == 403


def test_old_answered_requests_and_photos_are_dropped(imported):
    with connect(imported.db_path) as conn:
        first = sell.add(conn, imported.data_dir, "collection", sell.clean_collection(_Form(COLLECTION))[0], [photo()])
        sell.add(conn, imported.data_dir, "collection", sell.clean_collection(_Form(COLLECTION))[0], [photo()])
        sell.mark_answered(conn, first)
        later = datetime.now(UTC) + timedelta(days=sell.KEEP_ANSWERED_DAYS + 1)
        assert sell.drop_old(conn, imported.data_dir, later) == 1
        assert [r["id"] for r in conn.execute("SELECT id FROM sell_requests")] == [2]
    assert not sell.photos_dir(imported.data_dir, first).exists()
    assert sell.photos_dir(imported.data_dir, 2).exists()


class _Form(dict):
    """Enough of Starlette's form data for the clean_* functions."""

    def getlist(self, key):
        value = self.get(key)
        return [] if value is None else [value]


def _rated(settings):
    set_rates(settings)
    return settings.data_dir
