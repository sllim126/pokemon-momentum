"""Sell to Poke6s (owner, 2026-12-01): the /sell-your-collection and /sell-your-bulk pages.

Two forms, modelled on how other one-person shops buy cards:

- **Collection**: the seller says what they have (sealed, singles, graded, whole collections),
  roughly how much, and sends 1 to MAX_PHOTOS photos; the owner replies by email with an offer.
- **Bulk**: English, Near Mint cards (sorted or not; energy and code cards may come mixed in but
  aren't paid for), with estimated counts per category, paid
  at the rates in a private file (RATES_FILE in the store's data folder, not in this public
  repository: payout rates are the owner's business detail). The page shows an estimate; the
  final amount is set when the cards arrive and are counted.

Nobody ships anything until the owner replies: the reply carries the shipping address, so the
owner's address never appears on the site. Payment is PayPal, Venmo or Zelle once the cards are
checked, or cash at a local meet-up (Salt Lake area).

Requests are saved in `sell_requests` (migration 013), ping the private Discord order channel
with their number only, and are listed on the admin Overview until marked answered. Photos are
re-encoded on arrival, which drops the camera's EXIF data (GPS location included), and are kept
outside the public images folder; the admin shows them. Answered requests and their photos are
deleted after KEEP_ANSWERED_DAYS (privacy page).

Spam is handled like the Contact page's box (support.py): a hidden "website" field, hourly limits
per visitor and for the whole site (main.py), and length limits.
"""

from __future__ import annotations

import io
import json
import shutil
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from PIL import Image, ImageOps, UnidentifiedImageError

from .notify_list import clean_email
from .orders import now_iso

MAX_NAME = 100
MAX_TEXT = 4000
MAX_SHORT = 200
MAX_LINK = 500
MAX_PHOTOS = 6
MAX_PHOTO_BYTES = 10 * 1024 * 1024
# Stored photos are scaled down to this many pixels on the long side: plenty to judge a card.
PHOTO_LONG_SIDE = 2400
MAX_COUNT = 1_000_000
KEEP_ANSWERED_DAYS = 365
RATES_FILE = "sell_rates.json"
PHOTOS_DIR = "sell_photos"

# Collection form choices: (value, label). Values are what's saved; labels what people see.
WHAT = [("sealed", "Sealed product"), ("singles", "Singles"), ("graded", "Graded cards"),
        ("binders", "Binders or a whole collection"), ("other", "Something else")]
HOW_MANY = [("under_50", "Fewer than 50 cards or items"), ("50_250", "50 to 250"),
            ("251_1000", "251 to 1,000"), ("over_1000", "More than 1,000"), ("not_sure", "I'm not sure")]
HOW_SOON = [("exploring", "Just exploring my options"), ("flexible", "No rush"),
            ("30_days", "Within 30 days"), ("2_weeks", "Within 1 to 2 weeks"), ("asap", "As soon as possible")]
PAY = [("paypal", "PayPal"), ("venmo", "Venmo"), ("zelle", "Zelle"), ("cash", "Cash at a local meet-up")]

# Bulk categories: (key, label, "per_1000" or "each"). The rates file gives a dollar amount per key.
BULK = [("common_uncommon", "Commons and uncommons", "per_1000"),
        ("holo_reverse", "Holos and reverse holos", "per_1000"),
        ("ex_v", "EX and V", "each"),
        ("vstar_vmax", "VSTAR and VMAX", "each"),
        ("full_art", "Full Art and Illustration Rare", "each")]
# What a bulk seller confirms before sending counts (all four are required).
# Energy and code cards may come mixed in (they aren't paid for), and unsorted bulk is fine: the
# owner sorts and counts it (owner, 2026-12-01). Not a box of only energy or code cards, though.
BULK_RULES = [("english", "All the cards are English."),
              ("near_mint", "They're Near Mint (damaged cards taken out)."),
              ("removed", "It's real bulk, sorted or unsorted, not a box of only basic energy or code cards. "
                          "Energy and code cards mixed in are fine, but they aren't counted or paid for."),
              ("estimate", "I understand these counts are estimates: the final amount is set when the cards "
                           "arrive and are counted.")]


def _label(choices: list[tuple[str, str]], value: str) -> str:
    return dict(choices).get(value, value)


def load_rates(data_dir: Path) -> dict[str, float] | None:
    """The bulk rates ({key: dollars}) from the private rates file, or None when the file is
    missing or doesn't give a sensible rate for every category (the bulk page then says rates
    are coming and takes no counts)."""
    try:
        raw = json.loads((data_dir / RATES_FILE).read_text(encoding="utf-8"))
        bulk = raw["bulk"]
        rates = {key: float(bulk[key]) for key, _label_, _unit in BULK}
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if any(not 0 <= value <= 100 for value in rates.values()):
        return None
    return rates


def bulk_lines(rates: dict[str, float]) -> list[dict]:
    """The rate table the bulk page shows: label, rate text and the unit."""
    lines = []
    for key, label, unit in BULK:
        value = rates[key]
        text = f"${value:,.2f} per 1,000 cards" if unit == "per_1000" else f"${value:,.2f} each"
        lines.append({"key": key, "label": label, "unit": unit, "rate": value, "text": text})
    return lines


def estimate_cents(counts: dict[str, int], rates: dict[str, float]) -> int:
    """What the counts come to at the rates, in cents (rounded down to the cent)."""
    total = 0.0
    for key, _label_, unit in BULK:
        n = counts.get(key, 0)
        total += n * rates[key] / 1000 if unit == "per_1000" else n * rates[key]
    return int(total * 100 + 1e-6)


def _one_line(value, limit: int) -> str:
    return " ".join(str(value or "").split())[:limit]


def _contact(form) -> tuple[dict | None, str]:
    name = _one_line(form.get("name"), MAX_NAME)
    email = clean_email(str(form.get("email") or ""))
    if not name:
        return None, "Please tell us your name."
    if email is None:
        return None, "Please give an email address we can reply to."
    pay = str(form.get("pay") or "")
    if pay not in dict(PAY):
        return None, "Please choose how you'd like to be paid."
    location = _one_line(form.get("location"), MAX_SHORT)
    if not location:
        return None, "Please tell us your city and state (not your street address)."
    notes = str(form.get("notes") or "").strip()
    if len(notes) > MAX_TEXT:
        return None, f"Please keep the notes under {MAX_TEXT:,} characters."
    if not form.get("agree"):
        return None, "Please confirm the cards are yours to sell."
    return {"name": name, "email": email, "pay": pay, "location": location, "notes": notes}, ""


def clean_collection(form) -> tuple[dict | None, str]:
    """({name, email, details}, "") when the collection form is usable, else (None, why).
    `form` is anything with get() and getlist() (Starlette's form data, or a test's helper)."""
    contact, error = _contact(form)
    if contact is None:
        return None, error
    what = [value for value in form.getlist("what") if value in dict(WHAT)]
    if not what:
        return None, "Please tick what you're selling."
    description = str(form.get("description") or "").strip()
    if len(description) < 5:
        return None, "Please tell us a little about what you have."
    if len(description) > MAX_TEXT:
        return None, f"Please keep the description under {MAX_TEXT:,} characters."
    how_many = str(form.get("how_many") or "")
    how_soon = str(form.get("how_soon") or "")
    if how_many not in dict(HOW_MANY):
        return None, "Please choose roughly how many cards or items."
    if how_soon not in dict(HOW_SOON):
        return None, "Please choose how soon you'd like to sell."
    link = _one_line(form.get("link"), MAX_LINK)
    if link and not link.lower().startswith(("https://", "http://")):
        return None, "The collection link should start with https:// (or leave it empty)."
    details = {"what": what, "description": description, "how_many": how_many, "how_soon": how_soon,
               "link": link, "pay": contact["pay"], "location": contact["location"], "notes": contact["notes"]}
    return {"name": contact["name"], "email": contact["email"], "details": details}, ""


def clean_bulk(form, rates: dict[str, float]) -> tuple[dict | None, str]:
    """({name, email, details, estimate_cents}, "") when the bulk form is usable, else (None, why)."""
    contact, error = _contact(form)
    if contact is None:
        return None, error
    if not all(form.get(f"rule_{key}") for key, _text in BULK_RULES):
        return None, "Please tick all four confirmations."
    counts: dict[str, int] = {}
    for key, label, _unit in BULK:
        raw = str(form.get(f"count_{key}") or "0").replace(",", "").strip() or "0"
        if not (raw.isascii() and raw.isdigit()) or int(raw) > MAX_COUNT:
            return None, f"{label}: please enter a whole number of cards (0 if none)."
        counts[key] = int(raw)
    if not any(counts.values()):
        return None, "Please enter how many cards you'd send in at least one category."
    details = {"counts": counts, "rates": rates, "pay": contact["pay"], "location": contact["location"],
               "notes": contact["notes"]}
    return {"name": contact["name"], "email": contact["email"], "details": details,
            "estimate_cents": estimate_cents(counts, rates)}, ""


def check_photos(uploads: list[bytes]) -> None:
    """Raise ValueError unless there are 1 to MAX_PHOTOS real JPEG, PNG or WebP photos."""
    if not uploads:
        raise ValueError("Please add at least one photo of what you're selling.")
    if len(uploads) > MAX_PHOTOS:
        raise ValueError(f"Please send at most {MAX_PHOTOS} photos.")
    for data in uploads:
        if not data:
            raise ValueError("One of the photos is empty.")
        if len(data) > MAX_PHOTO_BYTES:
            raise ValueError("Photos can be up to 10 MB each.")
        try:
            with Image.open(io.BytesIO(data)) as image:
                kind = image.format
                image.verify()
        except (UnidentifiedImageError, Image.DecompressionBombError, OSError, SyntaxError, ValueError):
            raise ValueError("One of the files isn't a photo we can open (JPEG, PNG or WebP).") from None
        if kind not in ("JPEG", "PNG", "WEBP"):
            raise ValueError("Photos must be JPEG, PNG or WebP.")


def _save_photo(data: bytes, target: Path) -> None:
    """Re-encode as a JPEG: upright, at most PHOTO_LONG_SIDE pixels, and without the original's
    EXIF block (where phones keep the GPS location)."""
    with Image.open(io.BytesIO(data)) as source:
        image = ImageOps.exif_transpose(source).convert("RGB")
    image.thumbnail((PHOTO_LONG_SIDE, PHOTO_LONG_SIDE), Image.Resampling.LANCZOS)
    image.save(target, "JPEG", quality=85, optimize=True)


def photos_dir(data_dir: Path, request_id: int) -> Path:
    return data_dir / PHOTOS_DIR / str(int(request_id))


def add(conn: sqlite3.Connection, data_dir: Path, kind: str, fields: dict, photos: list[bytes] = ()) -> int:
    """Save a request (and its photos, already checked with check_photos). Returns its number."""
    cur = conn.execute(
        "INSERT INTO sell_requests (created_at, kind, name, email, details, estimate_cents, photos) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (now_iso(), kind, fields["name"], fields["email"], json.dumps(fields["details"]),
         fields.get("estimate_cents"), len(photos)))
    request_id = int(cur.lastrowid)
    try:
        if photos:
            folder = photos_dir(data_dir, request_id)
            folder.mkdir(parents=True, exist_ok=True)
            for number, data in enumerate(photos, start=1):
                _save_photo(data, folder / f"{number}.jpg")
    except Exception:
        conn.rollback()
        shutil.rmtree(photos_dir(data_dir, request_id), ignore_errors=True)
        raise
    conn.commit()
    return request_id


def _readable(row: sqlite3.Row) -> dict:
    """A saved request with its details unpacked and labelled for the admin."""
    item = dict(row)
    details = json.loads(item.pop("details") or "{}")
    item.update(details)
    item["pay_label"] = _label(PAY, details.get("pay", ""))
    if item["kind"] == "collection":
        item["what_labels"] = [_label(WHAT, v) for v in details.get("what", [])]
        item["how_many_label"] = _label(HOW_MANY, details.get("how_many", ""))
        item["how_soon_label"] = _label(HOW_SOON, details.get("how_soon", ""))
        item["summary"] = ", ".join(item["what_labels"])
    else:
        counts = details.get("counts", {})
        item["count_lines"] = [{"label": label, "count": counts.get(key, 0)} for key, label, _u in BULK]
        item["summary"] = f"bulk, {sum(counts.values()):,} cards"
    return item


def open_requests(conn: sqlite3.Connection, limit: int = 10) -> tuple[int, list[dict]]:
    """(how many are unanswered, the newest `limit` of them)."""
    count = conn.execute("SELECT count(*) FROM sell_requests WHERE status = 'new'").fetchone()[0]
    rows = conn.execute("SELECT * FROM sell_requests WHERE status = 'new' ORDER BY created_at DESC LIMIT ?",
                        (limit,)).fetchall()
    return count, [_readable(r) for r in rows]


def get(conn: sqlite3.Connection, request_id: int) -> dict | None:
    row = conn.execute("SELECT * FROM sell_requests WHERE id = ?", (request_id,)).fetchone()
    return _readable(row) if row else None


def mark_answered(conn: sqlite3.Connection, request_id: int) -> bool:
    changed = conn.execute("UPDATE sell_requests SET status = 'answered', answered_at = ? "
                           "WHERE id = ? AND status = 'new'", (now_iso(), request_id)).rowcount
    conn.commit()
    return changed == 1


def drop_old(conn: sqlite3.Connection, data_dir: Path, now: datetime | None = None) -> int:
    """Delete answered requests older than KEEP_ANSWERED_DAYS, and their photos (privacy page)."""
    cutoff = ((now or datetime.now(UTC)) - timedelta(days=KEEP_ANSWERED_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    ids = [r[0] for r in conn.execute(
        "SELECT id FROM sell_requests WHERE status = 'answered' AND created_at < ?", (cutoff,))]
    for request_id in ids:
        shutil.rmtree(photos_dir(data_dir, request_id), ignore_errors=True)
        conn.execute("DELETE FROM sell_requests WHERE id = ?", (request_id,))
    conn.commit()
    return len(ids)
