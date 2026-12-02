"""Swap tiny product photos for TCGplayer's large ones (owner, 2026-12-02).

Many products came in with 200-300 px photos: TCGplayer's small thumbnails. TCGplayer's image
server also has each product photo at up to 1000 px (`<id>_in_1000x1000.jpg`), the same picture.
This tool finds products whose main photo is smaller than --min-size, fetches the large version
for the product's first TCGplayer ID, pads it to a white square (store photos are 1:1 on white),
and, with --apply, makes it the main photo through the admin's own photo functions, so every
change is in the product's history. The old photo comes off the product, but its original stays in
images/original (and the backup), so a swap can be undone from the admin.

Without --apply nothing changes: it saves the large photos and a side-by-side contact sheet
(old | new) to --review-dir to look at first. --keep-old leaves the old photo on as an extra.

    python -m storefront.app.photo_upgrade --review-dir /tmp/review           # look first
    python -m storefront.app.photo_upgrade --review-dir /tmp/review --apply   # then swap

Fetches are one a second, and it stops on HTTP 403 or 429.
"""

from __future__ import annotations

import argparse
import glob
import io
import time
import urllib.error
import urllib.request
from pathlib import Path

from PIL import Image, ImageDraw

from . import db, product_details
from .settings import load_settings

LARGE_URL = "https://tcgplayer-cdn.tcgplayer.com/product/{id}_in_1000x1000.jpg"
USER_AGENT = "Mozilla/5.0 (compatible; Poke6s store photo refresh)"
PAUSE_SECONDS = 1.0
SOURCE = "tcgplayer 1000px"


def small_products(conn, images_dir: Path, min_size: int, include_hidden: bool) -> list[dict]:
    """Products with a TCGplayer ID whose main photo's longer side is under min_size."""
    rows = conn.execute(
        "SELECT p.id, p.sku, p.title, p.visible, p.tcgplayer_product_ids, i.id AS image_id, i.file_name "
        "FROM products p JOIN product_images i ON i.product_id = p.id "
        "WHERE i.sort_order = (SELECT MIN(sort_order) FROM product_images WHERE product_id = p.id) "
        "ORDER BY p.sku").fetchall()
    found = []
    for r in rows:
        ids = [x for x in (r["tcgplayer_product_ids"] or "").split("|") if x.strip().isdigit()]
        if not ids or (not r["visible"] and not include_hidden):
            continue
        originals = glob.glob(str(images_dir / "original" / f"{glob.escape(r['file_name'])}.*"))
        if not originals:
            continue
        with Image.open(originals[0]) as old:
            size = old.size
        if max(size) < min_size:
            found.append({**dict(r), "tcgplayer_id": ids[0].strip(), "old_path": originals[0], "old_size": size})
    return found


def fetch_large(tcgplayer_id: str) -> bytes:
    request = urllib.request.Request(LARGE_URL.format(id=tcgplayer_id), headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read()


def square_on_white(data: bytes) -> bytes:
    """The photo centred on a white square, as a JPEG (the store's listing photo rule)."""
    with Image.open(io.BytesIO(data)) as source:
        image = source.convert("RGBA")
    side = max(image.size)
    canvas = Image.new("RGB", (side, side), "white")
    canvas.paste(image, ((side - image.width) // 2, (side - image.height) // 2), image)
    out = io.BytesIO()
    canvas.save(out, "JPEG", quality=92)
    return out.getvalue()


def contact_sheet(items: list[dict], path: Path) -> None:
    """Old photo | new photo, one row per product, with the SKU written above."""
    tile, gap, label = 300, 10, 22
    sheet = Image.new("RGB", (tile * 2 + gap * 3, (tile + label + gap) * len(items) + gap), "white")
    draw = ImageDraw.Draw(sheet)
    for n, item in enumerate(items):
        y = gap + n * (tile + label + gap)
        draw.text((gap, y), f"{item['sku']}  (old {item['old_size'][0]}px -> new {item['new_size']}px)", fill="black")
        for col, source in enumerate((item["old_path"], item["new_path"])):
            with Image.open(source) as image:
                image = image.convert("RGB")
                image.thumbnail((tile, tile))
                sheet.paste(image, (gap + col * (tile + gap) + (tile - image.width) // 2,
                                    y + label + (tile - image.height) // 2))
    sheet.save(path, "JPEG", quality=85)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="photo_upgrade", description=__doc__.split("\n\n")[0])
    parser.add_argument("--review-dir", type=Path, required=True, help="where the large photos and contact sheet go")
    parser.add_argument("--min-size", type=int, default=600, help="upgrade main photos smaller than this (px)")
    parser.add_argument("--include-hidden", action="store_true", help="hidden products too")
    parser.add_argument("--only", nargs="*", help="only these SKUs")
    parser.add_argument("--keep-old", action="store_true", help="keep the old photo as an extra one")
    parser.add_argument("--apply", action="store_true", help="make the new photos the main ones")
    args = parser.parse_args(argv)
    settings = load_settings()
    args.review_dir.mkdir(parents=True, exist_ok=True)

    with db.connect(settings.db_path, readonly=True) as conn:
        todo = small_products(conn, settings.images_dir, args.min_size, args.include_hidden)
    if args.only:
        todo = [t for t in todo if t["sku"] in args.only]
    ready = []
    for n, item in enumerate(todo):
        if n:
            time.sleep(PAUSE_SECONDS)
        try:
            data = fetch_large(item["tcgplayer_id"])
        except urllib.error.HTTPError as exc:
            if exc.code in (403, 429):
                print(f"TCGplayer answered {exc.code}: stopping.")
                break
            print(f"{item['sku']}: no large photo (HTTP {exc.code})")
            continue
        except OSError as exc:
            print(f"{item['sku']}: fetch failed ({exc})")
            continue
        with Image.open(io.BytesIO(data)) as large:
            if max(large.size) <= max(item["old_size"]):
                print(f"{item['sku']}: TCGplayer's photo is no bigger ({large.size}); skipped")
                continue
        square = square_on_white(data)
        item["new_path"] = args.review_dir / f"{item['sku']}.jpg"
        item["new_path"].write_bytes(square)
        item["new_size"] = Image.open(io.BytesIO(square)).width
        item["data"] = square
        ready.append(item)
        print(f"{item['sku']}: {item['old_size'][0]}px -> {item['new_size']}px")
    if ready:
        contact_sheet(ready, args.review_dir / "contact_sheet.jpg")
        print(f"Contact sheet: {args.review_dir / 'contact_sheet.jpg'}")
    if not args.apply:
        print(f"{len(ready)} ready. Nothing changed (run again with --apply).")
        return 0

    conn = db.connect(settings.db_path, writer=True)
    try:
        for item in ready:
            before = {p["id"] for p in product_details.photos(conn, item["id"])}
            added = product_details.add_photos(conn, settings.images_dir, item["id"], [item["data"]],
                                               source=SOURCE, reason="Larger photo from TCGplayer")
            new = [p for p in product_details.photos(conn, item["id"]) if p["id"] not in before]
            if not added or not new:
                print(f"{item['sku']}: already has this photo; skipped")
                continue
            product_details.make_main_photo(conn, item["id"], new[0]["id"])
            if not args.keep_old:
                product_details.remove_photo(conn, settings.images_dir, item["id"], item["image_id"])
            print(f"{item['sku']}: {'new main photo, old one kept' if args.keep_old else 'swapped'}")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
