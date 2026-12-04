"""Make a binder design's photos for the store (binders.py, "photos").

Each picture becomes a square WebP at 1200 and 480 px wide in
storefront/content/binders/photos/<slug>/<name>-<width>.webp. It is padded to a square with its
own corner colour, so tiles line up whatever shape the mock-up was, and saved without metadata.

    python3 storefront/scripts/binder_photos.py sv6-5-shrouded front=front.png open=open.png ...

Then list the names in the design file (`photos: front, open, ...`) in the order to show them.
Needs Pillow (in storefront/requirements.txt).
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

from PIL import Image

WIDTHS = (480, 1200)   # binders.PHOTO_WIDTHS
DEFAULT_DIR = Path(__file__).resolve().parents[1] / "content" / "binders" / "photos"
NAME = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


def square(img: Image.Image) -> Image.Image:
    """The picture centred on a square canvas filled with its top-left pixel's colour."""
    img = img.convert("RGB")
    side = max(img.size)
    canvas = Image.new("RGB", (side, side), img.getpixel((0, 0)))
    canvas.paste(img, ((side - img.width) // 2, (side - img.height) // 2))
    return canvas


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("slug", help="the design's file name without .md, e.g. sv6-5-shrouded")
    ap.add_argument("photos", nargs="+", metavar="name=path", help="photo name and source image")
    ap.add_argument("--out", type=Path, default=DEFAULT_DIR, help="photos folder (default: %(default)s)")
    args = ap.parse_args(argv)
    if not NAME.match(args.slug):
        ap.error("slug must be lower-case words joined by hyphens")
    folder = args.out / args.slug
    folder.mkdir(parents=True, exist_ok=True)
    for pair in args.photos:
        name, _, src = pair.partition("=")
        if not NAME.match(name) or not src:
            ap.error(f"'{pair}' should be name=path, with a lower-case name")
        with Image.open(src) as img:
            sq = square(img)
        for width in WIDTHS:
            out = folder / f"{name}-{width}.webp"
            sq.resize((width, width), Image.LANCZOS).save(out, "WEBP", quality=82, method=6)
            print(f"{out}  {out.stat().st_size // 1024} KB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
