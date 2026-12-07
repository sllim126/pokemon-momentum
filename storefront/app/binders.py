"""Poke6s binders: designs shown at /binders, sign-up lists only for now (Phase 5, owner 2026-12-04).

How binders are sold (docs/storefront_plan.md, "Phase 5"): every design and size has a free
sign-up list. Paid pre-orders open later, design by design, once the factory has quoted and
there's a firm ship date. Until a size has a price, its page says "Price announced when
pre-orders open".

Each design is a Markdown file in storefront/content/binders/<slug>.md. The front matter
(flat `key: value` lines, see markdown.split_front_matter) describes it, and the body is the
"Details" text on its page. Example:

    ---
    title: Fry Day
    line: Pokémon
    stage: sample
    shell: #c8102e
    border: #7a1414
    zipper: #f5c400
    pull: #f5c400
    lining: #f5c400
    pages: #111111
    sizes: 9, 12
    limit: 2
    sort: 1
    summary: One line for the grid and the page description.
    ---

- title: the design's name. Store rule: no other company's trademarks in names.
- line: groups the designs for the filter column (Pokémon, KPDH, Lorcana ...). Lines other
  than Pokémon must be described as "for <game> cards", never as official.
- stage: `sample` (the factory has made an approved sample) or `design` (colours chosen,
  no sample yet; the default).
- shell, border, zipper, pull, lining, pages: the six parts the factory colours, #rrggbb.
  shell is required. A missing or bad colour falls back to a neutral one so a typo can't hide
  the design. border: rainbow draws a multi-colour border; use it only where the owner allows
  it (Prismatic).
- code: the spine text, an era code only (e.g. `SV4.5`), printed upright and stacked
  (`SV` over `4.5`) in the middle of the spine (owner, 2026-12-04). No word from the set's
  name, and never an official set code, set name, symbol or logo.
- lettering: the spine text's colour, #rrggbb; gold foil when left out.
- photos: mock-up or sample pictures, by name, in the order shown, e.g.
  `photos: front, open, zipper, spine, back`. Each name needs `photos/<slug>/<name>-1200.webp`
  and `<name>-480.webp` beside the design files (made by storefront/scripts/binder_photos.py);
  a name without its files is skipped with a log line. A design with photos shows them,
  captioned as a reference design; without photos it shows the drawings.
- sizes: pockets per page, comma-separated. Optional parts per size:
  `xPAGES` for double-sided pages, if it differs from the usual count in PAGES_BY_POCKETS,
  and `=PRICE` in dollars once pre-orders open. For example `4, 9x20=34.99, 12x26=38.99`.
  Capacity = pockets x pages x 2.
- status: list (taking sign-ups, the default) or closed (list closed).
- limit: most per household once pre-orders open (owner: 2). sort: lowest first.
- No comments after values: the front matter keeps everything after the colon.

Taking pre-order payments is not built yet; it needs size variants as products, a ship-by
date and the pre-order rules in the plan.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field, replace
from pathlib import Path

from .markdown import render, split_front_matter

log = logging.getLogger("storefront")

_HEX = re.compile(r"^#[0-9a-fA-F]{6}$")
_SLUG = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
# One size: pockets, optional xPAGES, optional =PRICE. "12x26=38.99", "9=34.99", "4".
PHOTO_WIDTHS = (480, 1200)
# Alt text for the usual photo names; any other name is read as "<name> view".
PHOTO_LABELS = {"front": "closed, front and spine", "open": "open, lining and pages",
                "zipper": "zipper and edge close-up", "spine": "spine lettering",
                "back": "back cover with the Poke6s mark"}
_SIZE = re.compile(r"^(\d{1,2})(?:\s*x\s*(\d{1,3}))?(?:\s*=\s*(\d+(?:\.\d{1,2})?))?$")
STATUSES = ("list", "closed")
STAGES = ("design", "sample")
# Double-sided pages a binder usually has at each pocket count (the common zip binders on the
# market: 4 and 9 pocket hold 20 pages; 12 pocket 26; 16 pocket 34). A design overrides it
# with `xPAGES` once the factory confirms its own counts.
PAGES_BY_POCKETS = {4: 20, 9: 20, 12: 26, 16: 34}
DEFAULT_PAGES = 20
DEFAULT_POCKETS = 9   # the size a design's page opens on when it offers it
# Neutral fallbacks for each coloured part.
DEFAULT_COLOURS = {"shell": "#2a3550", "border": "#1b1f2a", "zipper": "#d9e2f2", "pull": "#d9e2f2",
                   "lining": "#3a4256", "pages": "#111111"}
RAINBOW = "rainbow"
GOLD_FOIL = "#d9b55a"   # the spine lettering unless a design sets `lettering`


class BinderError(ValueError):
    """A binder file that can't be shown; the message says which field."""


@dataclass(frozen=True)
class Size:
    pockets: int
    pages: int
    price_cents: int | None   # None until pre-orders open for this size

    @property
    def capacity(self) -> int:
        return self.pockets * self.pages * 2


@dataclass(frozen=True)
class Binder:
    slug: str
    title: str
    line: str
    line_slug: str
    stage: str
    colours: dict[str, str]
    code: str
    sizes: tuple[Size, ...]
    status: str
    limit: int | None
    sort: int
    summary: str
    html: str = field(repr=False)
    photos: tuple[str, ...] = ()
    lettering: str = GOLD_FOIL

    @property
    def code_lines(self) -> tuple[str, ...]:
        """The spine code as printed, stacked: letters over the number ("SV6.5" -> "SV", "6.5")."""
        m = re.match(r"^([A-Za-z]+)\s*(\d.*)$", self.code)
        return (m.group(1), m.group(2)) if m else ((self.code,) if self.code else ())

    def photo_alt(self, name: str) -> str:
        return f"{self.title} binder, {PHOTO_LABELS.get(name, name.replace('-', ' ') + ' view')}"

    @property
    def from_cents(self) -> int | None:
        """The lowest price set, or None while no size has a price."""
        prices = [s.price_cents for s in self.sizes if s.price_cents is not None]
        return min(prices) if prices else None

    @property
    def default_size(self) -> Size:
        """The size a page opens on: 9-pocket when offered (owner, 2026-12-04), else the smallest."""
        return next((s for s in self.sizes if s.pockets == DEFAULT_POCKETS), self.sizes[0])

    def size(self, pockets: int | None) -> Size:
        """The size asked for, or the default size when it isn't offered."""
        for s in self.sizes:
            if s.pockets == pockets:
                return s
        return self.default_size


def slugify(text: str) -> str:
    text = text.lower().replace("é", "e")
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


def _sizes(raw: str) -> tuple[Size, ...]:
    sizes: dict[int, Size] = {}
    for part in (p.strip() for p in raw.split(",") if p.strip()):
        m = _SIZE.match(part)
        if not m:
            raise BinderError(f"sizes: '{part}' is not pockets, pocketsxPAGES or pockets=PRICE")
        pockets = int(m.group(1))
        pages = int(m.group(2)) if m.group(2) else PAGES_BY_POCKETS.get(pockets, DEFAULT_PAGES)
        price = round(float(m.group(3)) * 100) if m.group(3) else None
        if pockets <= 0 or pages <= 0 or price == 0:
            raise BinderError(f"sizes: '{part}' must be positive")
        sizes[pockets] = Size(pockets, pages, price)
    if not sizes:
        raise BinderError("sizes: at least one size is needed")
    return tuple(sorted(sizes.values(), key=lambda s: s.pockets))


def _colours(meta: dict[str, str]) -> dict[str, str]:
    if not _HEX.match(meta.get("shell", "").strip()):
        raise BinderError("shell: a #rrggbb colour is needed")
    found = {}
    for part, fallback in DEFAULT_COLOURS.items():
        value = meta.get(part, "").strip()
        if part == "border" and value.lower() == RAINBOW:
            found[part] = RAINBOW
        else:
            found[part] = value.lower() if _HEX.match(value) else fallback
    return found


def parse(slug: str, text: str) -> Binder:
    """One binder from its file's text. Raises BinderError when it can't be shown."""
    if not _SLUG.match(slug):
        raise BinderError(f"file name '{slug}' must be lower-case words joined by hyphens")
    meta, body = split_front_matter(text)
    title = meta.get("title", "").strip()
    if not title:
        raise BinderError("title is missing")
    try:
        limit = int(meta["limit"]) if meta.get("limit") else None
        sort = int(meta.get("sort") or 100)
    except ValueError:
        raise BinderError("limit and sort must be whole numbers") from None
    status = meta.get("status", "list").strip().lower()
    if status not in STATUSES:
        raise BinderError(f"status must be one of {', '.join(STATUSES)}")
    stage = meta.get("stage", "design").strip().lower()
    if stage not in STAGES:
        raise BinderError(f"stage must be one of {', '.join(STAGES)}")
    line = meta.get("line", "").strip() or "Binders"
    return Binder(
        slug=slug, title=title, line=line, line_slug=slugify(line), stage=stage,
        colours=_colours(meta),
        code=meta.get("code", "").strip()[:8],
        sizes=_sizes(meta.get("sizes", "")), status=status, limit=limit, sort=sort,
        summary=meta.get("summary", "").strip(), html=render(body), photos=_photo_names(meta.get("photos", "")),
        lettering=_lettering(meta.get("lettering", "")))


def _lettering(raw: str) -> str:
    value = raw.strip().lower()
    return value if _HEX.match(value) else GOLD_FOIL


def _photo_names(raw: str) -> tuple[str, ...]:
    names = tuple(dict.fromkeys(p.strip().lower() for p in raw.split(",") if p.strip()))
    for name in names:
        if not _SLUG.match(name):
            raise BinderError(f"photos: '{name}' must be lower-case words joined by hyphens")
    return names


def photo_files_present(folder: Path, binder: Binder) -> Binder:
    """The binder with only the photos whose WebP files exist in folder/photos/<slug>/."""
    kept = []
    for name in binder.photos:
        missing = [w for w in PHOTO_WIDTHS if not (folder / "photos" / binder.slug / f"{name}-{w}.webp").is_file()]
        if missing:
            log.warning("Binder %s: photo '%s' skipped, no %s px file", binder.slug, name, missing[0])
        else:
            kept.append(name)
    return replace(binder, photos=tuple(kept))


def load(folder: Path) -> dict[str, Binder]:
    """Every binder in the folder, keyed by slug, in display order. A file that can't be
    parsed is logged and skipped so one typo doesn't take the section down."""
    found = []
    for path in sorted(folder.glob("*.md")):
        try:
            found.append(photo_files_present(folder, parse(path.stem, path.read_text(encoding="utf-8"))))
        except BinderError as exc:
            log.warning("Binder %s skipped: %s", path.name, exc)
    found.sort(key=lambda b: (b.sort, b.title))
    return {b.slug: b for b in found}


def lines(binders: dict[str, Binder]) -> list[tuple[str, str]]:
    """(slug, name) of each line, in the order the designs come."""
    seen: dict[str, str] = {}
    for b in binders.values():
        seen.setdefault(b.line_slug, b.line)
    return list(seen.items())
