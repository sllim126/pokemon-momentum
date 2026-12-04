"""Poke6s binders: designs shown at /binders, pre-order list only (owner, 2026-11-14).

Each design is a Markdown file in storefront/content/binders/<slug>.md. The front matter
(flat `key: value` lines, see markdown.split_front_matter) describes it; the body is the
"Details" text on its page. Example:

    ---
    title: Midnight Foil
    line: Pokémon
    color: #1d2a4a
    accent: #d6b25e
    stamp: M1
    sizes: 4=24.99, 9=32.99, 12=36.99
    pages: 20
    ships: Spring 2027
    status: list
    limit: 2
    sort: 1
    demo: true
    summary: One line for the grid and the page description.
    ---

- line: groups the designs; /binders has one tab per line (Pokémon, Lorcana, KPDH ...).
- color, accent: cover and zip/stamp colours, #rrggbb. Bad values fall back to grey.
- stamp: up to 4 characters stamped on the cover art. Owner rule: colours and codes only,
  no licensed artwork.
- sizes: pockets per page = price in dollars. pages: double-sided pages (default 20);
  capacity = pockets x pages x 2.
- status: list (take sign-ups for the pre-order list) or closed (list closed).
- limit: most per household once pre-orders open (optional). sort: lowest first.
- demo: true marks a demo design: its page says so, is noindex and stays out of the sitemap.
- No comments after values: the front matter keeps everything after the colon.

There is no checkout for binders yet. Every design takes sign-ups for its pre-order list
(binder_list.py, table binder_waitlist); when pre-orders open the owner emails that list.
Taking pre-order payments needs checkout switched on plus the pre-order rules in
docs/storefront_plan.md ("Binders") first.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

from .markdown import render, split_front_matter

log = logging.getLogger("storefront")

_HEX = re.compile(r"^#[0-9a-fA-F]{6}$")
_SLUG = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
STATUSES = ("list", "closed")
# Cover art falls back to these when a file's colours are missing or not #rrggbb.
DEFAULT_COLOR = "#2a3550"
DEFAULT_ACCENT = "#d9e2f2"


class BinderError(ValueError):
    """A binder file that can't be shown; the message says which field."""


@dataclass(frozen=True)
class Size:
    pockets: int
    price_cents: int
    capacity: int


@dataclass(frozen=True)
class Binder:
    slug: str
    title: str
    line: str
    line_slug: str
    color: str
    accent: str
    stamp: str
    sizes: tuple[Size, ...]
    pages: int
    ships: str
    status: str
    limit: int | None
    sort: int
    demo: bool
    summary: str
    html: str = field(repr=False)

    @property
    def from_cents(self) -> int:
        return min(s.price_cents for s in self.sizes)

    def size(self, pockets: int | None) -> Size:
        """The size asked for, or the smallest one when it isn't offered."""
        for s in self.sizes:
            if s.pockets == pockets:
                return s
        return self.sizes[0]


def slugify(text: str) -> str:
    text = text.lower().replace("é", "e")
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


def _sizes(raw: str, pages: int) -> tuple[Size, ...]:
    sizes = []
    for part in raw.split(","):
        pockets, _, price = part.partition("=")
        try:
            n, dollars = int(pockets.strip()), float(price.strip())
        except ValueError:
            raise BinderError(f"sizes: '{part.strip()}' is not pockets=price") from None
        if n <= 0 or dollars <= 0:
            raise BinderError(f"sizes: '{part.strip()}' must be positive")
        sizes.append(Size(n, round(dollars * 100), n * pages * 2))
    if not sizes:
        raise BinderError("sizes: at least one size is needed")
    return tuple(sorted(sizes, key=lambda s: s.pockets))


def parse(slug: str, text: str) -> Binder:
    """One binder from its file's text. Raises BinderError when it can't be shown."""
    if not _SLUG.match(slug):
        raise BinderError(f"file name '{slug}' must be lower-case words joined by hyphens")
    meta, body = split_front_matter(text)
    title = meta.get("title", "").strip()
    if not title:
        raise BinderError("title is missing")
    try:
        pages = int(meta.get("pages") or 20)
        limit = int(meta["limit"]) if meta.get("limit") else None
        sort = int(meta.get("sort") or 100)
    except ValueError:
        raise BinderError("pages, limit and sort must be whole numbers") from None
    status = meta.get("status", "list").strip().lower()
    if status not in STATUSES:
        raise BinderError(f"status must be one of {', '.join(STATUSES)}")
    line = meta.get("line", "").strip() or "Binders"
    # A bad colour shouldn't hide the design: the art falls back to the defaults.
    color = meta.get("color", "").strip()
    accent = meta.get("accent", "").strip()
    return Binder(
        slug=slug, title=title, line=line, line_slug=slugify(line),
        color=color if _HEX.match(color) else DEFAULT_COLOR,
        accent=accent if _HEX.match(accent) else DEFAULT_ACCENT,
        stamp=meta.get("stamp", "").strip()[:4],
        sizes=_sizes(meta.get("sizes", ""), pages), pages=pages,
        ships=meta.get("ships", "").strip(), status=status, limit=limit, sort=sort,
        demo=meta.get("demo", "").strip().lower() == "true",
        summary=meta.get("summary", "").strip(), html=render(body))


def load(folder: Path) -> dict[str, Binder]:
    """Every binder in the folder, keyed by slug, in display order. A file that can't be
    parsed is logged and skipped so one typo doesn't take the section down."""
    found = []
    for path in sorted(folder.glob("*.md")):
        try:
            found.append(parse(path.stem, path.read_text(encoding="utf-8")))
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
