"""Parse PriceCharting's daily card CSVs (Pokemon, Lorcana) and match rows to TCGplayer
product + printing.

PriceCharting keys products by its own id and gives one TCGplayer id per row, but a
TCGplayer product can have several PriceCharting rows that differ only by a bracket tag
in the name: "Regice #45" vs "Regice [Reverse Holo] #45", "Charizard [1st Edition] #12".
Our price history is keyed by (productId, subTypeName), so the tag picks the printing.

License: data is shown on the site with permission (PriceCharting, 2026-10-09) on the
condition that every price links back to its PriceCharting product page. If the
subscription ends, delete the stored PriceCharting data.

Chinese cards (sets named "Pokemon Chinese ...") have no TCGplayer product, so they can't
be matched; `chinese_rows` picks them out to be kept by PriceCharting id instead.
"""

from __future__ import annotations

import re

PRODUCT_URL = "https://www.pricecharting.com/game/{id}"

# CSV column -> our column. Grade meanings for trading cards per PriceCharting's docs.
PRICE_COLUMNS = {
    "loose-price": "ungraded",
    "cib-price": "grade7",
    "new-price": "grade8",
    "graded-price": "grade9",
    "box-only-price": "grade9_5",
    "manual-only-price": "psa10",
    "bgs-10-price": "bgs10",
    "condition-17-price": "cgc10",
    "condition-18-price": "sgc10",
}

_TAG = re.compile(r"\[([^\]]+)\]")

# PriceCharting names every Chinese set "Pokemon Chinese <set code>", e.g. "Pokemon Chinese CSV8C".
CHINESE_SET_PREFIX = "pokemon chinese"


def parse_money(value: str | None) -> float | None:
    """'$1,234.50' -> 1234.5. Blank or $0.00 means PriceCharting has no price: None."""
    text = str(value or "").replace("$", "").replace(",", "").strip()
    if not text:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return number if number > 0 else None


def parse_int(value: str | None) -> int | None:
    """Whole-number columns such as sales volume; anything else becomes None."""
    text = str(value or "").strip()
    return int(text) if text.isdigit() else None


def printing_tags(product_name: str) -> list[str]:
    """Lower-cased bracket tags in a name: 'Regice [Reverse Holo] #45' -> ['reverse holo']."""
    return [tag.strip().lower() for tag in _TAG.findall(product_name or "")]


def choose_subtype(tags: list[str], subtypes: set[str], sibling_has_first_edition: bool = False) -> str | None:
    """Pick the TCGplayer printing a PriceCharting row describes, or None if unclear.

    `subtypes` are the printings we have prices for on that TCGplayer product.
    `sibling_has_first_edition` says whether another PriceCharting row for the same
    product is tagged [1st Edition].
    """
    if not subtypes:
        return None
    joined = " ".join(tags)
    reverse = [s for s in subtypes if "reverse" in s.lower()]
    first = [s for s in subtypes if s.lower().startswith("1st edition")]
    base = [s for s in subtypes if s not in reverse and s not in first]

    if "reverse" in joined:
        pool = reverse
    elif "1st edition" in joined:
        pool = first
    else:
        pool = base
        # Many Japanese cards only exist as 1st Edition and PriceCharting lists them
        # untagged; if no sibling row claims 1st Edition, the untagged row is it.
        if not pool and not sibling_has_first_edition:
            pool = first
    if not pool:
        return None
    if len(pool) == 1:
        return pool[0]
    # Two candidates left (e.g. Normal vs Holofoil, Unlimited vs Unlimited Holofoil).
    wants_holo = "holo" in joined and "reverse" not in joined
    holo = [s for s in pool if "holo" in s.lower()]
    plain = [s for s in pool if "holo" not in s.lower()]
    if wants_holo and len(holo) == 1:
        return holo[0]
    if not wants_holo and len(plain) == 1:
        return plain[0]
    return None


def choose_lorcana_subtype(tags: list[str], subtypes: set[str], sibling_has_first_edition: bool = False) -> str | None:
    """Pick the Lorcana printing (Normal, Cold Foil or Holofoil) a PriceCharting row describes.

    PriceCharting tags foil rows "[Foil]"; TCGplayer calls the standard foil "Cold Foil" and
    uses "Holofoil" for cards that come only in foil (Enchanted, many promos). An untagged
    row is Normal, or the card's only printing when it has just one. Anything else is left
    unmatched rather than guessed. (`sibling_has_first_edition` is unused; it keeps the same
    signature as choose_subtype.)
    """
    if not subtypes:
        return None
    joined = " ".join(tags)
    if "foil" in joined or "holo" in joined:
        foils = [s for s in subtypes if s in ("Cold Foil", "Holofoil")]
        if len(foils) == 1:
            return foils[0]
        return "Cold Foil" if "cold" in joined and "Cold Foil" in subtypes else None
    if "Normal" in subtypes:
        return "Normal"
    return next(iter(subtypes)) if len(subtypes) == 1 else None


def parse_row(row: dict) -> dict | None:
    """Normalize one CSV row; returns None for rows without a PriceCharting id."""
    pc_id = parse_int(row.get("id"))
    if pc_id is None:
        return None
    name = (row.get("product-name") or "").strip()
    out = {
        "pc_id": pc_id,
        "set_name": (row.get("console-name") or "").strip(),
        "product_name": name,
        "tcg_id": parse_int(row.get("tcg-id")),
        "printing_tag": ", ".join(printing_tags(name)),
        "sales_volume": parse_int(row.get("sales-volume")),
        "release_date": (row.get("release-date") or "").strip() or None,
    }
    for column, field in PRICE_COLUMNS.items():
        out[field] = parse_money(row.get(column))
    return out


def fill_ids_from_siblings(rows: list[dict]) -> int:
    """Give rows without a TCGplayer id the id of their sibling rows, in place.

    PriceCharting's Lorcana file often leaves out the tcg-id on one printing of a whole set
    (every "[Foil]" row of Winterspell, every plain row of Attack of the Vine), while the other
    printing of the same card has it. Siblings share a set and a name once the bracket tags
    are removed ("Anna - Ice Breaker [Foil] #72" -> "Anna - Ice Breaker #72"). A row is filled
    only when its siblings agree on exactly one id. Returns how many rows were filled.
    """
    def key(row: dict) -> tuple[str, str]:
        return row["set_name"], " ".join(_TAG.sub(" ", row["product_name"]).split())

    ids: dict[tuple[str, str], set[int]] = {}
    for row in rows:
        if row["tcg_id"] is not None:
            ids.setdefault(key(row), set()).add(row["tcg_id"])
    filled = 0
    for row in rows:
        if row["tcg_id"] is None:
            candidates = ids.get(key(row), set())
            if len(candidates) == 1:
                row["tcg_id"] = next(iter(candidates))
                filled += 1
    return filled


def match_rows(rows: list[dict], subtypes_by_product: dict[int, set[str]], chooser=choose_subtype) -> tuple[list[dict], dict[str, int]]:
    """Map parsed rows to (productId, subTypeName); one PriceCharting row per printing.

    `chooser` picks the printing from a row's tags: choose_subtype for Pokemon,
    choose_lorcana_subtype for Lorcana.

    When several rows land on the same printing (e.g. a base card and a "[Prize Pack]"
    reprint sharing a TCGplayer id), the row with the fewest extra tags wins, then the
    one with the most yearly sales.
    """
    stats = {"rows": len(rows), "no_tcg_id": 0, "not_in_catalog": 0, "ambiguous_printing": 0, "matched": 0, "duplicates_dropped": 0}
    best: dict[tuple[int, str], dict] = {}
    first_edition_tagged = {
        row["tcg_id"] for row in rows
        if row["tcg_id"] is not None and "1st edition" in " ".join(printing_tags(row["product_name"]))
    }
    for row in rows:
        tcg_id = row["tcg_id"]
        if tcg_id is None:
            stats["no_tcg_id"] += 1
            continue
        subtypes = subtypes_by_product.get(tcg_id)
        if not subtypes:
            stats["not_in_catalog"] += 1
            continue
        tags = printing_tags(row["product_name"])
        subtype = chooser(tags, subtypes, tcg_id in first_edition_tagged)
        if subtype is None:
            stats["ambiguous_printing"] += 1
            continue
        key = (tcg_id, subtype)
        rank = (len(tags), -(row["sales_volume"] or 0))
        current = best.get(key)
        if current is not None:
            stats["duplicates_dropped"] += 1
            if rank >= current["_rank"]:
                continue
        best[key] = {**row, "productId": tcg_id, "subTypeName": subtype, "_rank": rank}
    matched = []
    for row in best.values():
        row.pop("_rank")
        matched.append(row)
    stats["matched"] = len(matched)
    return matched, stats


def chinese_rows(rows: list[dict]) -> list[dict]:
    """Parsed rows for Chinese cards that have at least one price.

    TCGplayer doesn't sell Chinese cards, so these are stored by PriceCharting id
    (pc_id), not matched to a TCGplayer printing.
    """
    return [
        row for row in rows
        if row["set_name"].lower().startswith(CHINESE_SET_PREFIX)
        and any(row[field] is not None for field in PRICE_COLUMNS.values())
    ]
