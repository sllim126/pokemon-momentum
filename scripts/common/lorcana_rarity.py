"""Lorcana rarity tiers, used to filter and group Lorcana cards like Pokemon's rarity buckets.

The tiers are the owner-approved best judgement in docs/lorcana_market_plan.md
("Lorcana-specific choices"); change them there and here together. TCGplayer's Rarity
values for Lorcana (checked 2026-11-14 across all 21 sets): Common, Uncommon, Rare,
Super Rare, Legendary, Epic, Enchanted, Iconic, Promo, Quest, and "None" on some promos.

    chase  Enchanted, Iconic, Epic      the cards collectors chase
    high   Legendary, Super Rare
    base   Rare, Uncommon, Common
    promo  Promo, None                  split further by PromoType where it matters
    quest  Quest                        Illumineer's Quest cards, shown on their own

Printings (Normal, Cold Foil, Holofoil) are not part of the tier: each printing is its own
tracked item, as Pokemon reverse holos are.
"""

from __future__ import annotations

LORCANA_RARITY_TIERS: dict[str, tuple[str, ...]] = {
    "chase": ("Enchanted", "Iconic", "Epic"),
    "high": ("Legendary", "Super Rare"),
    "base": ("Rare", "Uncommon", "Common"),
    "promo": ("Promo", "None"),
    "quest": ("Quest",),
}

TIER_LABELS = {
    "chase": "Chase (Enchanted, Iconic, Epic)",
    "high": "Legendary and Super Rare",
    "base": "Rare and below",
    "promo": "Promos",
    "quest": "Illumineer's Quest",
}

_TIER_BY_RARITY = {
    rarity.lower(): tier for tier, rarities in LORCANA_RARITY_TIERS.items() for rarity in rarities
}


def lorcana_rarity_tier(rarity: str | None) -> str | None:
    """Return the tier key for a TCGplayer Lorcana rarity, or None if it's empty or unknown.

    Unknown values return None rather than a guess, so a new rarity shows up as
    unclassified instead of landing quietly in the wrong tier.
    """
    if not rarity:
        return None
    return _TIER_BY_RARITY.get(str(rarity).strip().lower())


def lorcana_rarity_tier_sql(column: str = "p.rarity") -> str:
    """The same mapping as a SQL CASE expression, for DuckDB queries over product rows."""
    whens = "\n".join(
        f"  WHEN lower(trim(COALESCE({column}, ''))) IN ({', '.join(repr(r.lower()) for r in rarities)}) THEN '{tier}'"
        for tier, rarities in LORCANA_RARITY_TIERS.items()
    )
    return f"CASE\n{whens}\n  ELSE NULL\nEND"


# ---- A set's "Which cards" menu (Research → Sets → one set), owner's choice 2026-12-14 ----
# The menu lists the five tiers first, then each single rarity, offering only what the set has.
# Filter ids are "tier_<tier>" and "rarity_<name>" (lowercase, spaces as underscores), so they
# can't collide with the Pokemon menu's ids (catalog_routes._BROWSE_SET_FILTER_IDS).

# Single rarities in menu order, from the most chased down.
RARITY_ORDER = ("Enchanted", "Iconic", "Epic", "Legendary", "Super Rare", "Rare", "Uncommon",
                "Common", "Promo", "Quest")


def _rarity_filter_id(rarity: str) -> str:
    return "rarity_" + rarity.lower().replace(" ", "_")


def set_filter_labels() -> dict[str, str]:
    """Every Lorcana set filter id with its menu label, tiers first, in menu order."""
    labels = {f"tier_{tier}": label for tier, label in TIER_LABELS.items()}
    labels.update({_rarity_filter_id(rarity): rarity for rarity in RARITY_ORDER})
    return labels


def matches_set_filter(rarity: str | None, filter_id: str) -> bool:
    """True if a card with this TCGplayer rarity belongs under the menu choice filter_id."""
    if filter_id.startswith("tier_"):
        return lorcana_rarity_tier(rarity) == filter_id[len("tier_"):]
    if filter_id.startswith("rarity_") and rarity:
        return _rarity_filter_id(str(rarity).strip()) == filter_id
    return False


def filter_set_rows(rows: list[dict], filters: str | None) -> tuple[list[dict], list[str]]:
    """Narrow one set's card rows to the chosen filters ("|"-separated ids; empty or "all"
    keeps everything) and list the filters this set has, in menu order, "all" first.

    Rows are dicts with a "rarity" key. A row matching any chosen filter is kept.
    """
    labels = set_filter_labels()
    available = ["all"] + [fid for fid in labels if any(matches_set_filter(r.get("rarity"), fid) for r in rows)]
    chosen = [t.strip().lower() for t in str(filters or "").split("|") if t.strip().lower() in labels]
    if not chosen:
        return rows, available
    return [r for r in rows if any(matches_set_filter(r.get("rarity"), fid) for fid in chosen)], available
