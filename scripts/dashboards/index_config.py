"""Market-index definitions shared by the builders, the validators and the routes.

Three groups (see "group" below): the era indexes (top N cards by price), the market indexes
(MARKET_INDEX_DEFINITIONS) and the admin-only graded indexes (GRADED_INDEX_DEFINITIONS).
Lorcana's (LORCANA_INDEX_DEFINITIONS, admin-only) use the first two methods.
"""

SV100_GROUP_IDS = [
    24325, 24326, 24269, 24073, 23821, 23651, 23537, 23529,
    23473, 23381, 23353, 23286, 23237, 23228, 23120, 22873,
]

# Contract:
# - group_ids: exact set universe for intentionally narrow historical indexes.
# - generation: category-specific era bucket resolved from set metadata.
# - release_year: (Lorcana) the main sets released that year; see LORCANA_INDEX_DEFINITIONS.
# - exclude_group_ids: preconstructed, reprint, or catch-all buckets outside the
#   expansion-card scope of generation indexes.
# - all_active_groups: global market index across every group with price data.
# - constituent_limit: exact latest-day holdings target.
# - group: "eras" (the top-N-by-price indexes above), "markets" (equal-weighted indexes of
#   a whole market) or "graded" (equal-weighted over PriceCharting graded prices; admin-only
#   for now). Market Stats shows the groups separately. Default "eras".
# - method: "top_n" (default: the top N cards by price, added up) or "equal_weight" (every
#   product counts equally; see market_indexes._build_market_index_payload, or
#   market_indexes._build_graded_index_payload for an index with a "grade").
# - kinds: for a market index, the productKind values included ("card" = singles, "sealed").
# - grade, internal: see GRADED_INDEX_DEFINITIONS below.
INDEX_DEFINITIONS = {
    "pokemon100": {
        "index_name": "Pokemon Top 151",
        "description": "Top 151 cards by market price (all English sets)",
        "base_level": 1000.0,
        "all_active_groups": True,
        "constituent_limit": 151,
        "release_markers_enabled": False,
    },
    "sv100": {
        "index_name": "Scarlet & Violet 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "group_ids": SV100_GROUP_IDS,
        "release_markers_enabled": True,
    },
    "mega100": {
        "index_name": "Mega Evolution 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "generation": "MEG",
        "release_markers_enabled": True,
    },
    "swsh100": {
        "index_name": "Sword & Shield 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "generation": "SWSH",
        "exclude_group_ids": [2686, 3051],  # Battle Academy products.
        "release_markers_enabled": False,
    },
    "sm100": {
        "index_name": "Sun & Moon 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "generation": "SM",
        "exclude_group_ids": [2069, 2208, 2282, 23095],
        "release_markers_enabled": False,
    },
    "xy100": {
        "index_name": "XY 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "generation": "XY",
        "exclude_group_ids": [1528, 1532, 1533, 1536, 1539, 1796, 1840],
        "release_markers_enabled": False,
    },
    "bw100": {
        "index_name": "Black & White 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "generation": "BW",
        "exclude_group_ids": [1538],  # BW Trainer Kit.
        "release_markers_enabled": False,
    },
    "dp100": {
        "index_name": "Diamond & Pearl / Platinum / HGSS 100",
        "description": "Top 100 cards by market price across the DP, Platinum, and HGSS eras",
        "base_level": 1000.0,
        "generation": "DP/HGSS",
        "exclude_group_ids": [1540, 1541],  # HGSS and DP Trainer Kits.
        "release_markers_enabled": False,
    },
    "ex100": {
        "index_name": "EX 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "generation": "EX",
        "exclude_group_ids": [1542, 1543, 1853],  # Trainer Kits and EX Battle Stadium.
        "release_markers_enabled": False,
    },
    "wotc100": {
        "index_name": "Original WOTC 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "group_ids": [604, 1663, 635, 630, 605, 1373, 1441, 1440],
        "release_markers_enabled": False,
    },
    "neo100": {
        "index_name": "Neo 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "group_ids": [1396, 1434, 1389, 1444],
        "release_markers_enabled": False,
    },
    "ecard100": {
        "index_name": "e-Card 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "group_ids": [1375, 1397, 1372],
        "release_markers_enabled": False,
    },
    "jp_pokemon100": {
        "index_name": "JP Pokemon Top 151",
        "description": "Top 151 cards by market price (all active Japanese sets)",
        "base_level": 1000.0,
        "all_active_groups": True,
        "constituent_limit": 151,
        "release_markers_enabled": False,
        "category_id": 85,
    },
    "jp_sv100": {
        "index_name": "JP Scarlet & Violet 100",
        "description": "Top 100 cards by market price",
        "base_level": 1000.0,
        "generation": "SV",
        "release_markers_enabled": True,
        "category_id": 85,
    },
}


# Market indexes (owner, 2026-11-05; per market, decided 2026-12-03): every actively traded
# product, equal-weighted, so a $3 card moves the index as much as a $3,000 one. One set for
# English (category 3) and one for Japanese (85), like the era indexes.
def _market_index(name: str, kinds: list[str], what: str, category_id: int | None = None) -> dict:
    definition = {
        "index_name": name,
        "description": f"Every {what} priced $2 or more, each counting equally",
        "base_level": 1000.0,
        "group": "markets",
        "method": "equal_weight",
        "kinds": kinds,
        "constituent_limit": 100,  # holdings shown: the 100 most valuable products in it
        "release_markers_enabled": False,
    }
    if category_id is not None:
        definition["category_id"] = category_id
    return definition


MARKET_INDEX_DEFINITIONS = {
    "market_all": _market_index("Whole Market", ["card", "sealed"], "English single and sealed product"),
    "market_singles": _market_index("Singles Market", ["card"], "English single"),
    "market_sealed": _market_index("Sealed Market", ["sealed"], "English sealed product"),
    "jp_market_all": _market_index("JP Whole Market", ["card", "sealed"], "Japanese single and sealed product", 85),
    "jp_market_singles": _market_index("JP Singles Market", ["card"], "Japanese single", 85),
    "jp_market_sealed": _market_index("JP Sealed Market", ["sealed"], "Japanese sealed product", 85),
}
INDEX_DEFINITIONS.update(MARKET_INDEX_DEFINITIONS)


# Graded market indexes (owner, 2026-12-03: build it, not public yet). Same equal-weighted
# method over PriceCharting's daily graded prices (market_indexes._build_graded_index_payload).
# - grade: the pricecharting_prices column ("psa10", "grade9" = PriceCharting's graded 9 price).
# - internal: True keeps it admin-only: /index-overview-data answers 404 to anyone else and
#   the apps list it only for a signed-in admin. Remove the flag to publish it.
def _graded_index(name: str, grade: str, what: str, category_id: int | None = None) -> dict:
    definition = {
        "index_name": name,
        "description": f"Every {what} priced $10 or more on PriceCharting, each counting equally",
        "base_level": 1000.0,
        "group": "graded",
        "method": "equal_weight",
        "grade": grade,
        "internal": True,
        "release_markers_enabled": False,
    }
    if category_id is not None:
        definition["category_id"] = category_id
    return definition


GRADED_INDEX_DEFINITIONS = {
    "graded_psa10": _graded_index("PSA 10 Market", "psa10", "English card's PSA 10 price"),
    "graded_9": _graded_index("Grade 9 Market", "grade9", "English card's grade 9 price"),
    "jp_graded_psa10": _graded_index("JP PSA 10 Market", "psa10", "Japanese card's PSA 10 price", 85),
    "jp_graded_9": _graded_index("JP Grade 9 Market", "grade9", "Japanese card's grade 9 price", 85),
}
INDEX_DEFINITIONS.update(GRADED_INDEX_DEFINITIONS)


# Lorcana indexes (docs/lorcana_market_plan.md, Phase 2; built 2026-12-31). Admin-only like the
# rest of Lorcana ("internal"; the category-71 gate in api.py also hides them). Lorcana has no
# eras, so the top-N indexes go by the year a main set came out ("release_year": the groups whose
# publishedOn falls in that year and whose abbreviation is a set number, which leaves out the
# promo groups and Illumineer's Quest). Lorcana 100 covers every group. Its top 100 are mostly
# Enchanted and Iconic cards, so Chase counts every chase card equally instead (owner,
# 2026-12-31), and Sealed counts each set's booster box equally: added-up box prices would be
# Fabled's box (about $800) plus noise, and each new box would make the line jump.
# - rarities: for an equal-weighted index, only cards of these TCGplayer rarities.
# - name_suffix: for an equal-weighted index, only products whose name ends this way
#   ("... Booster Box", which leaves out "... Booster Box Case").
LORCANA_CATEGORY_ID = 71


def _lorcana_year_index(year: int) -> dict:
    return {
        "index_name": f"Lorcana {year} Sets",
        "description": f"Top 100 cards by market price from the sets released in {year}",
        "base_level": 1000.0,
        "release_year": year,
        "release_markers_enabled": True,
        "internal": True,
        "category_id": LORCANA_CATEGORY_ID,
    }


LORCANA_INDEX_DEFINITIONS = {
    "lorcana100": {
        "index_name": "Lorcana 100",
        "description": "Top 100 cards by market price (every Lorcana set and promo)",
        "base_level": 1000.0,
        "all_active_groups": True,
        "constituent_limit": 100,
        "release_markers_enabled": False,
        "internal": True,
        "category_id": LORCANA_CATEGORY_ID,
    },
    **{f"lorcana_{year}": _lorcana_year_index(year) for year in (2023, 2024, 2025, 2026)},
    "lorcana_chase": {
        **_market_index("Lorcana Chase", ["card"], "", LORCANA_CATEGORY_ID),
        "description": "Every Enchanted, Iconic and Epic card priced $2 or more, each counting equally",
        "rarities": ["Enchanted", "Iconic", "Epic"],  # lorcana_rarity.LORCANA_RARITY_TIERS["chase"]
        "internal": True,
    },
    "lorcana_sealed": {
        **_market_index("Lorcana Sealed", ["sealed"], "", LORCANA_CATEGORY_ID),
        "description": "Every set's booster box, each counting equally",
        "name_suffix": " Booster Box",
        "internal": True,
    },
}
INDEX_DEFINITIONS.update(LORCANA_INDEX_DEFINITIONS)


def index_keys_for_category(category_id: int) -> list[str]:
    """Every index key of one market (3 = English, 85 = Japanese, 71 = Lorcana), eras then markets."""
    requested = int(category_id)
    return [
        key
        for key, definition in INDEX_DEFINITIONS.items()
        if int(definition.get("category_id") or 3) == requested
    ]
