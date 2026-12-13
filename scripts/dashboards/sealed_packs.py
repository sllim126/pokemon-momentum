"""Sealed products: how many booster packs a product holds, from which sets, what kind of
product it is, and its retail price per pack. Used by /sealed_deals in market_data_routes.py (Sealed Deals in
both apps), which compares a product's price with buying the same packs loose.

Moved out of api.py unchanged on 2026-12-12 (api.py split, stage 1).

Where a product's pack count and mix come from, most trusted first:
- sealed_pack_overrides.csv next to this file: the owner's product-by-product checklist,
  loaded into _SEALED_PACK_COUNT_OVERRIDES_BY_PRODUCT_ID below (it wins over hand entries);
- the hand entries in this file (_SEALED_PACK_COUNT_OVERRIDES_BY_PRODUCT_ID, by name,
  _SEALED_PACK_COMPOSITION_OVERRIDES);
- _infer_pack_count: worked out from the product name and type.
Japanese products use _jp_pricing_profile for pack counts and yen retail prices.
"""

import csv
import re
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent

_SEALED_EXCLUDE_TOKENS = (
    "code card",
    "digital bundle",
    "digital",
    "online",
    "ptcgo",
)

_SEALED_EXCLUDE_NAME_PATTERNS = (
    "battle deck",
    "league battle deck",
    "v battle deck",
    "ex battle deck",
    "mega battle deck",
    "battle academy",
)

_SEALED_PACK_COMPOSITION_OVERRIDES = [
    # Pack mixes from the product listings (owner, 2026-10-13).
    {
        "match": ["charizard ex super premium collection"],
        "packs": [
            {"set": "Stellar Crown", "count": 2},
            {"set": "Temporal Forces", "count": 2},
            {"set": "Twilight Masquerade", "count": 2},
            {"set": "Paradox Rift", "count": 2},
            {"set": "Obsidian Flames", "count": 2},
        ],
        "product_type": "Super Premium Collection",
    },
    {
        "match": ["prismatic evolutions super premium collection"],
        "packs": [{"set": "Prismatic Evolutions", "count": 15}],
        "product_type": "Super Premium Collection",
    },
    # Cases (owner, 2026-10-13): Super-Premium and Ultra Premium Collection cases hold 4.
    {
        "match": ["prismatic evolutions super premium collection", "case"],
        "packs": [{"set": "Prismatic Evolutions", "count": 60}],
        "product_type": "Super Premium Collection Case",
    },
    {
        "match": ["mega charizard x ex ultra premium collection", "case"],
        "packs": [
            {"set": "Destined Rivals", "count": 16},
            {"set": "Journey Together", "count": 16},
            {"set": "Phantasmal Flames", "count": 16},
            {"set": "Mega Evolution", "count": 16},
            {"set": "Surging Sparks", "count": 8},
        ],
        "product_type": "Ultra Premium Collection Case",
    },
    {
        "match": ["team rocket's moltres ex ultra premium collection", "case"],
        "packs": [
            {"set": "Destined Rivals", "count": 8},
            {"set": "Journey Together", "count": 16},
            {"set": "Temporal Forces", "count": 8},
            {"set": "Paradox Rift", "count": 8},
            {"set": "Obsidian Flames", "count": 12},
            {"set": "Paldea Evolved", "count": 12},
            {"set": "Scarlet and Violet", "count": 8},
        ],
        "product_type": "Ultra Premium Collection Case",
    },
    # One Celebrations UPC: 3 Vivid Voltage, 3 Chilling Reign, 2 Darkness Ablaze and 17
    # Celebrations (4-card) packs (owner, 2026-10-19).
    {
        "match": ["celebrations ultra premium collection"],
        "packs": [
            {"set": "Vivid Voltage", "count": 3},
            {"set": "Chilling Reign", "count": 3},
            {"set": "Darkness Ablaze", "count": 2},
            {"set": "Celebrations", "count": 17},
        ],
        "product_type": "Ultra Premium Collection",
    },
    {
        "match": ["mega charizard x ex ultra premium collection"],
        "packs": [
            {"set": "Destined Rivals", "count": 4},
            {"set": "Journey Together", "count": 4},
            {"set": "Phantasmal Flames", "count": 4},
            {"set": "Mega Evolution", "count": 4},
            {"set": "Surging Sparks", "count": 2},
        ],
        "product_type": "Ultra Premium Collection",
    },
    {
        "match": ["team rocket's moltres ex ultra-premium collection"],
        "packs": [
            {"set": "Destined Rivals", "count": 2},
            {"set": "Journey Together", "count": 4},
            {"set": "Temporal Forces", "count": 2},
            {"set": "Paradox Rift", "count": 2},
            {"set": "Obsidian Flames", "count": 3},
            {"set": "Paldea Evolved", "count": 3},
            {"set": "Scarlet and Violet", "count": 2},
        ],
        "product_type": "Ultra Premium Collection",
    },
]

_SEALED_PACK_COUNT_OVERRIDES_BY_PRODUCT_ID = {
    # Booster box / ETB / bundle case counts provided by user.
    248124: {"pack_count": 216},
    190325: {"pack_count": 3},
    513409: {"pack_count": 360},
    635609: {"pack_count": 360},  # 6 displays x 10 bundles x 6 packs (owner, 2026-10-19)
    247655: {"pack_count": 216},
    506640: {"pack_count": 90},
    528030: {"pack_count": 44},
    530142: {"pack_count": 216},
    278793: {"pack_count": 216},
    243722: {"pack_count": 80},
    530105: {"pack_count": 150},
    609238: {"pack_count": 120},
    624678: {"pack_count": 216},
    256145: {"pack_count": 216},
    283391: {"pack_count": 216},
    236259: {"pack_count": 216},
    515970: {"pack_count": 64},
    530700: {"pack_count": 90},
    453471: {"pack_count": 100},
    256271: {"pack_count": 80},
    496905: {"pack_count": 216},
    600697: {"pack_count": 44},
    655281: {"pack_count": 216},
    454377: {
        "pack_count": 64,
        "packs": [{"set": "SWSH Random", "count": 64}],
        "product_type": "Ultra Premium Collection Case",
    },
    614449: {"pack_count": 216},
    580708: {"pack_count": 216},
    628398: {"pack_count": 90},
    628396: {"pack_count": 1, "product_type": "Pack Blister"},
    628395: {"pack_count": 1, "product_type": "Pack Blister"},
    648588: {"pack_count": 9},
    646039: {"pack_count": 18, "product_type": "Half Booster Box"},
    649413: {"pack_count": 18, "product_type": "Half Booster Box"},
    649421: {"pack_count": 18, "product_type": "Half Booster Box"},
    541171: {"pack_count": 3, "product_type": "Tin"},
    587368: {"pack_count": 3, "product_type": "Tin"},
    558713: {"pack_count": 35, "product_type": "Mini Pack Bundle", "msrp_total": 14.99},
    591147: {"pack_count": 3, "product_type": "Tin"},
    280302: {"pack_count": 40, "product_type": "Mini Pack Bundle"},
    591145: {"pack_count": 3, "product_type": "Tin"},
    591146: {"pack_count": 3, "product_type": "Tin"},
    562354: {"pack_count": 5, "product_type": "Tin"},
    562357: {"pack_count": 5, "product_type": "Tin"},
    562356: {"pack_count": 5, "product_type": "Tin"},
    544241: {"pack_count": 5, "product_type": "Tin"},
    636740: {"pack_count": 8},
    475646: {"pack_count": 11},
    210566: {"pack_count": 4},
    616737: {"pack_count": 7},
    475647: {"pack_count": 11},
    644731: {"pack_count": 216},
    591211: {"pack_count": 120, "product_type": "Mini Pack Bundle"},
    566954: {"pack_count": 80, "product_type": "Mini Pack Bundle"},
    # Mixed sealed layouts supplied by user notes.
    # Celebrations UPC case: 4 UPCs (owner, 2026-10-13), each 3 Vivid Voltage, 3 Chilling Reign,
    # 2 Darkness Ablaze and 17 Celebrations packs (owner, 2026-10-19).
    518638: {
        "pack_count": 100,
        "packs": [
            {"set": "Vivid Voltage", "count": 12},
            {"set": "Chilling Reign", "count": 12},
            {"set": "Darkness Ablaze", "count": 8},
            {"set": "Celebrations", "count": 68},
        ],
        "product_type": "Ultra Premium Collection Case",
    },
    251895: {
        "pack_count": 150,
        "packs": [
            {"set": "Celebrations", "count": 100},
            {"set": "SWSH Random", "count": 50},
        ],
        "product_type": "Elite Trainer Box Case",
    },
}

# Pack counts and pack mixes the owner checked product by product (the sealed pack checklist,
# 2026-10-19), kept in sealed_pack_overrides.csv next to this file: product_id, product,
# pack_count, packs ("4x Lost Origin; 1x Vivid Voltage"), source. They win over the entries
# above. Set names in `packs` must match a loose "<Set> Booster Pack" listing's set name
# (see loosePackPrices in desktop_home.html) for the app to price those packs; "Unknown"
# marks packs whose set isn't known, so the product gets no loose-pack comparison.
SEALED_PACK_OVERRIDES_CSV = SCRIPT_DIR / "sealed_pack_overrides.csv"


def _load_sealed_pack_overrides_csv(path: Path = SEALED_PACK_OVERRIDES_CSV) -> dict[int, dict]:
    """Hand-entered pack counts for sealed products, {productId: row}, from SEALED_PACK_OVERRIDES_CSV.

    Used when a product's name doesn't tell us how many packs it holds. A missing file gives
    {}; a bad line is skipped.
    """
    overrides: dict[int, dict] = {}
    if not path.exists():
        return overrides
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            try:
                product_id = int(row["product_id"])
                pack_count = int(row["pack_count"])
            except (KeyError, TypeError, ValueError):
                continue  # a bad line is skipped, not fatal
            override: dict = {"pack_count": pack_count}
            packs = []
            for part in (row.get("packs") or "").split(";"):
                match = re.fullmatch(r"\s*(\d+)x\s+(.+?)\s*", part)
                if match:
                    packs.append({"set": match.group(2), "count": int(match.group(1))})
            if packs:
                override["packs"] = packs
            overrides[product_id] = override
    return overrides


_SEALED_PACK_COUNT_OVERRIDES_BY_PRODUCT_ID.update(_load_sealed_pack_overrides_csv())

_SEALED_PACK_COUNT_OVERRIDES_BY_NAME = [
    # Ascended Heroes Collection - Erika / Larry: 2 booster packs, a foil promo and a coin
    # (retailer listings, 2026-10-13; MSRP $9.99). Both the 1-Tab and 3-Tab listings.
    {"match": ["ascended heroes collection", "erika"], "pack_count": 2, "product_type": "Collection Box"},
    {"match": ["ascended heroes collection", "larry"], "pack_count": 2, "product_type": "Collection Box"},
    {
        "match": ["pokemon center", "elite trainer box", "scarlet", "violet"],
        "pack_count": 11,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "scarlet", "violet"],
        "pack_count": 9,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "mega"],
        "pack_count": 11,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "mega"],
        "pack_count": 9,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "crown zenith"],
        "pack_count": 12,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "crown zenith"],
        "pack_count": 10,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "celestial storm"],
        "pack_count": 8,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "celestial storm"],
        "pack_count": 6,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "brilliant stars"],
        "pack_count": 10,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "brilliant stars"],
        "pack_count": 8,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "fusion strike"],
        "pack_count": 8,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "fusion strike"],
        "pack_count": 6,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "pokemon go"],
        "pack_count": 12,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "pokemon go"],
        "pack_count": 10,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "hidden fates"],
        "pack_count": 10,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "hidden fates"],
        "pack_count": 8,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "cosmic eclipse"],
        "pack_count": 8,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "cosmic eclipse"],
        "pack_count": 6,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "lost origin"],
        "pack_count": 10,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "lost origin"],
        "pack_count": 8,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "astral radiance"],
        "pack_count": 10,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "astral radiance"],
        "pack_count": 8,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "elite trainer box", "silver tempest"],
        "pack_count": 10,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["elite trainer box", "silver tempest"],
        "pack_count": 8,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "sun", "moon", "elite trainer box", "lunala"],
        "pack_count": 8,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["sun", "moon", "elite trainer box", "lunala"],
        "pack_count": 6,
        "product_type": "Elite Trainer Box",
    },
    {
        "match": ["pokemon center", "sun", "moon", "elite trainer box", "solgaleo"],
        "pack_count": 8,
        "product_type": "Pokemon Center ETB",
    },
    {
        "match": ["sun", "moon", "elite trainer box", "solgaleo"],
        "pack_count": 6,
        "product_type": "Elite Trainer Box",
    },
]

# JP supplier list (box-level JPY) provided by user; MSRP baseline uses +25% uplift.
# JP MSRP tiers (box configuration + yen/pack):
# - Regular sets: 30 packs/box at ¥180 per pack
# - High class sets: 10 packs/box at ¥550 per pack
# - 151: 20 packs/box at ¥290 per pack
# - Black Bolt / White Flare regular boxes: 20 packs/box at ¥290 per pack
# - Black Bolt / White Flare deluxe boxes: 4 deluxe packs/box. We price each deluxe
#   pack as 5 regular packs because each deluxe pack contains 35 cards vs 7 cards
#   in the regular format, so the MSRP baseline becomes ¥1450 per deluxe pack.
# Specialty ("High Class") sets: 10 packs of 10 cards per box (owner, 2026-10-19). Keys are
# matched against TCGplayer's product and group names, so use their spelling ("Terastal Fest
# ex", not "Terastal Festival"); a box name that says "High Class" is caught regardless.
_JP_HIGH_CLASS_SET_KEYS = (
    "terastal fest",
    "vstar universe",
    "shiny treasure",
    "vmax climax",
    "shiny star v",
    "tag all stars",
    "gx ultra shiny",
    "mega dream",
)
_JP_TWENTY_PACK_SET_KEYS = (
    "151",
    "black bolt",
    "white flare",
)
_JP_DELUXE_SET_KEYS = (
    "black bolt deluxe",
    "white flare deluxe",
)
# Special sets with their own box size and retail price (owner, 2026-10-19):
# key -> (packs per box, JPY retail per pack).
_JP_SPECIAL_BOX_SIZES = {
    "25th anniversary collection": (16, 297.0),  # 16 packs of 5 cards, box ¥4,752
    "mega expansion 30th celebration": (20, 360.0),  # 20 packs of 6 cards (English: 5), box ¥7,200
    # Retail price per pack not confirmed for these yet; the regular ¥180 is used meanwhile.
    "dark phantasma": (20, 180.0),  # S10a: 20 packs of 6 cards
    "pokemon go": (20, 180.0),  # S10b: 20 packs of 6 cards (one is a code card)
    "battle region": (10, 180.0),  # S9a: 10 packs of 10 cards
}
_JPY_TO_USD_RATE = 1.0 / 159.48


def _optional_float(value) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if parsed != parsed:  # NaN
        return None
    return parsed


def _should_exclude_sealed_name(name_raw: str) -> bool:
    lower = (name_raw or "").lower()
    if any(token in lower for token in _SEALED_EXCLUDE_TOKENS):
        return True
    if any(pattern in lower for pattern in _SEALED_EXCLUDE_NAME_PATTERNS):
        return True
    return False


def _is_trick_or_trade_product(name_raw: str) -> bool:
    lower = (name_raw or "").lower()
    return "trick or trade" in lower or "booster bundle trick or trade" in lower


def _parse_bundle_multiplier(name: str) -> int:
    patterns = (
        r"\[\s*set of\s*(\d+)\s*\]",
        r"\[\s*bundle of\s*(\d+)\s*\]",
        r"\bset of\s*(\d+)\b",
        r"\bbundle of\s*(\d+)\b",
    )
    for pattern in patterns:
        match = re.search(pattern, name)
        if match:
            return max(1, int(match.group(1)))
    return 1


def _find_pack_composition_override(name_raw: str) -> dict | None:
    lower = _sealed_name(name_raw)
    for override in _SEALED_PACK_COMPOSITION_OVERRIDES:
        tokens = [_sealed_name(token) for token in override.get("match", [])]
        if "case" in lower and "case" not in tokens:
            continue
        if tokens and all(token in lower for token in tokens):
            return override
    return None


def _find_pack_count_override(product_id: int | None) -> dict | None:
    if product_id is None:
        return None
    return _SEALED_PACK_COUNT_OVERRIDES_BY_PRODUCT_ID.get(int(product_id))


# Elite Trainer Boxes per factory case (owner, 2026-10-13): Pokemon Center exclusive ETB
# cases hold 4, regular retail ETB cases 10.
ETB_PER_CASE = {"pokemon_center": 4, "retail": 10}


def _etb_case_override(name_raw: str, product_class: str, category_id: int, group_name_raw: str) -> dict | None:
    """Pack count for an Elite Trainer Box case: the packs in one of its ETBs (found with the
    same per-set rules as a single ETB) times ETB_PER_CASE. None for anything else; a case
    with a hand-entered count by product id never gets here."""
    name = _sealed_name(name_raw)
    if "elite trainer box" not in name or not re.search(r"\bcase\b", name):
        return None
    single_name = re.sub(r"\s*\bcase\b", "", name_raw, flags=re.IGNORECASE)
    single = _find_pack_count_override_by_name(single_name)
    per_box = single.get("pack_count") if single else _infer_pack_count(single_name, product_class, category_id, group_name_raw)
    if not per_box:
        return None
    pokemon_center = "pokemon center" in name
    return {
        "pack_count": ETB_PER_CASE["pokemon_center" if pokemon_center else "retail"] * per_box,
        "product_type": "Pokemon Center ETB Case" if pokemon_center else "Elite Trainer Box Case",
    }


def _find_pack_count_override_by_name(name_raw: str) -> dict | None:
    lower = _sealed_name(name_raw)
    for override in _SEALED_PACK_COUNT_OVERRIDES_BY_NAME:
        tokens = [_sealed_name(token) for token in override.get("match", [])]
        if tokens and all(token in lower for token in tokens):
            return override
    return None


def _normalize_match_text(value: str) -> str:
    text = re.sub(r"[^a-z0-9]+", " ", (value or "").lower()).strip()
    return re.sub(r"\s+", " ", text)




def _jp_pricing_profile(name_raw: str, group_name_raw: str) -> tuple[int, float]:
    """Return JP box pack-count and per-pack MSRP for sealed heuristics.

    Expected output:
    - element 0: how many sealed packs are in the box
    - element 1: MSRP in JPY for each sealed pack in that format

    Notes:
    - `Black Bolt Deluxe` / `White Flare Deluxe` are treated as 4 deluxe packs
      per box. Because each deluxe pack is 35 cards versus the regular 7-card
      pack, we model one deluxe pack as five regular packs for MSRP purposes.
    """
    haystack = _normalize_match_text(f"{name_raw} {group_name_raw}")
    if any(_normalize_match_text(key) in haystack for key in _JP_DELUXE_SET_KEYS):
        return 4, 1450.0
    for key, (packs, yen_per_pack) in _JP_SPECIAL_BOX_SIZES.items():
        if _normalize_match_text(key) in haystack:
            return packs, yen_per_pack
    if any(_normalize_match_text(key) in haystack for key in _JP_TWENTY_PACK_SET_KEYS):
        return 20, 290.0
    if "high class" in haystack:
        return 10, 550.0
    if any(_normalize_match_text(key) in haystack for key in _JP_HIGH_CLASS_SET_KEYS):
        return 10, 550.0
    return 30, 180.0


def _pack_mix_text(packs: list[dict]) -> str:
    if not packs:
        return ""
    return ", ".join(
        f"{int(pack.get('count', 0))}x {str(pack.get('set') or 'Unknown Set')}"
        for pack in packs
        if int(pack.get("count", 0)) > 0
    )


def _looks_like_individual_card(name_raw: str, rarity: str | None, number: str | None) -> bool:
    name = (name_raw or "").lower()
    number_text = (number or "").strip()
    rarity_text = (rarity or "").strip()
    # Card-like numbering signatures.
    if re.search(r"\b\d{1,3}\s*/\s*\d{1,3}\b", name):
        return True
    if re.search(r"\bgg\d{1,3}\b", name) or re.search(r"\btg\d{1,3}\b", name):
        return True
    # Metadata fields present on cards should usually be absent on sealed products.
    if number_text:
        return True
    if rarity_text:
        return True
    return False


def _sealed_name(name_raw: str) -> str:
    """Lower-cased product name for the sealed rules and the hand-entered overrides, with
    spelling variants unified: "Ultra-Premium" = "Ultra Premium", and TCGplayer's curly
    apostrophe (Rocket’s) = a straight one."""
    return (
        (name_raw or "").lower()
        .replace("\u2019", "'").replace("\u2018", "'")
        .replace("ultra-premium", "ultra premium").replace("super-premium", "super premium")
    )


WORD_NUMBERS = {"two": 2, "three": 3, "four": 4, "five": 5, "six": 6}


def _is_build_battle_display(name: str) -> bool:
    """"<Set> Build & Battle Box Display" or "<Set> Build & Battle Display" (lower-cased name)."""
    return bool(re.search(r"build (&|and) battle (box )?display", name))


def _is_sleeved_booster_case(name: str) -> bool:
    """"<Set> Sleeved Booster Case" or "<Set> Sleeved Booster Pack Case" (name already lower-cased)."""
    return "sleeved booster" in name and bool(re.search(r"\bcase\b", name))


def _sealed_pack_note(name_raw: str) -> str | None:
    """A short note about what a sealed product's pack count leaves out, shown on hover."""
    name = _sealed_name(name_raw)
    if "first partner illustration collection" in name:
        return "Also includes a 3-card First Partner promo pack, which isn't counted in the packs or the price per pack."
    return None


def _pack_number(value: float) -> float | int:
    """A pack count as a whole number when it is one (2.0 -> 2), else kept as 2.5."""
    return int(value) if float(value).is_integer() else round(float(value), 1)


def _infer_pack_count(
    name_raw: str,
    product_class: str,
    category_id: int | None = None,
    group_name_raw: str = "",
) -> float | None:
    """Booster packs inside a sealed product, guessed from its name (None if unknown).

    Usually a whole number; a product with a short promo pack can count it as half a pack.
    """
    name = _sealed_name(name_raw)
    multiplier = _parse_bundle_multiplier(name)
    is_japanese_market = int(category_id or 0) == 85
    jp_packs_per_box, _ = _jp_pricing_profile(name_raw, group_name_raw) if is_japanese_market else (36, 0.0)

    if _is_trick_or_trade_product(name_raw):
        return 35 * multiplier

    if _is_sleeved_booster_case(name):
        # Every sleeved booster case holds 144 single sleeved packs (owner, 2026-10-13).
        return 144 * multiplier
    if "ultra premium collection case" in name:
        # Ultra Premium Collection cases hold 4 UPCs (owner, 2026-10-13).
        return 16 * 4 * multiplier
    if "booster box case" in name or ("booster box" in name and "case" in name):
        # 6 booster boxes of 36 packs (owner-confirmed 2026-10-13 for English sets).
        packs_per_box = jp_packs_per_box if is_japanese_market else 36
        return packs_per_box * 6 * multiplier
    if "half booster box" in name:
        return 18 * multiplier
    if "elite trainer box case" in name:
        return 9 * 10 * multiplier
    if "build & battle stadium" in name or "build and battle stadium" in name:
        return 12 * multiplier
    if "pokemon center elite trainer box" in name:
        return 11 * multiplier
    if "elite trainer box" in name or " etb" in name or name.startswith("etb "):
        return 9 * multiplier
    if "booster box" in name:
        packs_per_box = jp_packs_per_box if is_japanese_market else 36
        return packs_per_box * multiplier
    if "ultra premium collection" in name:
        return 16 * multiplier
    if "booster bundle display" in name and not re.search(r"\bcase\b", name):
        # A booster bundle display holds 10 bundles of 6 packs (owner, 2026-10-13: 151,
        # Ascended Heroes, Prismatic Evolutions, White Flare, Black Bolt).
        return 10 * 6 * multiplier
    blister_case = re.search(r"(\d+)\s*-?\s*pack\s*blister", name)
    if blister_case and re.search(r"\bcase\b", name):
        # A blister case holds 24 blisters (owner, 2026-10-13: 3-pack cases 72 packs,
        # Prismatic Evolutions 2-pack case 48).
        return 24 * max(1, int(blister_case.group(1))) * multiplier
    if "booster bundle" in name and "case" in name:
        # A booster bundle case holds 25 bundles of 6 packs (owner, 2026-10-13). Sets packed
        # differently (151's 60-bundle master case, Paldean Fates, Crown Zenith) are entered
        # by product id in _SEALED_PACK_COUNT_OVERRIDES_BY_PRODUCT_ID.
        return 25 * 6 * multiplier
    if "booster bundle" in name:
        return 6 * multiplier
    if _is_build_battle_display(name):
        # A display holds 10 Build & Battle Boxes of 4 packs (owner, 2026-10-13: Destined Rivals).
        return 10 * 4 * multiplier
    if "build & battle box" in name or "build and battle box" in name:
        return 4 * multiplier

    # Avoid treating set numbers like "151 Mini Tin" as tin-counts.
    # Count mini tins only when quantity is explicit as a pack/bundle/set indicator.
    mini_tin_count = re.search(r"\bmini\s*tins?\s*(\d{1,2})\s*[- ]?pack\b", name)
    if mini_tin_count:
        return max(1, int(mini_tin_count.group(1))) * 2 * multiplier
    mini_tin_count = re.search(r"\b(\d{1,2})\s*mini\s*tins?\s*(?:pack|bundle|set)?\b", name)
    if mini_tin_count and any(token in name for token in ("pack", "bundle", "set of", "set")):
        return max(1, int(mini_tin_count.group(1))) * 2 * multiplier
    if re.search(r"\bmini\s*tin[s]?\b", name):
        return 2 * multiplier

    pack_blister = re.search(r"(\d+)\s*-?\s*pack\s*blister", name)  # "3 pack" or "3-Pack"
    if pack_blister:
        return max(1, int(pack_blister.group(1))) * multiplier
    worded_blister = re.search(r"\b(two|three|four|five|six)\s*-?\s*pack\s*blister", name)  # "Three Pack Blister"
    if worded_blister:
        return WORD_NUMBERS[worded_blister.group(1)] * multiplier
    if "checklane blister" in name:
        return 1 * multiplier
    if "single pack blister" in name:
        return 1 * multiplier
    if "sleeved booster pack" in name:
        return 1 * multiplier
    if "booster pack" in name:
        return 1 * multiplier

    if re.search(r"\bstacking\s*tin[s]?\b", name):
        return 3 * multiplier
    if re.search(r"\bpoke\s*ball\s*tin[s]?\b", name) or re.search(r"\bpokeball\s*tin[s]?\b", name):
        return 3 * multiplier
    if re.search(r"\btin[s]?\b", name):
        return 4 * multiplier
    # A case of collections: how many collections it holds isn't in the name, so the pack
    # count is unknown. Add the product to _SEALED_PACK_COUNT_OVERRIDES_BY_PRODUCT_ID when known.
    if "collection case" in name:
        return None
    # Smaller collections with a known pack count, before the generic "collection" guess.
    if "knock out collection" in name:
        return 2 * multiplier
    if "tech sticker collection" in name:
        # 3 booster packs (owner, 2026-10-13: Ascended Heroes); "Set of 3" multiplies it.
        return 3 * multiplier
    if "first partner illustration collection" in name:
        # Two booster packs; its 3-card First Partner promo pack isn't counted (see _sealed_pack_note).
        return 2 * multiplier
    if "collection" in name or "figure collection" in name:
        return 5 * multiplier

    if product_class == "sealed_booster_box":
        packs_per_box = jp_packs_per_box if is_japanese_market else 36
        return packs_per_box * multiplier
    if product_class == "sealed_booster_pack":
        return 1 * multiplier

    return None


def _infer_retail_per_pack(name_raw: str, product_class: str, product_type: str | None = None) -> float:
    """Estimated US retail price per pack (USD) for a sealed product, guessed from its name and type.

    Used to compare a sealed product's market price with what its packs cost at retail. 0.0
    means "no meaningful retail price" (Trick or Trade bags, mini-pack bundles and anything
    not recognised), and callers then skip the retail comparison.
    """
    name = _sealed_name(name_raw)
    normalized_type = str(product_type or "").lower()

    if _is_trick_or_trade_product(name_raw):
        return 0.0

    if normalized_type == "mini pack bundle":
        return 0.0
    if "sleeved booster" in name:
        return 4.99
    if "booster box" in name:
        return 4.49
    if "booster bundle" in name:
        return 4.49
    if "ultra premium collection" in name:
        return 6.25
    if "single pack blister" in name:
        return 4.99
    if re.search(r"\b\d+\s*-?\s*pack\s*blister\b", name):
        return 4.99
    if "mini tin" in name:
        return 5.00
    if "pokemon center elite trainer box" in name:
        return 5.45
    if "elite trainer box" in name or " etb" in name or name.startswith("etb "):
        return 5.55
    if "tin" in name:
        return 6.25
    if "collection" in name:
        return 6.00

    if product_class == "sealed_booster_box":
        return 4.49
    if product_class == "sealed_booster_pack":
        return 4.99
    if product_class == "sealed_deck":
        return 0.0
    return 5.00


def _infer_product_type(name_raw: str, product_class: str) -> str:
    """The sealed product type ("Booster Box", "Elite Trainer Box", ...) guessed from its name.

    Order matters: more specific names are checked first ("booster box case" before
    "booster box"). Falls back to "Sealed Product" when nothing matches.
    """
    name = _sealed_name(name_raw)
    if "ultra premium collection" in name:
        return "Ultra Premium Collection"
    if "booster box case" in name or ("booster box" in name and "case" in name):
        return "Booster Box Case"
    if "half booster box" in name:
        return "Half Booster Box"
    if "booster box" in name:
        return "Booster Box"
    if _is_sleeved_booster_case(name):
        return "Sleeved Booster Case"
    if _is_build_battle_display(name):
        return "Build & Battle Display"
    if "build & battle box" in name or "build and battle box" in name:
        return "Build & Battle Box"
    if "booster bundle display" in name and not re.search(r"\bcase\b", name):
        return "Booster Bundle Display"
    if re.search(r"\d+\s*-?\s*pack\s*blister", name) and re.search(r"\bcase\b", name):
        return "Pack Blister Case"
    if "elite trainer box" in name and re.search(r"\bcase\b", name):
        return "Pokemon Center ETB Case" if "pokemon center" in name else "Elite Trainer Box Case"
    if "pokemon center elite trainer box" in name:
        return "Pokemon Center ETB"
    if "elite trainer box" in name or " etb" in name or name.startswith("etb "):
        return "Elite Trainer Box"
    if "booster bundle" in name and "case" in name:
        return "Booster Bundle Case"
    if "booster bundle" in name:
        return "Booster Bundle"
    if re.search(r"\bmini\s*tin[s]?\b", name):
        return "Mini Tin"
    if "checklane blister" in name:
        return "Pack Blister"
    if re.search(r"\bstacking\s*tin[s]?\b", name) or re.search(r"\bpoke\s*ball\s*tin[s]?\b", name) or re.search(r"\bpokeball\s*tin[s]?\b", name):
        return "Tin"
    if re.search(r"\btin[s]?\b", name):
        return "Tin"
    if "pack blister" in name:
        return "Pack Blister"
    if "sleeved booster pack" in name:
        return "Sleeved Pack"
    if "booster pack" in name:
        return "Booster Pack"
    if "collection" in name:
        return "Collection Box"
    if product_class == "sealed_booster_box":
        return "Booster Box"
    if product_class == "sealed_booster_pack":
        return "Sealed Product"
    if product_class == "sealed_deck":
        return "Deck"
    if product_class == "mcap":
        return "Premium Collection"
    return "Sealed Product"
