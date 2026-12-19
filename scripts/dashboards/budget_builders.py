"""Budget Builder and Graded Budget Builder: /budget_builder and /graded_budget_builder.

Moved out of api.py unchanged on 2026-12-13 (api.py split, stage 5); api.py registers `router`.
Both builders rank cards by price momentum, then fill the visitor's budget from the top of the
ranking (_select_budget_candidates), with limits per set, per name and per card number.

- Budget Builder: raw cards from the screener snapshot (TCGplayer prices).
- Graded Budget Builder: graded slabs from PriceCharting's daily prices. Every price
  shown links to its PriceCharting page (`pc_url`), the condition of the licence. Each grade
  is scored on its own history: a higher grade is never assumed to be worth more.

Popular Pokemon get a small bonus, and cards shown on recent days rest for a day or two
(BUDGET_ROTATION_PENALTIES; the history is in tracking_store.budget_pick_history).
How the page uses them: docs/desktop_app.md.
"""

import re
from datetime import date

from fastapi import APIRouter, HTTPException

from scripts.common.pricecharting import PRODUCT_URL as PRICECHARTING_PRODUCT_URL
from scripts.dashboards.query_support import (
    _safe_float,
    build_set_basket_filter,
    category_config,
    db_has_table,
    groups_from,
    product_signal_from,
    products_from,
    q,
    screener_snapshot_from,
)
from scripts.dashboards.tracking_store import (
    recent_budget_picks,
    record_budget_picks,
)

router = APIRouter()


# Pokémon collectors chase whatever the market does (owner, 2026-11-05). Budget Builder gives
# their cards POPULAR_POKEMON_BONUS points: a tie-breaker on top of price momentum, which stays
# the main signal (a card whose price keeps moving is one collectors are buying). For scale,
# the top tenth of candidates score about 53 and the median about 31, so the bonus lifts a
# popular card that's already moving, but can't carry one that isn't. Matched as whole words
# in the product name ("Mew" doesn't match "Mewtwo"; both are listed).
POPULAR_POKEMON = (
    "Charizard", "Pikachu", "Umbreon", "Espeon", "Eevee", "Vaporeon", "Jolteon", "Flareon",
    "Leafeon", "Glaceon", "Sylveon", "Gengar", "Mew", "Mewtwo", "Rayquaza", "Lugia", "Ho-Oh",
    "Gardevoir", "Greninja", "Lucario", "Dragonite", "Gyarados", "Snorlax", "Blastoise",
    "Venusaur", "Arceus", "Giratina", "Darkrai", "Tyranitar", "Garchomp", "Mimikyu", "Articuno",
    "Zapdos", "Moltres", "Celebi", "Jirachi", "Latias", "Latios", "Suicune", "Entei", "Raikou",
)


POPULAR_POKEMON_BONUS = 10.0


POPULAR_POKEMON_RE = re.compile(r"\b(" + "|".join(re.escape(name) for name in POPULAR_POKEMON) + r")\b", re.IGNORECASE)


# Budget Builder rotation (owner, 2026-11-06: "just for fun", so the picks should change day
# to day). Prices move little overnight, so without this the same cards win several days in
# a row. A card the builder showed by default on a recent price date loses this many points,
# by how many days before today's price date it was shown. Scores are tightly packed (on
# 2026-11-05 the $100 picks scored 77-91 and the next 20 cards 67-77), so -25 rests yesterday's
# picks for a day and strong cards come back after a day or two. Only default views are
# recorded (not Keep or "New picks"), and only earlier dates count, so a day's picks stay the
# same all day. History lives in tracking_store.budget_pick_history.
BUDGET_ROTATION_PENALTIES = {1: 25.0, 2: 15.0, 3: 8.0}


DEFAULT_BUDGET_RARITY_FILTERS = [
    "illustration_rare",
    "special_illustration_rare",
    "ultra_rare",
    "hyper_rare",
    "secret_rare",
]


BUDGET_RARITY_FILTER_OPTIONS = [
    {"key": "illustration_rare", "label": "Illustration Rare", "short_label": "IR"},
    {"key": "special_illustration_rare", "label": "Special Illustration Rare", "short_label": "SIR"},
    {"key": "ultra_rare", "label": "Ultra Rare", "short_label": "UR"},
    {"key": "hyper_rare", "label": "Hyper Rare", "short_label": "HR"},
    {"key": "secret_rare", "label": "Secret Rare", "short_label": "SR"},
    {"key": "double_rare", "label": "Double Rare", "short_label": "DR"},
    {"key": "holo_rare", "label": "Holo Rare", "short_label": "Holo"},
    {"key": "promo", "label": "Promo", "short_label": "Promo"},
]


# ---------- Graded Budget Builder (2026-11-05; out of beta 2026-12-19) ----------
# Budget Builder for graded slabs, from PriceCharting's daily prices (history since 2026-10-09).
# Each grade is scored on its own price history: a grade is never assumed to be worth more
# than the one below it (PSA 1s often sell above mid grades). Every price shown must link to
# its PriceCharting page (`pc_url`), the condition of the licence.
GRADED_GRADES = {
    # grade -> (pricecharting_prices column, label). PriceCharting's 8 and 9 are any grader;
    # its 10 here is PSA 10 (BGS/CGC/SGC 10s have their own columns, left out for now).
    "10": ("psa10", "PSA 10"),
    "9": ("grade9", "Grade 9"),
    "8": ("grade8", "Grade 8"),
}


GRADED_GRADE_CHOICES = {"10": ["10"], "9-10": ["9", "10"], "8-10": ["8", "9", "10"]}


GRADED_TREND_DAYS = 30  # change and average window; shorter while the history is younger


def _is_popular_pokemon(name: str | None) -> bool:
    return bool(POPULAR_POKEMON_RE.search(str(name or "")))


def _row_dicts(columns: list[str], rows: list[tuple]) -> list[dict]:
    return [dict(zip(columns, row)) for row in rows]


def _budget_filter_keys(raw_filters: str | None) -> list[str]:
    allowed = {item["key"] for item in BUDGET_RARITY_FILTER_OPTIONS}
    parsed: list[str] = []
    for value in str(raw_filters or "").split(","):
        key = value.strip().lower()
        if key and key in allowed and key not in parsed:
            parsed.append(key)
    return parsed or list(DEFAULT_BUDGET_RARITY_FILTERS)


def _budget_exclude_keys(raw_keys: str | None) -> set[tuple[int, str]]:
    parsed: set[tuple[int, str]] = set()
    for raw_key in str(raw_keys or "").split(","):
        product_part, _, subtype_part = raw_key.partition("||")
        try:
            product_id = int(product_part)
        except (TypeError, ValueError):
            continue
        parsed.add((product_id, subtype_part))
    return parsed


def _safe_int(value, default: int = 0) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return default
    return number


def _truthy_flag(value) -> bool:
    if value in (None, "", 0, "0", False):
        return False
    return True


def _budget_name_root(name: str | None) -> str:
    text = re.sub(r"\s*\([^)]*\)", "", str(name or "")).strip().lower()
    return re.sub(r"\s+", " ", text)


def _budget_candidate_score(row: dict, budget: float) -> float:
    """Rank a Budget Builder candidate: rewards recent gains, acceleration, trend strength
    and active trading, each capped so one extreme number can't dominate, plus a small bonus
    for popular Pokémon (POPULAR_POKEMON)."""
    price = max(_safe_float(row.get("latest_price")), 0.0)
    roc_7d = _safe_float(row.get("roc_7d_pct"))
    roc_30d = _safe_float(row.get("roc_30d_pct"))
    accel = _safe_float(row.get("acceleration_7d_vs_30d"))
    trend = _safe_float(row.get("trend_score"))
    price_vs_sma30 = _safe_float(row.get("price_vs_sma30_pct"))
    recent_distinct_7d = _safe_float(row.get("recent_distinct_prices_7d"))
    recent_distinct_30d = _safe_float(row.get("recent_distinct_prices_30d"))
    ratio_to_budget = (price / budget) if budget > 0 else 1.0

    score = 0.0
    score += min(max(roc_7d, -6.0), 18.0) * 1.6
    score += min(max(roc_30d, -10.0), 22.0) * 0.75
    score += min(max(accel, -8.0), 16.0) * 1.1
    score += min(trend, 120.0) * 0.22
    score += min(recent_distinct_7d, 8.0) * 2.5
    score += min(recent_distinct_30d, 16.0) * 0.8

    if _truthy_flag(row.get("under_the_radar_default_flag")):
        score += 16.0
    if _truthy_flag(row.get("early_uptrends_default_flag")):
        score += 12.0
    # No bonus for Pullbacks (good_buys) since 2026-12-05: in a backtest, cards on it kept
    # falling more often than a random card, so it is now a warning list, not a buy signal.
    if _is_popular_pokemon(row.get("productName")):
        score += POPULAR_POKEMON_BONUS

    score -= abs(price_vs_sma30 - 4.0) * 0.5

    if ratio_to_budget <= 0.08:
        score -= 6.0
    elif ratio_to_budget <= 0.32:
        score += 8.0
    elif ratio_to_budget <= 0.48:
        score += 4.0
    elif ratio_to_budget > 0.72:
        score -= 14.0

    if roc_7d > 18.0:
        score -= (roc_7d - 18.0) * 1.2
    if roc_30d > 30.0:
        score -= (roc_30d - 30.0) * 0.8
    if price_vs_sma30 > 16.0:
        score -= (price_vs_sma30 - 16.0) * 0.9

    return round(score, 3)


def _budget_rotation(builder: str, category_id: int, price_date: str | None) -> dict[str, float]:
    """Rotation penalty per card key ("productId||subTypeName") for today's price date.

    Reads the picks shown on the few price dates before price_date and returns the penalty
    from BUDGET_ROTATION_PENALTIES for each. Never breaks the builder: if the history can't be
    read, nobody is penalised.
    """
    if not price_date:
        return {}
    try:
        today = date.fromisoformat(str(price_date)[:10])
        recent = recent_budget_picks(builder, category_id, today.isoformat(), max(BUDGET_ROTATION_PENALTIES))
    except Exception as exc:  # a broken history must not take the page down
        print(f"budget rotation: could not read pick history: {exc!r}")
        return {}
    penalties: dict[str, float] = {}
    for key, last in recent.items():
        days_ago = (today - date.fromisoformat(last)).days
        if days_ago in BUDGET_ROTATION_PENALTIES:
            penalties[key] = BUDGET_ROTATION_PENALTIES[days_ago]
    return penalties


def _remember_budget_picks(builder: str, category_id: int, price_date: str | None, keys: list[str]) -> None:
    """Record a default view's picks for rotation; a failure is logged, never raised."""
    try:
        record_budget_picks(builder, category_id, str(price_date or "")[:10], keys)
    except Exception as exc:
        print(f"budget rotation: could not record picks: {exc!r}")


def _budget_candidate_reasons(row: dict) -> list[str]:
    """Short labels saying why the Budget Builder picked a card ("popular pokemon", "under the radar", ...).

    Shown under each pick in the apps (PICK_REASONS there turns them into sentences). The
    labels mirror the bonuses in _budget_candidate_score, so a new bonus needs a label here.
    """
    reasons: list[str] = []
    if _is_popular_pokemon(row.get("productName")):
        reasons.append("popular pokemon")
    if _truthy_flag(row.get("under_the_radar_default_flag")):
        reasons.append("under the radar")
    if _truthy_flag(row.get("early_uptrends_default_flag")):
        reasons.append("early uptrend")

    roc_7d = _safe_float(row.get("roc_7d_pct"))
    recent_distinct_30d = _safe_int(row.get("recent_distinct_prices_30d"))
    price_vs_sma30 = _safe_float(row.get("price_vs_sma30_pct"))
    if roc_7d > 0:
        reasons.append(f"+{roc_7d:.1f}% 7d")
    if recent_distinct_30d >= 8:
        reasons.append("active movement")
    if 0.0 <= price_vs_sma30 <= 10.0:
        reasons.append("near 30d trend")
    return reasons[:4]


def _select_budget_candidates(
    candidates: list[dict],
    budget: float,
    limit: int,
    max_per_set: int,
    allow_duplicates: bool = False,
    kept: list[dict] | None = None,
) -> list[dict]:
    """Walk the ranked candidates and keep each one that still fits the money left.

    Three passes: first only cards up to 45% of the budget, then 65%, then any price, so a
    single expensive card can't take the whole budget before cheaper strong picks are in.
    Also enforces max_per_set and, unless allow_duplicates, one card per Pokémon name.
    `kept` cards (the visitor pressed Keep) go in first whatever they cost: their prices come
    off the budget and they count toward the per-set, per-name and card-number limits.
    """
    if budget <= 0:
        return []

    group_counts: dict[int, int] = {}
    name_counts: dict[str, int] = {}
    selected: list[dict] = []
    remaining = budget
    for card in kept or []:
        selected.append(card)
        remaining = round(max(remaining - _safe_float(card.get("latest_price")), 0.0), 2)
        group_id = _safe_int(card.get("groupId"))
        group_counts[group_id] = group_counts.get(group_id, 0) + 1
        name_root = _budget_name_root(card.get("productName"))
        if name_root:
            name_counts[name_root] = name_counts.get(name_root, 0) + 1
    passes = [
        {"max_ratio": 0.45},
        {"max_ratio": 0.65},
        {"max_ratio": 1.00},
    ]

    for pass_config in passes:
        for candidate in candidates:
            if len(selected) >= limit:
                return selected

            key = (candidate.get("productId"), candidate.get("subTypeName") or "")
            if any((item.get("productId"), item.get("subTypeName") or "") == key for item in selected):
                continue

            price = _safe_float(candidate.get("latest_price"))
            group_id = _safe_int(candidate.get("groupId"))
            name_root = _budget_name_root(candidate.get("productName"))
            if price <= 0 or price > remaining or price > budget * pass_config["max_ratio"]:
                continue
            if group_counts.get(group_id, 0) >= max_per_set:
                continue
            if not allow_duplicates and name_counts.get(name_root, 0) >= 1:
                continue

            selected.append(candidate)
            remaining = round(remaining - price, 2)
            group_counts[group_id] = group_counts.get(group_id, 0) + 1
            if name_root:
                name_counts[name_root] = name_counts.get(name_root, 0) + 1

    return selected


@router.get("/budget_builder")
def budget_builder_recommendations(
    budget: float = 150.0,
    min_price: float = 5.0,
    max_price: float | None = None,
    limit: int = 12,
    max_per_set: int = 2,
    rarities: str | None = None,
    exclude_keys: str | None = None,
    keep_keys: str | None = None,
    allow_duplicates: bool = False,
    category_id: int = 3,
):
    """Pick actively traded cards that together fit `budget`, at most `max_per_set` per set.

    Candidates: cards (not sealed) between min_price and max_price, in the chosen rarities
    (default IR and up), that are trading actively (see the readings filter in the query).
    Each gets a score from trend and recent movement, plus short "why" reasons, and
    _select_budget_candidates fills the budget from the top of that ranking. limit=0
    fills the budget with as many as fit; exclude_keys ("productId||subType,...") swaps
    out cards the visitor already owns, or has already been shown when they ask for new picks.
    keep_keys (same format) are cards the visitor pressed Keep on: they stay in the result
    (marked "kept") and the rest of the budget is filled around them. They're looked up by key,
    so a kept card stays even if it no longer passes the price, rarity or activity filters.
    """
    budget = max(5.0, min(float(budget), 5000.0))
    min_price = max(0.5, min(float(min_price), budget))
    if max_price is not None:
        max_price = max(min_price, min(float(max_price), budget))
    limit = 500 if int(limit) <= 0 else max(1, min(int(limit), 500))
    max_per_set = max(1, min(int(max_per_set), 4))
    category = category_config(category_id)
    rarity_filters = _budget_filter_keys(rarities)
    excluded_keys = _budget_exclude_keys(exclude_keys)
    keep_key_set = _budget_exclude_keys(keep_keys)
    rarity_clause = build_set_basket_filter(rarity_filters, "s.rarity", "s.subTypeName", "s.productName")

    use_snapshot = True
    try:
        source = screener_snapshot_from(category.category_id)
        snapshot_fields = """
          COALESCE(s.good_buys_default_flag, 0) AS good_buys_default_flag,
          COALESCE(s.early_uptrends_default_flag, 0) AS early_uptrends_default_flag,
          COALESCE(s.under_the_radar_default_flag, 0) AS under_the_radar_default_flag,
        """
    except HTTPException:
        use_snapshot = False
        source = product_signal_from(category.category_id)
        snapshot_fields = """
          0 AS good_buys_default_flag,
          0 AS early_uptrends_default_flag,
          0 AS under_the_radar_default_flag,
        """

    columns_sql = f"""
      s.latest_date,
      s.groupId,
      s.groupName,
      s.productId,
      s.productName,
      s.imageUrl,
      s.rarity,
      s.number,
      s.productClass,
      s.productKind,
      s.subTypeName,
      s.latest_price,
      s.roc_7d_pct,
      s.roc_30d_pct,
      s.roc_90d_pct,
      s.price_vs_sma30_pct,
      s.price_vs_sma90_pct,
      s.acceleration_7d_vs_30d,
      s.trend_score,
      s.recent_observations_7d,
      s.recent_distinct_prices_7d,
      s.recent_distinct_prices_30d,
      s.last_change_date,
      {snapshot_fields}
      COALESCE(s.breakout_90d_flag, 0) AS breakout_90d_flag
    """
    sql = f"""
    SELECT {columns_sql}
    FROM {source} s
    WHERE s.categoryId = {category.category_id}
      AND s.latest_date = (SELECT MAX(latest_date) FROM {source})
      AND COALESCE(s.productKind, '') = 'card'
      AND COALESCE(s.latest_price, 0) >= {min_price}
      AND COALESCE(s.latest_price, 0) <= {max_price if max_price is not None else budget}
      -- Four readings in the last week, or every reading there is when the feed has had fewer
      -- days than that (e.g. right after a data gap), so the builder never goes blank.
      AND COALESCE(s.recent_observations_7d, 0) >= LEAST(4, (
        SELECT COALESCE(MAX(recent_observations_7d), 1) FROM {source}
        WHERE categoryId = {category.category_id} AND latest_date = (SELECT MAX(latest_date) FROM {source})
      ))
      AND COALESCE(s.recent_distinct_prices_30d, 0) >= 3
      AND {rarity_clause}
    ORDER BY
      COALESCE(s.trend_score, 0) DESC,
      COALESCE(s.roc_7d_pct, 0) DESC,
      COALESCE(s.recent_distinct_prices_30d, 0) DESC,
      COALESCE(s.latest_price, 0) DESC
    LIMIT 500
    """
    columns, rows = q(sql)
    candidates = _row_dicts(columns, rows)

    def card_key(item: dict) -> tuple[int, str]:
        return (_safe_int(item.get("productId")), str(item.get("subTypeName") or ""))

    kept: list[dict] = []
    if keep_key_set:
        product_ids = ", ".join(str(product_id) for product_id, _ in sorted(keep_key_set))
        kept_columns, kept_rows = q(f"""
        SELECT {columns_sql}
        FROM {source} s
        WHERE s.categoryId = {category.category_id}
          AND s.latest_date = (SELECT MAX(latest_date) FROM {source})
          AND s.productId IN ({product_ids})
        """)
        kept = [item for item in _row_dicts(kept_columns, kept_rows) if card_key(item) in keep_key_set]
        kept.sort(key=lambda item: -_safe_float(item.get("latest_price")))
    skip = excluded_keys | keep_key_set
    if skip:
        candidates = [item for item in candidates if card_key(item) not in skip]
    for candidate in [*kept, *candidates]:
        candidate["score"] = _budget_candidate_score(candidate, budget)
        candidate["reasons"] = _budget_candidate_reasons(candidate)
    # Rest cards shown on recent days (BUDGET_ROTATION_PENALTIES); kept cards are never touched.
    price_date = next((item.get("latest_date") for item in candidates if item.get("latest_date")), None)
    rotation = _budget_rotation("raw", category.category_id, str(price_date)[:10] if price_date else None)
    for candidate in candidates:
        penalty = rotation.get(f"{_safe_int(candidate.get('productId'))}||{candidate.get('subTypeName') or ''}")
        if penalty:
            candidate["score"] -= penalty
            candidate["reasons"].append("picked recently")

    candidates.sort(
        key=lambda item: (
            -_safe_float(item.get("score")),
            -_safe_float(item.get("trend_score")),
            -_safe_float(item.get("roc_7d_pct")),
            _safe_float(item.get("latest_price")),
        )
    )
    selected = _select_budget_candidates(
        candidates,
        budget=budget,
        limit=limit,
        max_per_set=max_per_set,
        allow_duplicates=allow_duplicates,
        kept=kept,
    )
    kept_ids = {id(item) for item in kept}

    items: list[dict] = []
    spent = 0.0
    for row in selected:
        price = round(_safe_float(row.get("latest_price")), 2)
        spent += price
        items.append(
            {
                "latest_date": row.get("latest_date"),
                "groupId": row.get("groupId"),
                "groupName": row.get("groupName"),
                "productId": row.get("productId"),
                "productName": row.get("productName"),
                "imageUrl": row.get("imageUrl"),
                "rarity": row.get("rarity"),
                "number": row.get("number"),
                "subTypeName": row.get("subTypeName"),
                "latest_price": price,
                "roc_7d_pct": round(_safe_float(row.get("roc_7d_pct")), 2),
                "roc_30d_pct": round(_safe_float(row.get("roc_30d_pct")), 2),
                "roc_90d_pct": round(_safe_float(row.get("roc_90d_pct")), 2),
                "price_vs_sma30_pct": round(_safe_float(row.get("price_vs_sma30_pct")), 2),
                "price_vs_sma90_pct": round(_safe_float(row.get("price_vs_sma90_pct")), 2),
                "acceleration_7d_vs_30d": round(_safe_float(row.get("acceleration_7d_vs_30d")), 2),
                "trend_score": round(_safe_float(row.get("trend_score")), 2),
                "recent_distinct_prices_30d": _safe_int(row.get("recent_distinct_prices_30d")),
                "score": round(_safe_float(row.get("score")), 2),
                "reasons": row.get("reasons") or [],
                "budget_share_pct": round((price / budget) * 100.0, 2) if budget > 0 else None,
                "kept": id(row) in kept_ids,
            }
        )

    spent = round(spent, 2)
    remaining = round(max(budget - spent, 0.0), 2)
    if not excluded_keys and not keep_key_set and items:
        _remember_budget_picks("raw", category.category_id, items[0]["latest_date"],
                               [f"{item['productId']}||{item['subTypeName']}" for item in items])
    return {
        "budget": budget,
        "min_price": min_price,
        "max_price": max_price,
        "spent": spent,
        "remaining": remaining,
        "count": len(items),
        "set_count": len({item["groupId"] for item in items}),
        "latest_date": items[0]["latest_date"] if items else None,
        "category_id": category.category_id,
        "category": category.label,
        "rarities": rarity_filters,
        "exclude_keys": [f"{product_id}||{subtype}" for product_id, subtype in sorted(excluded_keys)],
        "keep_keys": [f"{product_id}||{subtype}" for product_id, subtype in sorted(keep_key_set)],
        "kept_count": len(kept),
        "max_per_set": max_per_set,
        "allow_duplicates": allow_duplicates,
        "used_screener_snapshot": use_snapshot,
        "available_rarity_filters": BUDGET_RARITY_FILTER_OPTIONS,
        "rotated_out": len(rotation),
        "items": items,
    }


def _graded_keys(raw_keys: str | None) -> set[tuple[int, str, str]]:
    """'productId||subType||grade,...' -> {(productId, subType, grade)}."""
    parsed: set[tuple[int, str, str]] = set()
    for raw_key in str(raw_keys or "").split(","):
        parts = raw_key.split("||")
        if len(parts) != 3 or parts[2] not in GRADED_GRADES:
            continue
        try:
            parsed.add((int(parts[0]), parts[1], parts[2]))
        except ValueError:
            continue
    return parsed


def _graded_candidate_score(row: dict, budget: float) -> float:
    """Rank a graded pick like Budget Builder does: recent gains, a steady trend over the
    window, how often the graded price changes and how much the card sells (PriceCharting's
    sales volume, all grades together), each capped; overheated moves and a poor fit to the
    budget cost points. Popular Pokémon get the same bonus as raw picks."""
    price = max(_safe_float(row.get("latest_price")), 0.0)
    roc_7d = _safe_float(row.get("roc_7d_pct"))
    roc_window = _safe_float(row.get("roc_window_pct"))
    vs_avg = _safe_float(row.get("price_vs_avg_pct"))
    changes_14d = _safe_float(row.get("price_changes_14d"))
    changes_window = _safe_float(row.get("price_changes_window"))
    volume = _safe_float(row.get("sales_volume"))
    ratio_to_budget = (price / budget) if budget > 0 else 1.0

    score = 0.0
    score += min(max(roc_7d, -6.0), 15.0) * 1.6
    score += min(max(roc_window, -10.0), 22.0) * 0.9
    score += min(changes_14d, 6.0) * 2.0
    score += min(changes_window, 12.0) * 1.0
    score += min(volume / 40.0, 8.0) * 1.5
    if _is_popular_pokemon(row.get("productName")):
        score += POPULAR_POKEMON_BONUS
    score -= abs(vs_avg - 3.0) * 0.5

    if ratio_to_budget <= 0.06:
        score -= 6.0
    elif ratio_to_budget <= 0.32:
        score += 8.0
    elif ratio_to_budget <= 0.48:
        score += 4.0
    elif ratio_to_budget > 0.72:
        score -= 14.0

    if roc_7d > 15.0:
        score -= (roc_7d - 15.0) * 1.2
    if roc_window > 30.0:
        score -= (roc_window - 30.0) * 0.8
    if vs_avg > 15.0:
        score -= (vs_avg - 15.0) * 0.9
    return round(score, 3)


def _graded_candidate_reasons(row: dict) -> list[str]:
    reasons: list[str] = []
    if _is_popular_pokemon(row.get("productName")):
        reasons.append("popular pokemon")
    if _safe_float(row.get("roc_7d_pct")) > 0 and _safe_float(row.get("roc_window_pct")) > 0:
        reasons.append("steady climb")
    if _safe_float(row.get("sales_volume")) >= 150:
        reasons.append("sells often")
    if 0.0 <= _safe_float(row.get("price_vs_avg_pct")) <= 8.0:
        reasons.append("near average")
    return reasons[:4]


@router.get("/graded_budget_builder")
def graded_budget_builder(
    budget: float = 250.0,
    grades: str = "10",
    min_price: float = 15.0,
    limit: int = 6,
    max_per_set: int = 2,
    exclude_keys: str | None = None,
    keep_keys: str | None = None,
    allow_duplicates: bool = False,
    category_id: int = 3,
):
    """Graded slabs that together fit `budget`. Same rules and Keep / New picks as
    /budget_builder; keys are "productId||subType||grade". Picks need a price on PriceCharting's
    latest day and at least three different prices in the trend window. A card is picked at
    one grade at most.
    """
    if not db_has_table("pricecharting_prices"):
        return {"available": False, "items": []}
    budget = max(25.0, min(float(budget), 20000.0))
    min_price = max(1.0, min(float(min_price), budget))
    limit = 500 if int(limit) <= 0 else max(1, min(int(limit), 500))
    max_per_set = max(1, min(int(max_per_set), 4))
    grades = grades if grades in GRADED_GRADE_CHOICES else "10"
    category = category_config(category_id)
    excluded = _graded_keys(exclude_keys)
    keep_set = _graded_keys(keep_keys)

    # One row per (card, printing, grade): latest price, the price a week ago and at the start
    # of the window, the window average, and how many different prices it had.
    unions = " UNION ALL ".join(
        f"SELECT snapshot_date AS d, productId, subTypeName, pc_id, sales_volume, '{grade}' AS grade, {GRADED_GRADES[grade][0]} AS price "
        f"FROM pricecharting_prices WHERE {GRADED_GRADES[grade][0]} > 0"
        for grade in GRADED_GRADE_CHOICES["8-10"]
    )
    wanted = ", ".join(f"'{grade}'" for grade in GRADED_GRADE_CHOICES[grades])
    keep_filter = " OR ".join(
        f"(s.productId = {pid} AND s.subTypeName = '{sub.replace(chr(39), chr(39) * 2)}' AND s.grade = '{grade}')"
        for pid, sub, grade in sorted(keep_set)
    ) or "FALSE"
    sql = f"""
    WITH latest AS (SELECT MAX(snapshot_date) AS d, MIN(snapshot_date) AS first_d, COUNT(DISTINCT snapshot_date) AS days FROM pricecharting_prices),
    series AS ({unions}),
    stats AS (
      SELECT productId, subTypeName, grade,
        MAX(d) AS last_d,
        arg_max(price, d) AS latest_price,
        arg_max(pc_id, d) AS pc_id,
        arg_max(sales_volume, d) AS sales_volume,
        arg_max(price, d) FILTER (WHERE d <= (SELECT d FROM latest) - INTERVAL 7 DAY) AS price_7d_ago,
        arg_min(price, d) FILTER (WHERE d >= (SELECT d FROM latest) - INTERVAL {GRADED_TREND_DAYS} DAY) AS window_start_price,
        AVG(price) FILTER (WHERE d >= (SELECT d FROM latest) - INTERVAL {GRADED_TREND_DAYS} DAY) AS window_avg,
        COUNT(DISTINCT price) FILTER (WHERE d >= (SELECT d FROM latest) - INTERVAL 14 DAY) AS price_changes_14d,
        COUNT(DISTINCT price) FILTER (WHERE d >= (SELECT d FROM latest) - INTERVAL {GRADED_TREND_DAYS} DAY) AS price_changes_window
      FROM series
      GROUP BY 1, 2, 3
    )
    SELECT s.productId, s.subTypeName, s.grade, s.latest_price, s.pc_id, s.sales_volume,
      s.price_7d_ago, s.window_start_price, s.window_avg, s.price_changes_14d, s.price_changes_window,
      p.name AS productName, p.imageUrl, p.rarity, p.number, p.groupId, g.name AS groupName,
      CAST((SELECT d FROM latest) AS VARCHAR) AS latest_date,
      CAST((SELECT first_d FROM latest) AS VARCHAR) AS first_date,
      (SELECT days FROM latest) AS history_days,
      ({keep_filter}) AS is_kept
    FROM stats s
    JOIN {products_from(category.category_id)} p ON p.productId = s.productId
    LEFT JOIN {groups_from(category.category_id)} g ON g.groupId = p.groupId
    WHERE s.last_d = (SELECT d FROM latest)
      AND (({keep_filter}) OR (
        s.grade IN ({wanted})
        AND s.latest_price BETWEEN {min_price} AND {budget}
        AND s.price_changes_window >= 3))
    -- Kept cards first, so the pool limit can never drop one.
    ORDER BY is_kept DESC, s.price_changes_window DESC, s.sales_volume DESC NULLS LAST
    LIMIT 3000
    """
    columns, rows = q(sql)
    meta = _row_dicts(columns, rows[:1])[0] if rows else {}
    # Rotation works per card, not per grade: a card picked as a PSA 10 rests at every grade.
    rotation = _budget_rotation("graded", category.category_id, meta.get("latest_date"))
    kept: list[dict] = []
    candidates: list[dict] = []
    for item in _row_dicts(columns, rows):
        price = _safe_float(item.get("latest_price"))
        week_ago = _safe_float(item.get("price_7d_ago"))
        start = _safe_float(item.get("window_start_price"))
        average = _safe_float(item.get("window_avg"))
        item["roc_7d_pct"] = round((price / week_ago - 1) * 100, 2) if week_ago > 0 else 0.0
        item["roc_window_pct"] = round((price / start - 1) * 100, 2) if start > 0 else 0.0
        item["price_vs_avg_pct"] = round((price / average - 1) * 100, 2) if average > 0 else 0.0
        item["score"] = _graded_candidate_score(item, budget)
        item["reasons"] = _graded_candidate_reasons(item)
        key = (_safe_int(item.get("productId")), str(item.get("subTypeName") or ""), str(item.get("grade")))
        item["key"] = "||".join((str(key[0]), key[1], key[2]))
        penalty = rotation.get(f"{key[0]}||{key[1]}")
        if penalty and key not in keep_set:
            item["score"] -= penalty
            item["reasons"].append("picked recently")
        if key in keep_set:
            kept.append(item)
        elif key not in excluded:
            candidates.append(item)
    kept.sort(key=lambda item: -_safe_float(item.get("latest_price")))
    candidates.sort(key=lambda item: (-_safe_float(item.get("score")), _safe_float(item.get("latest_price"))))
    selected = _select_budget_candidates(
        candidates, budget=budget, limit=limit, max_per_set=max_per_set,
        allow_duplicates=allow_duplicates, kept=kept,
    )

    first_date, latest_date = meta.get("first_date"), meta.get("latest_date")
    window_days = GRADED_TREND_DAYS
    if first_date and latest_date:
        window_days = min(GRADED_TREND_DAYS, (date.fromisoformat(latest_date) - date.fromisoformat(first_date)).days)
    kept_ids = {id(item) for item in kept}
    items = []
    for row in selected:
        price = round(_safe_float(row.get("latest_price")), 2)
        items.append({
            "key": row["key"],
            "productId": row.get("productId"),
            "subTypeName": row.get("subTypeName"),
            "productName": row.get("productName"),
            "groupId": row.get("groupId"),
            "groupName": row.get("groupName"),
            "imageUrl": row.get("imageUrl"),
            "rarity": row.get("rarity"),
            "number": row.get("number"),
            "grade": row.get("grade"),
            "grade_label": GRADED_GRADES[row.get("grade")][1],
            "latest_price": price,
            "roc_7d_pct": row["roc_7d_pct"],
            "roc_window_pct": row["roc_window_pct"],
            "price_vs_avg_pct": row["price_vs_avg_pct"],
            "sales_volume": _safe_int(row.get("sales_volume")),
            "price_changes_window": _safe_int(row.get("price_changes_window")),
            "pc_url": PRICECHARTING_PRODUCT_URL.format(id=row.get("pc_id")),
            "score": round(_safe_float(row.get("score")), 2),
            "reasons": row.get("reasons") or [],
            "budget_share_pct": round(price / budget * 100.0, 2),
            "kept": id(row) in kept_ids,
        })
    spent = round(sum(item["latest_price"] for item in items), 2)
    if not excluded and not keep_set and items:
        _remember_budget_picks("graded", category.category_id, latest_date,
                               [f"{item['productId']}||{item['subTypeName']}" for item in items])
    return {
        "available": True,
        "source": "PriceCharting",
        "budget": budget,
        "grades": grades,
        "spent": spent,
        "remaining": round(max(budget - spent, 0.0), 2),
        "count": len(items),
        "set_count": len({item["groupId"] for item in items}),
        "kept_count": len(kept),
        "latest_date": latest_date,
        "first_date": first_date,
        "history_days": _safe_int(meta.get("history_days")),
        "window_days": window_days,
        "category_id": category.category_id,
        "rotated_out": len(rotation),
        "items": items,
    }
