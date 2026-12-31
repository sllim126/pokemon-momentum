"""Market Stats indexes: building them and serving them at /index-overview-data.

Moved out of api.py unchanged on 2026-12-12 (api.py split, stage 4); api.py registers `router`.
Which indexes exist is set in index_config.py; how to add or change one is in
docs/index_overview_maintenance.md. Three kinds, built by _build_index_overview_payload:

- era indexes (sv100, wotc100, ...): level series, holdings, included sets and reshuffles, from
  the parquet price history; cards whose price flip-flops are left out (_unstable_cards_cte);
- market indexes (market_all, ...): equal-weighted over every product priced $2+, from the
  parquet history with the night's odd-sale overrides (cleaned prices);
- graded indexes (graded_psa10, ...): the same method over PriceCharting's graded prices
  (pricecharting_prices), admin only for now.
Lorcana's indexes (category 71, admin-only) are era-style (Lorcana 100, one per release year)
and market-style (Chase, Sealed: narrowed by rarity or product name).

The nightly job (scripts/indicators/build_index_overview_snapshot.py) builds every index and
saves a JSON snapshot per index; the route answers from a 15-minute memory cache, then the
snapshot, and builds live only when neither exists.
"""

import bisect
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import APIRouter, Cookie, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from scripts.common.pricecharting import PRICE_COLUMNS as _PRICECHARTING_PRICE_COLUMNS
from scripts.dashboards.index_config import INDEX_DEFINITIONS, index_keys_for_category
from scripts.dashboards.query_support import (
    EXTRACTED_DIR,
    _safe_float,
    build_generation_case,
    build_metadata_cte,
    category_config,
    db_has_table,
    groups_from,
    prices_from,
    q,
    to_jsonable,
)
from scripts.dashboards.tracking_routes import _is_admin_request, require_admin_user

router = APIRouter()


# pricecharting_prices columns that hold a graded price (the graded indexes pick one).
PRICECHARTING_GRADE_COLUMNS = frozenset(_PRICECHARTING_PRICE_COLUMNS.values()) - {"ungraded"}


# Markets with indexes: English (3), Japanese (85) and Lorcana (71, admin-only: the api.py gate
# answers 404 to anyone else asking for category 71).
INDEX_CATEGORY_IDS = frozenset(int(d.get("category_id") or 3) for d in INDEX_DEFINITIONS.values())


INDEX_OVERVIEW_CACHE_TTL_SECONDS = 15 * 60


_INDEX_OVERVIEW_CACHE: dict[tuple[int, str], tuple[datetime, dict]] = {}


INDEX_OVERVIEW_SNAPSHOT_SUFFIX = "index_overview_snapshot.json"


# Cards whose TCGplayer market price flip-flops are left out of the indexes (owner, 2026-11-05).
# Base Set Charizard 1st Edition jumped between ~$400 and exactly $10,000 27 times in a year,
# which made WOTC 100 move 25-38% in a day on 56 days. A "flip" is a day-to-day move of
# UNSTABLE_FLIP_RATIO or more either way; UNSTABLE_MIN_FLIPS in the last UNSTABLE_WINDOW_DAYS
# leaves the card out of the whole index history. Rechecked every night, so a card returns
# once its price settles. Tested 2026-11-05: 42 English and 19 Japanese cards; WOTC 100's worst
# day fell from 37.7% to 5.9% and Top 151's from 14.3% to 7.8%. Two flips caught ~10x more
# cards (many rare but genuine high-end cards) for no further gain.
UNSTABLE_FLIP_RATIO = 3.0


UNSTABLE_MIN_FLIPS = 4


UNSTABLE_WINDOW_DAYS = 365


# Market indexes (index_config.MARKET_INDEX_DEFINITIONS): equal-weighted, every product counts.
# Each day's move is the average of every product's own day-to-day price change (the day's
# ratio price / previous price), chained from 1,000 points. A product counts on a day when its
# previous price was MARKET_INDEX_MIN_PRICE or more and at most MARKET_INDEX_MAX_GAP_DAYS old.
# Prices are the cleaned ones (single odd sales taken out, scripts/common/odd_sales.py), and
# each ratio is clipped to MARKET_INDEX_RATIO_CLIP so one bad price can't move the whole market.
# Checked 2026-12-03 against real data: from 2025-01-02 to 2026-12-02 the English whole-market
# index rose 180%; the typical product priced $2+ on 2025-01-02 rose 172-182% (geometric mean,
# median, total value), so averaging daily moves tracks what products actually did.
# The graded indexes (below) share the gap, clip, start and breadth settings, with their own
# price floor (GRADED_INDEX_MIN_PRICE) and jump rule.
MARKET_INDEX_MIN_PRICE = 2.0  # same floor as market mood: bulk moves in cent steps


MARKET_INDEX_MAX_GAP_DAYS = 14  # a longer gap between two prices isn't a day-to-day move


MARKET_INDEX_RATIO_CLIP = (0.5, 2.0)


# The series starts on the first day with this many products counted (or a quarter of the
# latest day's count, for small markets): the very first days of the history hold a few
# hundred products and would stand for nothing.
MARKET_INDEX_START_COUNT = 1000


MARKET_INDEX_BREADTH_DAYS = 30  # the breadth line: share of products above their 30-day average


# Graded market indexes (index_config.GRADED_INDEX_DEFINITIONS; admin-only for now, owner
# 2026-12-03). Same equal-weighted method as the market indexes, over PriceCharting's daily
# graded prices (pricecharting_prices, history from 2026-10-09): every card with a price for
# the index's grade of GRADED_INDEX_MIN_PRICE or more counts equally. A card is PriceCharting's
# product (pc_id). Japanese cards are the rows whose set name starts "Pokemon Japanese".
# PriceCharting prices are already smoothed (no single odd sales to take out), but each day's
# ratio is clipped like the market indexes'. No card prices are shown (holdings stay empty):
# PriceCharting prices on the site must link back to PriceCharting, and the index level is
# our own number; the Method tab credits and links PriceCharting. If the PriceCharting plan
# ends, delete these snapshots with the rest of its data.
GRADED_INDEX_MIN_PRICE = 10.0  # a graded slab under $10 is mostly the grading fee


# PriceCharting's graded prices are smoothed, so a step of 3x or more up or down in one go is
# almost always bad data: Garchomp LV.X's PSA 10 went from $3,367 to $900,000 between
# 2026-10-09 and 2026-12-03. A card with such a step in the last UNSTABLE_WINDOW_DAYS is left
# out of the graded index for its whole history (the era indexes' unstable rule, with one
# step instead of four). Checked 2026-12-03: 1,840 of 35,017 English PSA 10 cards and 285 of
# 14,406 Japanese; the English PSA 10 index went from +17% to +11.5% over the 8 weeks, which
# no longer depends on a few repriced cards.
GRADED_INDEX_JUMP_RATIO = 3.0


PRICECHARTING_JAPANESE_SET_PREFIX = "Pokemon Japanese"


def index_overview_keys_for_category(category_id: int) -> list[str]:
    """Return the index keys that are valid for one dashboard category."""
    return index_keys_for_category(category_id)


def index_overview_snapshot_path(category_id: int, index_key: str) -> Path:
    """Return the persisted JSON snapshot path for one index payload."""

    category = category_config(int(category_id))
    safe_index_key = str(index_key or "").strip().lower()
    return EXTRACTED_DIR / f"{category.slug}_{safe_index_key}_{INDEX_OVERVIEW_SNAPSHOT_SUFFIX}"


def load_index_overview_snapshot(category_id: int, index_key: str) -> dict | None:
    """Load one persisted index-overview payload from disk if it exists."""

    path = index_overview_snapshot_path(category_id, index_key)
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def save_index_overview_snapshot(category_id: int, index_key: str, payload: dict) -> Path:
    """Persist one index-overview payload to disk for fast future reads."""

    path = index_overview_snapshot_path(category_id, index_key)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=True, allow_nan=False), encoding="utf-8")
    tmp_path.replace(path)
    return path


def _format_days_delta(series: list[dict], key: str, days: int) -> tuple[float | None, float | None]:
    """Change in `key` over the last `days` calendar days of a dated series.

    Returns (absolute change, percent change), comparing the newest row with the last row on or
    before (newest date - days), or the first row if the series is shorter. (None, None) when
    there is no series or either value is missing; the percent is None when the earlier value
    is zero.
    """
    if not series:
        return None, None
    latest_date = datetime.strptime(series[-1]["date"], "%Y-%m-%d").date()
    target = latest_date - timedelta(days=days)
    dates = [datetime.strptime(row["date"], "%Y-%m-%d").date() for row in series]
    idx = bisect.bisect_right(dates, target) - 1
    if idx < 0:
        idx = 0
    latest_value = series[-1].get(key)
    prior_value = series[idx].get(key)
    if latest_value is None or prior_value is None:
        return None, None
    abs_change = float(latest_value) - float(prior_value)
    pct_change = (abs_change / float(prior_value) * 100.0) if float(prior_value) else None
    return abs_change, pct_change


def _resolve_index_group_ids(index_key: str, category_id: int) -> list[int]:
    """Resolve the set universe used to build an index.

    Resolution priority is intentional:
    1) explicit `group_ids` (exact historical boundaries, no ambiguity),
    2) `all_active_groups` (the global Top 151 and Lorcana 100 indexes, every set with prices),
    3) `release_year` (Lorcana: the main sets released that year),
    4) `generation` bucket from build_generation_case (modern eras).
    """
    definition = INDEX_DEFINITIONS.get(index_key)
    if definition is None:
        raise HTTPException(status_code=404, detail=f"Unknown index key: {index_key}")
    explicit_group_ids = definition.get("group_ids")
    if explicit_group_ids:
        return [int(group_id) for group_id in explicit_group_ids]

    if definition.get("all_active_groups"):
        price_source = prices_from(category_id)
        sql = f"""
        SELECT DISTINCT CAST(groupId AS BIGINT) AS groupId
        FROM {price_source}
        WHERE categoryId = {int(category_id)}
        ORDER BY groupId
        """
        cols, rows = q(sql)
        return [int(row[0]) for row in rows]

    release_year = definition.get("release_year")
    if release_year:
        # Lorcana's year indexes: main sets (abbreviation a set number, so no promo groups or
        # Illumineer's Quest) released that year, with prices.
        sql = f"""
        SELECT DISTINCT CAST(g.groupId AS BIGINT) AS groupId
        FROM {groups_from(category_id)} g
        WHERE year(CAST(g.publishedOn AS DATE)) = {int(release_year)}
          AND regexp_full_match(trim(CAST(g.abbreviation AS VARCHAR)), '[0-9]+')
          AND g.groupId IN (SELECT DISTINCT groupId FROM {prices_from(category_id)} WHERE categoryId = {int(category_id)})
        ORDER BY groupId
        """
        cols, rows = q(sql)
        return [int(row[0]) for row in rows]

    generation = str(definition.get("generation") or "").strip()
    if not generation:
        raise HTTPException(status_code=500, detail=f"Index {index_key} has no group selection configured.")

    group_source = groups_from(category_id)
    price_source = prices_from(category_id)
    generation_case = build_generation_case(
        group_id_column="g.groupId",
        name_column="g.name",
        abbreviation_column="g.abbreviation",
        published_on_column="g.publishedOn",
    )
    sql = f"""
    WITH active_groups AS (
      SELECT DISTINCT groupId
      FROM {price_source}
      WHERE categoryId = {int(category_id)}
    )
    SELECT DISTINCT CAST(g.groupId AS BIGINT) AS groupId
    FROM {group_source} g
    JOIN active_groups a
      ON a.groupId = g.groupId
    WHERE {generation_case} = '{generation.replace("'", "''")}'
    ORDER BY g.groupId
    """
    cols, rows = q(sql)
    excluded_group_ids = {
        int(group_id) for group_id in definition.get("exclude_group_ids", [])
    }
    return [int(row[0]) for row in rows if int(row[0]) not in excluded_group_ids]


def _unstable_cards_cte(price_source: str, category_id: int, group_ids_sql: str) -> str:
    """SQL for `unstable (productId, subTypeName, flips)`: the index's cards to leave out."""
    return f"""
    unstable AS (
      SELECT productId, subTypeName, COUNT(*) AS flips, MAX(GREATEST(price, prev)) AS peak_price
      FROM (
        SELECT productId, COALESCE(subTypeName, '') AS subTypeName, marketPrice AS price,
          LAG(marketPrice) OVER (PARTITION BY productId, COALESCE(subTypeName, '') ORDER BY date) AS prev
        FROM {price_source}
        WHERE categoryId = {int(category_id)}
          AND groupId IN ({group_ids_sql})
          AND marketPrice > 0
          AND date >= (SELECT MAX(date) FROM {price_source} WHERE categoryId = {int(category_id)}) - INTERVAL {UNSTABLE_WINDOW_DAYS} DAY
      ) moves
      WHERE prev > 0 AND (price / prev >= {UNSTABLE_FLIP_RATIO} OR prev / price >= {UNSTABLE_FLIP_RATIO})
      GROUP BY productId, subTypeName
      HAVING COUNT(*) >= {UNSTABLE_MIN_FLIPS}
    )"""


def _equal_weight_series(index_key: str, definition: dict, days: list[dict]) -> list[dict]:
    """Chain per-day rows into an index series (market and graded indexes).

    Each row of `days` has date, counted (products with a day-to-day move), ratio (their
    average price ratio), priced, total_value, above and off_average (for breadth). The series
    starts the day before the first day with MARKET_INDEX_START_COUNT counted moves (or a
    quarter of the latest day's count, for small markets) at base_level; that day's own move
    isn't part of the index, every later day applies its move.
    """
    if not days:
        raise HTTPException(status_code=404, detail=f"No prices for index {index_key}")
    start_count = min(MARKET_INDEX_START_COUNT, max(1, int(days[-1]["counted"] or 0) // 4))
    first_move = next((i for i, day in enumerate(days) if int(day["counted"] or 0) >= start_count), None)
    if first_move is None:
        raise HTTPException(status_code=404, detail=f"Not enough products yet for index {index_key}")
    start = max(0, first_move - 1)
    level_now = float(definition.get("base_level") or 1000.0)
    series: list[dict] = []
    for i, day in enumerate(days[start:]):
        if i and day["ratio"] is not None:  # the base day has no move
            level_now *= float(day["ratio"])
        off = int(day["off_average"] or 0)
        series.append({
            "date": str(day["date"]),
            "index_level": level_now,
            "aggregate_value": float(day["total_value"] or 0.0),
            "constituent_count": int(day["priced"] or 0),
            "breadth_pct": (int(day["above"] or 0) / off * 100.0) if off else None,
            "turnover_pct": 0.0,
            "reconstitution": False,
        })
    return series


def _equal_weight_summary(series: list[dict], holdings_count: int) -> dict:
    """Headline numbers of a market or graded index, in the shape the index pages read."""
    latest = series[-1]
    first_level = float(series[0]["index_level"])
    day1_abs, day1_pct = _format_days_delta(series, "index_level", 1)
    day7_abs, day7_pct = _format_days_delta(series, "index_level", 7)
    day30_abs, day30_pct = _format_days_delta(series, "index_level", 30)
    product_count = int(latest["constituent_count"])
    return {
        "as_of": latest["date"],
        "current_level": float(latest["index_level"]),
        "current_aggregate": float(latest["aggregate_value"]),
        "holdings_count": holdings_count,
        "product_count": product_count,
        "average_card_price": (float(latest["aggregate_value"]) / product_count) if product_count else None,
        "breadth_pct": latest["breadth_pct"],
        "day1_change": {"abs": day1_abs, "pct": day1_pct},
        "day7_change": {"abs": day7_abs, "pct": day7_pct},
        "day30_change": {"abs": day30_abs, "pct": day30_pct},
        "all_time_index_change": {
            "abs": float(latest["index_level"]) - first_level,
            "pct": (float(latest["index_level"]) / first_level * 100.0 - 100.0) if first_level else None,
        },
        "all_time_aggregate_change": {"abs": None, "pct": None},
        "latest_reconstitution_date": None,
    }


def _build_graded_index_payload(category_id: int, index_key: str, definition: dict) -> dict:
    """Payload of a graded market index (see GRADED_INDEX_MIN_PRICE above)."""
    grade = str(definition.get("grade") or "")
    if grade not in PRICECHARTING_GRADE_COLUMNS:
        raise HTTPException(status_code=500, detail=f"Index {index_key} has no known grade")
    if not db_has_table("pricecharting_prices"):
        raise HTTPException(status_code=404, detail="No PriceCharting prices")
    japanese = "LIKE" if int(category_id) == 85 else "NOT LIKE"
    prefix = PRICECHARTING_JAPANESE_SET_PREFIX.replace("'", "''")
    low, high = MARKET_INDEX_RATIO_CLIP
    floor = GRADED_INDEX_MIN_PRICE
    counted = f"prev >= {floor} AND date - prev_date <= {MARKET_INDEX_MAX_GAP_DAYS}"
    jump = GRADED_INDEX_JUMP_RATIO
    graded_cte = f"""
    g_all AS (
      -- one price per PriceCharting product and day
      SELECT pc_id, snapshot_date AS date, MAX({grade}) AS price, ANY_VALUE(product_name) AS product_name,
        ANY_VALUE(set_name) AS set_name
      FROM pricecharting_prices
      WHERE {grade} > 0 AND COALESCE(set_name, '') {japanese} '{prefix}%'
      GROUP BY pc_id, snapshot_date
    ),
    steps AS (
      SELECT pc_id, date, price, LAG(price) OVER (PARTITION BY pc_id ORDER BY date) AS prev
      FROM g_all
    ),
    jumped AS (
      -- cards left out: a GRADED_INDEX_JUMP_RATIO step up or down within UNSTABLE_WINDOW_DAYS
      SELECT pc_id, COUNT(*) AS jumps, MAX(GREATEST(price, prev)) AS peak_price
      FROM steps
      WHERE prev > 0 AND (price / prev >= {jump} OR prev / price >= {jump})
        AND date >= (SELECT MAX(date) FROM g_all) - INTERVAL {UNSTABLE_WINDOW_DAYS} DAY
      GROUP BY pc_id
    ),
    g AS (SELECT pc_id, date, price FROM g_all WHERE pc_id NOT IN (SELECT pc_id FROM jumped))"""
    cols, rows = q(f"""
    WITH {graded_cte},
    w AS (
      SELECT date, price,
        LAG(price) OVER s AS prev,
        LAG(date) OVER s AS prev_date,
        AVG(price) OVER (
          PARTITION BY pc_id ORDER BY date
          RANGE BETWEEN INTERVAL {MARKET_INDEX_BREADTH_DAYS - 1} DAY PRECEDING AND CURRENT ROW
        ) AS avg30
      FROM g
      WINDOW s AS (PARTITION BY pc_id ORDER BY date)
    )
    SELECT
      date,
      COUNT(*) FILTER (WHERE {counted}) AS counted,
      AVG(LEAST(GREATEST(price / prev, {low}), {high})) FILTER (WHERE {counted}) AS ratio,
      COUNT(*) FILTER (WHERE price >= {floor}) AS priced,
      SUM(price) FILTER (WHERE price >= {floor}) AS total_value,
      COUNT(*) FILTER (WHERE price >= {floor} AND price > avg30) AS above,
      COUNT(*) FILTER (WHERE price >= {floor} AND price <> avg30) AS off_average
    FROM w
    GROUP BY date
    ORDER BY date
    """)
    series = _equal_weight_series(index_key, definition, [dict(zip(cols, row)) for row in rows])
    # How many cards the jump rule leaves out, and the ten most valuable of them by name only
    # (no prices: PriceCharting prices on the site must link back), for the Method tab.
    jumped_count, jumped_names = q(f"""
    WITH {graded_cte},
    named AS (
      SELECT j.pc_id, j.jumps, j.peak_price, ANY_VALUE(a.product_name) AS product_name, ANY_VALUE(a.set_name) AS set_name
      FROM jumped j JOIN g_all a USING (pc_id)
      GROUP BY 1, 2, 3
    )
    SELECT (SELECT COUNT(*) FROM jumped) AS left_out,
      list(struct_pack(product_name := product_name, set_name := set_name, jumps := jumps) ORDER BY peak_price DESC)[1:10] AS examples
    FROM named
    """)[1][0]
    return {
        "index_key": index_key,
        "index_name": str(definition.get("index_name") or index_key),
        "group": "graded",
        "method": "equal_weight",
        "kinds": ["card"],
        "grade": grade,
        "internal": True,
        "source": {"name": "PriceCharting", "url": "https://www.pricecharting.com/category/pokemon-cards"},
        "market_rule": {
            "min_price": GRADED_INDEX_MIN_PRICE,
            "max_gap_days": MARKET_INDEX_MAX_GAP_DAYS,
            "ratio_clip": list(MARKET_INDEX_RATIO_CLIP),
            "breadth_days": MARKET_INDEX_BREADTH_DAYS,
            "jump_ratio": GRADED_INDEX_JUMP_RATIO,
            "jump_window_days": UNSTABLE_WINDOW_DAYS,
        },
        "jumped_left_out": int(jumped_count or 0),
        "jumped_examples": [dict(item) for item in (jumped_names or [])],
        "unstable_excluded": [],
        "description": str(definition.get("description") or ""),
        "base_level": float(definition.get("base_level") or 1000.0),
        "constituent_limit": 0,
        "release_markers_enabled": False,
        "latest_date": series[-1]["date"],
        "included_sets": [],
        "set_releases": [],
        "summary": _equal_weight_summary(series, 0),
        "series": series,
        "reconstitution_events": [],
        "holdings": [],
    }


def _build_market_index_payload(category_id: int, index_key: str, definition: dict) -> dict:
    """Payload of an equal-weighted market index, in the shape the index pages read.

    series rows add breadth_pct: of the products priced MARKET_INDEX_MIN_PRICE or more that
    day and not exactly at their 30-day average, the share above it (flat prices are left out,
    as in market mood, since TCGplayer prices often sit still for days). holdings are the 100
    most valuable products in the index on the latest day, for the "Most valuable" tab;
    there are no reshuffles or set lists, since every product is in.
    A definition's "rarities" or "name_suffix" (the Lorcana Chase and Sealed indexes) narrows
    "every product" to those cards or products, in the index and in its holdings alike.
    """
    kinds = [str(kind) for kind in definition.get("kinds") or ["card"]]
    kinds_sql = ", ".join("'" + kind.replace("'", "''") + "'" for kind in kinds)
    narrow = ""  # extra conditions on the metadata row `m`
    rarities = [str(r) for r in definition.get("rarities") or []]
    if rarities:
        narrow += " AND lower(trim(COALESCE(m.rarity, ''))) IN (" + ", ".join(
            "'" + r.strip().lower().replace("'", "''") + "'" for r in rarities) + ")"
    name_suffix = str(definition.get("name_suffix") or "")
    if name_suffix:
        narrow += " AND lower(trim(COALESCE(m.productName, ''))) LIKE '%" + name_suffix.strip().lower().replace("'", "''") + "'"
    price_source = prices_from(category_id)
    metadata_cte = build_metadata_cte(category_id, include_classification=True, cte_name="metadata")
    overrides = category_config(category_id).odd_sale_overrides_table
    if db_has_table(overrides):
        clean_join = (
            f"LEFT JOIN {overrides} o ON o.productId = p.productId "
            "AND o.subTypeName = p.subTypeName AND o.date = p.date"
        )
        clean_price = "COALESCE(o.clean_price, p.marketPrice)"
    else:
        clean_join, clean_price = "", "p.marketPrice"
    low, high = MARKET_INDEX_RATIO_CLIP
    floor = MARKET_INDEX_MIN_PRICE
    counted = f"prev >= {floor} AND date - prev_date <= {MARKET_INDEX_MAX_GAP_DAYS}"
    cols, rows = q(f"""
    WITH
    {metadata_cte},
    kinds AS (
      SELECT DISTINCT productId FROM metadata m WHERE lower(COALESCE(m.productKind, '')) IN ({kinds_sql}){narrow}
    ),
    p AS (
      SELECT p.productId, COALESCE(p.subTypeName, '') AS subTypeName, p.date, {clean_price} AS price
      FROM {price_source} p
      JOIN kinds k ON k.productId = p.productId
      {clean_join}
      WHERE p.categoryId = {int(category_id)} AND p.marketPrice > 0
    ),
    w AS (
      SELECT date, price,
        LAG(price) OVER s AS prev,
        LAG(date) OVER s AS prev_date,
        AVG(price) OVER (
          PARTITION BY productId, subTypeName ORDER BY date
          RANGE BETWEEN INTERVAL {MARKET_INDEX_BREADTH_DAYS - 1} DAY PRECEDING AND CURRENT ROW
        ) AS avg30
      FROM p
      WINDOW s AS (PARTITION BY productId, subTypeName ORDER BY date)
    )
    SELECT
      date,
      COUNT(*) FILTER (WHERE {counted}) AS counted,
      AVG(LEAST(GREATEST(price / prev, {low}), {high})) FILTER (WHERE {counted}) AS ratio,
      COUNT(*) FILTER (WHERE price >= {floor}) AS priced,
      SUM(price) FILTER (WHERE price >= {floor}) AS total_value,
      COUNT(*) FILTER (WHERE price >= {floor} AND price > avg30) AS above,
      COUNT(*) FILTER (WHERE price >= {floor} AND price <> avg30) AS off_average
    FROM w
    GROUP BY date
    ORDER BY date
    """)
    days = [dict(zip(cols, row)) for row in rows]
    series = _equal_weight_series(index_key, definition, days)
    latest_date = series[-1]["date"]

    # The 100 most valuable products in the index on the latest day (TCGplayer's own prices,
    # as on card pages).
    limit = max(1, int(definition.get("constituent_limit") or 100))
    holdings_cols, holdings_rows = q(f"""
    WITH
    {metadata_cte},
    ranked AS (
      SELECT p.productId, COALESCE(p.subTypeName, '') AS subTypeName, p.groupId, p.marketPrice,
        ROW_NUMBER() OVER (ORDER BY p.marketPrice DESC, p.productId, COALESCE(p.subTypeName, '')) AS rn
      FROM {price_source} p
      JOIN metadata m ON m.productId = p.productId AND m.groupId = p.groupId
      WHERE p.categoryId = {int(category_id)} AND p.date = DATE '{latest_date}'
        AND p.marketPrice >= {floor}
        AND lower(COALESCE(m.productKind, '')) IN ({kinds_sql}){narrow}
    )
    SELECT r.rn AS rank, r.productId, r.subTypeName, r.groupId, r.marketPrice,
      COALESCE(NULLIF(trim(m.groupName), ''), 'Group ' || CAST(r.groupId AS VARCHAR)) AS groupName,
      COALESCE(NULLIF(trim(m.productName), ''), 'productId ' || CAST(r.productId AS VARCHAR)) AS productName,
      COALESCE(NULLIF(trim(m.imageUrl), ''), '') AS imageUrl,
      COALESCE(NULLIF(trim(m.rarity), ''), '') AS rarity,
      COALESCE(NULLIF(trim(m.number), ''), '') AS number,
      lower(COALESCE(m.productKind, '')) AS productKind
    FROM ranked r
    LEFT JOIN metadata m ON m.productId = r.productId AND m.groupId = r.groupId
    WHERE r.rn <= {limit}
    ORDER BY r.rn
    """)
    holdings = [dict(zip(holdings_cols, row)) for row in holdings_rows]
    for item in holdings:
        item.update(rank=int(item["rank"]), productId=int(item["productId"]), groupId=int(item["groupId"]),
                    marketPrice=float(item["marketPrice"] or 0.0), subTypeName=str(item.get("subTypeName") or ""))

    summary = _equal_weight_summary(series, len(holdings))
    return {
        "index_key": index_key,
        "index_name": str(definition.get("index_name") or index_key),
        "group": "markets",
        "method": "equal_weight",
        "kinds": kinds,
        "rarities": rarities,
        "name_suffix": name_suffix,
        "market_rule": {
            "min_price": MARKET_INDEX_MIN_PRICE,
            "max_gap_days": MARKET_INDEX_MAX_GAP_DAYS,
            "ratio_clip": list(MARKET_INDEX_RATIO_CLIP),
            "breadth_days": MARKET_INDEX_BREADTH_DAYS,
        },
        "unstable_excluded": [],
        "description": str(definition.get("description") or ""),
        "base_level": float(definition.get("base_level") or 1000.0),
        "constituent_limit": limit,
        "release_markers_enabled": False,
        "latest_date": latest_date,
        "included_sets": [],
        "set_releases": [],
        "summary": summary,
        "series": series,
        "reconstitution_events": [],
        "holdings": holdings,
    }


def _build_index_overview_payload(category_id: int = 3, index_key: str = "sv100") -> dict:
    """Build the full index payload used by all /index-overview-<era> pages.

    Payload sections:
    - series: daily aggregate + normalized index level + turnover metadata
    - holdings: current ranked card constituents with display metadata
    - included_sets/set_releases: set-level cards + marker support for chart overlays
    - summary: headline metrics used by the stat cards
    Market indexes (method "equal_weight") are built by _build_market_index_payload instead,
    graded ones (with a "grade") by _build_graded_index_payload.
    """
    definition = INDEX_DEFINITIONS.get(index_key)
    if definition is None:
        raise HTTPException(status_code=404, detail=f"Unknown index key: {index_key}")
    if definition.get("grade"):
        return _build_graded_index_payload(category_id, index_key, definition)
    if definition.get("method") == "equal_weight":
        return _build_market_index_payload(category_id, index_key, definition)
    group_ids = _resolve_index_group_ids(index_key=index_key, category_id=category_id)
    if not group_ids:
        raise HTTPException(status_code=404, detail=f"No groups found for index key: {index_key}")
    group_ids_sql = ", ".join(str(int(group_id)) for group_id in group_ids)
    constituent_limit = max(1, int(definition.get("constituent_limit") or 100))
    base_level = float(definition.get("base_level") or 1000.0)
    price_source = prices_from(category_id)
    metadata_cte = build_metadata_cte(category_id, include_classification=True, cte_name="metadata")
    # A Lorcana year index starts on its first set's release date. Before that only presale
    # listings have prices: Lorcana 2025's first day held 4 cards worth $22 in all, and each
    # card priced after it raised the total, so the line climbed about 3x before Archazia's
    # Island was even out.
    start_filter = ""
    if definition.get("release_year"):
        start_rows = q(f"SELECT MIN(CAST(publishedOn AS DATE)) FROM {groups_from(category_id)} WHERE groupId IN ({group_ids_sql})")[1]
        if start_rows and start_rows[0][0]:
            start_filter = f"AND p.date >= DATE '{start_rows[0][0]}'"

    # Step 1: Build daily ranked constituents for the selected set universe.
    # We intentionally rank by raw marketPrice DESC per date to match the
    # "Top N by market price" methodology shown in the UI text.
    top100_sql = f"""
    WITH
    {metadata_cte},
    {_unstable_cards_cte(price_source, category_id, group_ids_sql)},
    filtered AS (
      SELECT
        p.date,
        p.productId,
        COALESCE(p.subTypeName, '') AS subTypeName,
        p.groupId,
        p.marketPrice
      FROM {price_source} p
      LEFT JOIN metadata m
        ON m.productId = p.productId
       AND m.groupId = p.groupId
      WHERE p.categoryId = {int(category_id)}
        AND p.groupId IN ({group_ids_sql})
        AND p.marketPrice IS NOT NULL
        AND p.marketPrice > 0
        AND lower(COALESCE(m.productKind, '')) = 'card'
        {start_filter}
        AND NOT EXISTS (
          SELECT 1 FROM unstable u
          WHERE u.productId = p.productId AND u.subTypeName = COALESCE(p.subTypeName, '')
        )
    ),
    ranked AS (
      SELECT
        date,
        productId,
        subTypeName,
        groupId,
        marketPrice,
        ROW_NUMBER() OVER (
          PARTITION BY date
          ORDER BY marketPrice DESC, productId, COALESCE(subTypeName, '')
        ) AS rn
      FROM filtered
    )
    SELECT
      date,
      productId,
      subTypeName,
      groupId,
      marketPrice,
      rn
    FROM ranked
    WHERE rn <= {constituent_limit}
    ORDER BY date, rn
    """
    cols, rows = q(top100_sql)
    if not rows:
        raise HTTPException(status_code=404, detail="No Scarlet & Violet index data available")
    top_rows = [dict(zip(cols, row)) for row in rows]

    # Step 2: Roll rows into per-day aggregates + membership snapshots.
    # Membership snapshots are used later to compute turnover/reconstitution.
    daily: list[dict] = []
    current_date = None
    bucket: list[dict] = []
    for row in top_rows:
        row_date = row["date"]
        if current_date is None:
            current_date = row_date
        if row_date != current_date:
            aggregate = float(sum(float(item["marketPrice"] or 0.0) for item in bucket))
            members = {
                (int(item["productId"]), str(item.get("subTypeName") or ""))
                for item in bucket
            }
            daily.append(
                {
                    "date": str(current_date),
                    "aggregate_value": aggregate,
                    "constituent_count": len(bucket),
                    "members": members,
                }
            )
            current_date = row_date
            bucket = []
        bucket.append(row)

    if bucket:
        aggregate = float(sum(float(item["marketPrice"] or 0.0) for item in bucket))
        members = {
            (int(item["productId"]), str(item.get("subTypeName") or ""))
            for item in bucket
        }
        daily.append(
            {
                "date": str(current_date),
                "aggregate_value": aggregate,
                "constituent_count": len(bucket),
                "members": members,
            }
        )

    # Step 3: Convert aggregate dollars into "index points" via divisor method.
    #
    # - First day is normalized to base level (typically 1000 pts).
    # - On reconstitution events (>10% constituent turnover), divisor is adjusted
    #   so the index level remains continuous and avoids artificial jumps.
    divisor = (daily[0]["aggregate_value"] / base_level) if daily[0]["aggregate_value"] else 1.0
    previous_index_level = base_level
    previous_members: set[tuple[int, str]] | None = None
    series: list[dict] = []
    reconstitution_events: list[dict] = []
    latest_reconstitution_date = None

    for day in daily:
        members = day["members"]
        aggregate_value = float(day["aggregate_value"])
        if previous_members is None:
            turnover_pct = 0.0
            reconstitution = False
        else:
            change_count = len(members - previous_members)
            denom = max(1, min(len(previous_members), len(members)))
            turnover_pct = float(change_count / denom * 100.0)
            reconstitution = turnover_pct > 10.0

        if reconstitution:
            # Divisor reset keeps index continuity when membership shifts heavily.
            divisor = (aggregate_value / previous_index_level) if previous_index_level else divisor
            latest_reconstitution_date = day["date"]
            reconstitution_events.append(
                {
                    "date": day["date"],
                    "turnover_pct": turnover_pct,
                }
            )

        index_level = (aggregate_value / divisor) if divisor else aggregate_value
        series.append(
            {
                "date": day["date"],
                "aggregate_value": aggregate_value,
                "index_level": index_level,
                "constituent_count": int(day["constituent_count"]),
                "turnover_pct": turnover_pct,
                "reconstitution": reconstitution,
            }
        )
        previous_members = members
        previous_index_level = index_level

    latest_date = series[-1]["date"]

    # Step 4: Snapshot latest-day ranked holdings (cards shown in UI tiles).
    holdings_sql = f"""
    WITH
    {metadata_cte},
    ranked AS (
      SELECT
        p.date,
        p.productId,
        COALESCE(p.subTypeName, '') AS subTypeName,
        p.groupId,
        p.marketPrice,
        ROW_NUMBER() OVER (
          PARTITION BY p.date
          ORDER BY p.marketPrice DESC, p.productId, COALESCE(p.subTypeName, '')
        ) AS rn
      FROM {price_source} p
      LEFT JOIN metadata m
        ON m.productId = p.productId
       AND m.groupId = p.groupId
      WHERE p.categoryId = {int(category_id)}
        AND p.groupId IN ({group_ids_sql})
        AND p.marketPrice IS NOT NULL
        AND p.marketPrice > 0
        AND p.date = DATE '{latest_date}'
        AND lower(COALESCE(m.productKind, '')) = 'card'
    )
    SELECT
      r.rn AS rank,
      r.productId,
      r.subTypeName,
      r.groupId,
      r.marketPrice,
      COALESCE(NULLIF(trim(m.groupName), ''), 'Group ' || CAST(r.groupId AS VARCHAR)) AS groupName,
      COALESCE(NULLIF(trim(m.productName), ''), 'productId ' || CAST(r.productId AS VARCHAR)) AS productName,
      COALESCE(NULLIF(trim(m.imageUrl), ''), '') AS imageUrl,
      COALESCE(NULLIF(trim(m.rarity), ''), '') AS rarity,
      COALESCE(NULLIF(trim(m.number), ''), '') AS number
    FROM ranked r
    LEFT JOIN metadata m
      ON m.productId = r.productId
     AND m.groupId = r.groupId
    WHERE r.rn <= {constituent_limit}
    ORDER BY r.rn
    """
    holdings_cols, holdings_rows = q(holdings_sql)
    holdings = [dict(zip(holdings_cols, row)) for row in holdings_rows]
    for item in holdings:
        item["rank"] = int(item["rank"])
        item["marketPrice"] = float(item["marketPrice"] or 0.0)
        item["productId"] = int(item["productId"])
        item["groupId"] = int(item["groupId"])
        item["subTypeName"] = str(item.get("subTypeName") or "")

    # Step 5: Gather included-set metadata for set pills and set-strength links.
    groups_sql = f"""
    SELECT
      g.groupId,
      COALESCE(g.name, 'Group ' || CAST(g.groupId AS VARCHAR)) AS name,
      COALESCE(g.abbreviation, '') AS abbreviation
    FROM {groups_from(category_id)} g
    WHERE g.groupId IN ({group_ids_sql})
    """
    group_cols, group_rows = q(groups_sql)
    group_map = {
        int(row[0]): {
            "groupId": int(row[0]),
            "name": row[1],
            "abbreviation": row[2] or "",
        }
        for row in group_rows
    }
    # For each included set, precompute its top-priced card so the frontend can
    # deep-link into Set Strength using a representative product context.
    top_set_cards_sql = f"""
    WITH
    {metadata_cte},
    ranked AS (
      SELECT
        p.groupId,
        p.productId,
        COALESCE(p.subTypeName, '') AS subTypeName,
        p.marketPrice,
        ROW_NUMBER() OVER (
          PARTITION BY p.groupId
          ORDER BY p.marketPrice DESC, p.productId, COALESCE(p.subTypeName, '')
        ) AS rn
      FROM {price_source} p
      LEFT JOIN metadata m
        ON m.productId = p.productId
       AND m.groupId = p.groupId
      WHERE p.categoryId = {int(category_id)}
        AND p.groupId IN ({group_ids_sql})
        AND p.date = DATE '{latest_date}'
        AND p.marketPrice IS NOT NULL
        AND p.marketPrice > 0
        AND lower(COALESCE(m.productKind, '')) = 'card'
    )
    SELECT
      groupId,
      productId,
      subTypeName,
      marketPrice
    FROM ranked
    WHERE rn = 1
    """
    top_set_cols, top_set_rows = q(top_set_cards_sql)
    top_set_map = {
        int(group_id): {
            "top_product_id": int(product_id),
            "top_sub_type_name": str(sub_type_name or ""),
            "top_market_price": float(market_price or 0.0),
        }
        for group_id, product_id, sub_type_name, market_price in top_set_rows
    }

    included_sets = []
    for group_id in group_ids:
        if group_id not in group_map:
            continue
        included_sets.append(
            {
                **group_map[group_id],
                **top_set_map.get(group_id, {}),
            }
        )

    # Step 6: Release marker backbone.
    # We currently use first market-observed date for each set in the index.
    release_sql = f"""
    WITH
    {metadata_cte}
    SELECT
      p.groupId,
      MIN(p.date) AS first_seen_date
    FROM {price_source} p
    LEFT JOIN metadata m
      ON m.productId = p.productId
     AND m.groupId = p.groupId
    WHERE p.categoryId = {int(category_id)}
      AND p.groupId IN ({group_ids_sql})
      AND p.marketPrice IS NOT NULL
      AND p.marketPrice > 0
      AND lower(COALESCE(m.productKind, '')) = 'card'
    GROUP BY p.groupId
    """
    rel_cols, rel_rows = q(release_sql)
    release_map = {int(group_id): str(first_seen_date) for group_id, first_seen_date in rel_rows}
    set_releases = []
    for group_id in group_ids:
        group_info = group_map.get(group_id)
        if not group_info:
            continue
        set_releases.append(
            {
                **group_info,
                **top_set_map.get(group_id, {}),
                "first_seen_date": release_map.get(group_id),
                "release_date": release_map.get(group_id),
                "release_date_source": "first_market_date",
            }
        )

    latest_index = float(series[-1]["index_level"])
    latest_aggregate = float(series[-1]["aggregate_value"])
    day1_abs, day1_pct = _format_days_delta(series, "index_level", 1)
    day7_abs, day7_pct = _format_days_delta(series, "index_level", 7)
    day30_abs, day30_pct = _format_days_delta(series, "index_level", 30)
    first_index = float(series[0]["index_level"]) if series else base_level
    first_aggregate = float(series[0]["aggregate_value"]) if series else latest_aggregate
    all_time_index_abs = latest_index - first_index
    all_time_index_pct = (all_time_index_abs / first_index * 100.0) if first_index else None
    all_time_aggregate_abs = latest_aggregate - first_aggregate
    all_time_aggregate_pct = (all_time_aggregate_abs / first_aggregate * 100.0) if first_aggregate else None

    summary = {
        "as_of": latest_date,
        "current_level": latest_index,
        "current_aggregate": latest_aggregate,
        "holdings_count": len(holdings),
        "average_card_price": (latest_aggregate / len(holdings)) if holdings else None,
        "day1_change": {"abs": day1_abs, "pct": day1_pct},
        "day7_change": {"abs": day7_abs, "pct": day7_pct},
        "day30_change": {"abs": day30_abs, "pct": day30_pct},
        "all_time_index_change": {"abs": all_time_index_abs, "pct": all_time_index_pct},
        "all_time_aggregate_change": {"abs": all_time_aggregate_abs, "pct": all_time_aggregate_pct},
        "latest_reconstitution_date": latest_reconstitution_date,
    }

    # The left-out cards, for the Method tab.
    unstable_cols, unstable_rows = q(f"""
    WITH
    {metadata_cte},
    {_unstable_cards_cte(price_source, category_id, group_ids_sql)}
    SELECT u.productId, u.subTypeName, u.flips, u.peak_price, ANY_VALUE(m.productName) AS productName, ANY_VALUE(m.groupName) AS groupName
    FROM unstable u
    LEFT JOIN metadata m ON m.productId = u.productId
    GROUP BY 1, 2, 3, 4
    ORDER BY u.flips DESC, productName
    """)
    # Only list cards whose price ever reached today's cheapest index card: the rest could
    # never have been in the index anyway.
    entry_price = min((_safe_float(h.get("marketPrice")) for h in holdings), default=0.0)
    unstable_excluded = [
        dict(zip(unstable_cols, row)) for row in unstable_rows
        if _safe_float(row[unstable_cols.index("peak_price")]) >= entry_price
    ]

    return {
        "index_key": index_key,
        "index_name": str(definition.get("index_name") or index_key),
        "unstable_excluded": unstable_excluded,
        "unstable_rule": {"flip_ratio": UNSTABLE_FLIP_RATIO, "min_flips": UNSTABLE_MIN_FLIPS, "window_days": UNSTABLE_WINDOW_DAYS},
        "description": str(definition.get("description") or "Top 100 cards by market price"),
        "base_level": float(definition.get("base_level") or 1000.0),
        "constituent_limit": constituent_limit,
        "release_markers_enabled": bool(definition.get("release_markers_enabled", True)),
        "latest_date": latest_date,
        "included_sets": included_sets,
        "set_releases": set_releases,
        "summary": summary,
        "series": series,
        "reconstitution_events": reconstitution_events,
        "holdings": holdings,
    }


@router.get("/index-overview-data")
def index_overview_data(
    request: Request,
    category_id: int = 3,
    index: str = "sv100",
    refresh: bool = False,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """Everything one market index page needs: level series, holdings, sets, reshuffles.

    Served from the snapshot the nightly update builds (it runs after the parquet export,
    so it includes the newest day), cached in memory. refresh=true recomputes it live from
    the raw history and overwrites the snapshot, so it is admin-only (401/403 otherwise).
    An index marked "internal" (the graded indexes, not public yet) answers only a signed-in
    admin; everyone else gets the same 404 as an unknown index, and the admin's answer is
    marked private so no shared cache keeps it.
    """
    if refresh:
        require_admin_user(authorization=authorization, tracking_token=tracking_token)
    requested_category = int(category_id)
    if requested_category not in INDEX_CATEGORY_IDS:
        raise HTTPException(status_code=400, detail=f"Index overview is only configured for category_id in {sorted(INDEX_CATEGORY_IDS)}.")
    index_key = str(index or "sv100").strip().lower()
    if index_key not in INDEX_DEFINITIONS:
        raise HTTPException(status_code=404, detail=f"Unknown index key: {index_key}")
    if INDEX_DEFINITIONS[index_key].get("internal"):
        if not _is_admin_request(request):
            raise HTTPException(status_code=404, detail=f"Unknown index key: {index_key}")
        payload = _index_overview_payload_cached(requested_category, index_key, refresh)
        return JSONResponse(to_jsonable(payload), headers={"Cache-Control": "private, no-store"})
    return _index_overview_payload_cached(requested_category, index_key, refresh)


def _index_overview_payload_cached(requested_category: int, index_key: str, refresh: bool) -> dict:
    """An index's payload: memory cache, then the nightly snapshot, then built live (and saved).
    Refuses (400) an index asked for under the other market's category_id."""
    expected_category = INDEX_DEFINITIONS[index_key].get("category_id")
    if expected_category is not None and int(expected_category) != requested_category:
        raise HTTPException(
            status_code=400,
            detail=f"Index {index_key} is configured for category_id={int(expected_category)}.",
        )
    now = datetime.now(timezone.utc)
    cache_key = (requested_category, index_key)
    cached = _INDEX_OVERVIEW_CACHE.get(cache_key)
    if cached and not refresh:
        cached_at, payload = cached
        age = (now - cached_at).total_seconds()
        if age <= INDEX_OVERVIEW_CACHE_TTL_SECONDS:
            return payload
    if not refresh:
        snapshot_payload = load_index_overview_snapshot(requested_category, index_key)
        if snapshot_payload is not None:
            _INDEX_OVERVIEW_CACHE[cache_key] = (now, snapshot_payload)
            return snapshot_payload
    payload = _build_index_overview_payload(category_id=requested_category, index_key=index_key)
    save_index_overview_snapshot(requested_category, index_key, payload)
    _INDEX_OVERVIEW_CACHE[cache_key] = (now, payload)
    return payload
