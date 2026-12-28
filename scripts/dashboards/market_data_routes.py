"""Set, card and sealed data: what the apps show for one set, one card or the sealed market.

Moved out of api.py unchanged on 2026-12-13 (api.py split, stage 7); api.py registers `router`.

- Sets: /group_signals (the Sets list), /group_series and /group_sparklines (set charts),
  /set_baskets (Set values).
- Cards: /series (price history; snapshot_history adds the weekly long history),
  /card_details (the full card page, with price_records' highs, lows and yearly changes),
  /hold_check (6-Month Hold, from hold_check.py), /graded_prices (PriceCharting's graded
  prices, each linked to its PriceCharting page), /sparklines (small charts for lists).
- /sealed_deals: sealed products priced against their loose packs; the pack counts, mixes and
  hand overrides it uses are in sealed_packs.py.

api.py's list_counts() counts Sets, Set values and Sealed Deals through group_signals,
set_baskets and sealed_deals; insights_routes.py builds Track record on series().
"""

import bisect
import duckdb
import json
import re
from datetime import date, timedelta
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query

from scripts.common.pricecharting import PRODUCT_URL as PRICECHARTING_PRODUCT_URL
from scripts.common.selling_costs import CHANNELS, DEFAULT_CHANNEL
from scripts.dashboards.hold_check import hold_check
from scripts.dashboards.query_support import (
    add_release_dates,
    build_generation_case,
    build_set_basket_filter,
    category_config,
    db_has_table,
    group_signal_from,
    groups_from,
    long_series_snapshot_from,
    prices_from,
    product_signal_from,
    q,
    series_snapshot_from,
    set_release_dates,
    sparkline_snapshot_from,
    to_jsonable,
)
from scripts.dashboards.sealed_packs import (
    _etb_case_override,
    _find_pack_composition_override,
    _find_pack_count_override,
    _find_pack_count_override_by_name,
    _infer_pack_count,
    _infer_product_type,
    _infer_retail_per_pack,
    _is_trick_or_trade_product,
    _jp_pricing_profile,
    _JPY_TO_USD_RATE,
    _looks_like_individual_card,
    _optional_float,
    _pack_mix_text,
    _pack_number,
    _sealed_pack_note,
    _should_exclude_sealed_name,
)

# This file's folder (scripts/dashboards), as in api.py: Sealed Deals' CSV fallback is found from it.
SCRIPT_DIR = Path(__file__).resolve().parent
router = APIRouter()


# Per-day cache for /group_sparklines: {(category_id, days): (latest price date, payload)}.
_GROUP_SPARKLINE_CACHE: dict[tuple[int, int], tuple[str, dict]] = {}


def _product_signal_source_resilient(category_id: int) -> str:
    """Resolve product-signal source with a CSV fallback when DuckDB metadata locks occur."""
    try:
        return product_signal_from(category_id)
    except Exception as err:
        message = str(err).lower()
        if "could not set lock on file" not in message and "conflicting lock is held" not in message:
            raise
        category = category_config(category_id)
        csv_candidates = [
            Path("/app/data/extracted") / category.product_signal_csv,
            Path("/app/output") / category.product_signal_csv,
            Path("/opt/pokemon-momentum/data/extracted") / category.product_signal_csv,
            Path("/opt/pokemon-momentum/output") / category.product_signal_csv,
            SCRIPT_DIR.parents[2] / "data" / "extracted" / category.product_signal_csv,
            SCRIPT_DIR.parents[2] / "output" / category.product_signal_csv,
        ]
        for path in csv_candidates:
            if path.exists():
                return f"read_csv_auto('{path}')"
        raise


def _query_with_in_memory_duckdb(sql: str):
    """Execute a query without touching the on-disk DB file (used as lock fallback)."""
    con = duckdb.connect()
    try:
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        return cols, rows
    finally:
        con.close()


@router.get("/group_signals")
def group_signals(limit: int = 500, min_items: int = 5, generation: str | None = None, category_id: int = 3):
    """Set Strength: one row per set with its average 7/30/90-day changes and breadth, from the group signal snapshot.

    Sorted by era, then breadth_score (build_group_signal_snapshot: a weighted mix of the set's
    average 30- and 90-day change and the share of its cards above their 30-day average or at
    a 90-day high). `min_items` hides tiny sets;
    `generation` keeps one era (see build_generation_case).
    """
    limit = max(1, min(limit, 5000))
    min_items = max(1, min(min_items, 1000))
    category = category_config(category_id)
    generation_case = build_generation_case("g.groupId", "g.name", "g.abbreviation", "g.publishedOn")
    generation_filter = ""
    if generation:
        safe_generation = generation.replace("'", "''")
        generation_filter = f"AND generation = '{safe_generation}'"

    sql = f"""
    WITH grouped AS (
      SELECT
        gs.latest_date,
        gs.groupId,
        gs.groupName,
        {generation_case} AS generation,
        gs.item_count,
        gs.card_count,
        gs.sealed_count,
        gs.avg_30d_pct,
        gs.avg_90d_pct,
        gs.pct_above_sma30,
        gs.pct_above_sma90,
        gs.pct_at_90d_high,
        gs.avg_acceleration_7d_vs_30d,
        gs.sealed_vs_cards_30d_divergence,
        gs.sealed_vs_cards_90d_divergence,
        gs.breadth_score
      FROM {group_signal_from(category.category_id)} gs
      LEFT JOIN {groups_from(category.category_id)} g
        ON g.groupId = gs.groupId
    )
    SELECT
      latest_date,
      generation,
      groupId,
      groupName,
      item_count,
      card_count,
      sealed_count,
      avg_30d_pct,
      avg_90d_pct,
      pct_above_sma30,
      pct_above_sma90,
      pct_at_90d_high,
      avg_acceleration_7d_vs_30d,
      sealed_vs_cards_30d_divergence,
      sealed_vs_cards_90d_divergence,
      breadth_score
    FROM grouped
    WHERE item_count >= {min_items}
      {generation_filter}
    ORDER BY generation, breadth_score DESC, avg_30d_pct DESC, pct_above_sma30 DESC, groupName
    LIMIT {limit}
    """
    cols, rows = q(sql)
    # Each set's release date (see set_release_dates in query_support.py).
    cols, rows = add_release_dates(cols, rows, category.category_id)
    return {"columns": cols, "rows": rows}


@router.get("/group_series")
def group_series(groupId: int, days: int = 365, category_id: int = 3, since_release: bool = False):
    """Return a set-level time series so groups can be graphed like individual products.

    since_release: start no earlier than the set's release date (set_release_dates), so the
    pre-sale prices that collapse at release don't dominate the chart.
    """
    days = max(30, min(days, 5000))
    category = category_config(category_id)
    price_source = prices_from(category.category_id)

    latest_sql = f"""
        SELECT MAX(date) AS latest
        FROM {price_source}
        WHERE categoryId = {category.category_id}
          AND groupId = {groupId}
          AND marketPrice IS NOT NULL
    """
    cols_l, rows_l = q(latest_sql)
    latest = rows_l[0][0] if rows_l and rows_l[0] else None
    if latest is None:
        raise HTTPException(status_code=404, detail="No rows for that groupId")

    start = latest - timedelta(days=days - 1)
    if since_release:
        released = _release_date_of(groupId, category.category_id)
        if released and start < released <= latest:
            start = released
    padded_start = start - timedelta(days=35)

    series_sql = f"""
        WITH raw AS (
            -- Pull the raw price history for every tracked product/subtype inside the set.
            SELECT
                productId,
                subTypeName,
                date,
                marketPrice AS price
            FROM {price_source}
            WHERE categoryId = {category.category_id}
              AND groupId = {groupId}
              AND marketPrice IS NOT NULL
              AND date >= DATE '{padded_start}'
              AND date <= DATE '{latest}'
        ),
        with_ma AS (
            -- Compute each item's SMA30 so daily set breadth can ask "how many products
            -- are above their own medium-term trend?"
            SELECT
                productId,
                subTypeName,
                date,
                price,
                AVG(price) OVER (
                    PARTITION BY productId, subTypeName
                    ORDER BY date
                    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                ) AS sma30
            FROM raw
        ),
        baseline AS (
            -- Rebase each item to its first in-window price. This creates an equal-weight
            -- set index where a single expensive chase card does not dominate the whole set.
            SELECT
                productId,
                subTypeName,
                price AS base_price
            FROM (
                SELECT
                    productId,
                    subTypeName,
                    price,
                    ROW_NUMBER() OVER (
                        PARTITION BY productId, subTypeName
                        ORDER BY date
                    ) AS rn
                FROM with_ma
                WHERE date >= DATE '{start}'
            )
            WHERE rn = 1
        ),
        windowed AS (
            -- Carry both the rebasing baseline and SMA30 into the final daily aggregation.
            SELECT
                m.productId,
                m.subTypeName,
                m.date,
                m.price,
                m.sma30,
                b.base_price
            FROM with_ma m
            JOIN baseline b
              ON b.productId = m.productId
             AND b.subTypeName = m.subTypeName
            WHERE m.date >= DATE '{start}'
        )
        SELECT
            date,
            -- Equal-weight set index: 100 at the start of the selected window, then the
            -- average rebased move across all active items in the set.
            AVG((price / NULLIF(base_price, 0)) * 100.0) AS equal_weight_index,
            -- Daily breadth: what percent of tracked items were above their own SMA30.
            AVG(CASE WHEN sma30 IS NOT NULL AND price > sma30 THEN 1.0 ELSE 0.0 END) * 100.0 AS pct_above_sma30,
            COUNT(*) AS active_items,
            AVG(price) AS avg_price,
            MEDIAN(price) AS median_price
        FROM windowed
        GROUP BY date
        ORDER BY date
    """
    cols, rows = q(series_sql)
    return {
        "columns": cols,
        "rows": rows,
        "latest": str(latest),
        "start": str(start),
        "groupId": groupId,
        "category_id": category.category_id,
        "category": category.label,
    }


def _release_date_of(group_id: int, category_id: int) -> date | None:
    """A set's release date from set_release_dates(), or None when unknown."""
    value = (set_release_dates(category_id).get(int(group_id)) or {}).get("release_date")
    try:
        return date.fromisoformat(str(value)[:10]) if value else None
    except ValueError:
        return None


@router.get("/group_sparklines")
def group_sparklines(days: int = 90, category_id: int = 3):
    """Every set's recent trend in one call, for the trend column in the desktop app's Sets view.

    Same equal-weight index as /group_series (each item rebased to 100 at its first price in
    the window, then averaged across the set per day), but for all sets at once and thinned
    to about 15 points per set. A set released inside the window starts at its release date. Computing it scans every set's prices, so the answer is kept
    until the next night's prices arrive.
    """
    days = max(30, min(days, 365))
    category = category_config(category_id)
    price_source = prices_from(category.category_id)
    _, latest_rows = q(f"SELECT MAX(date) FROM {price_source} WHERE categoryId = {category.category_id}")
    latest = latest_rows[0][0] if latest_rows else None
    if latest is None:
        raise HTTPException(status_code=404, detail="No prices for that category")
    cache_key = (category.category_id, days)
    cached = _GROUP_SPARKLINE_CACHE.get(cache_key)
    if cached and cached[0] == str(latest):
        return cached[1]
    start = latest - timedelta(days=days - 1)
    step = max(1, days // 15)
    # Sets released inside the window start at their release, not at their pre-sale prices.
    release_rows = ", ".join(
        f"({int(gid)}, DATE '{info['release_date'][:10]}')"
        for gid, info in set_release_dates(category.category_id).items()
        if info.get("release_date") and re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(info["release_date"])[:10])
    ) or "(0, DATE '1900-01-01')"
    _, rows = q(
        f"""
        WITH released(groupId, release_date) AS (VALUES {release_rows}),
        win AS (
            SELECT p.groupId, p.productId, p.subTypeName, p.date, p.marketPrice AS price
            FROM {price_source} p
            LEFT JOIN released r ON r.groupId = p.groupId
            WHERE p.categoryId = {category.category_id}
              AND p.marketPrice > 0
              AND p.date >= GREATEST(DATE '{start}', COALESCE(r.release_date, DATE '{start}'))
              AND p.date <= DATE '{latest}'
        ),
        base AS (
            SELECT groupId, productId, subTypeName, arg_min(price, date) AS base_price
            FROM win GROUP BY groupId, productId, subTypeName
        ),
        daily AS (
            SELECT w.groupId, w.date, AVG(w.price / b.base_price * 100.0) AS idx,
                   MIN(w.date) OVER (PARTITION BY w.groupId) AS first_day
            FROM win w JOIN base b USING (groupId, productId, subTypeName)
            GROUP BY w.groupId, w.date
        )
        -- Keep the first day (the 100 the change is measured from) and every {step}th day
        -- counted back from the latest, so the last point is today.
        SELECT groupId, list(round(idx, 2) ORDER BY date) AS points
        FROM daily
        WHERE date = first_day OR (DATE '{latest}' - date) % {step} = 0
        GROUP BY groupId
        """
    )
    payload = {
        "latest": str(latest),
        "days": days,
        "sets": {str(group_id): points for group_id, points in rows},
    }
    _GROUP_SPARKLINE_CACHE[cache_key] = (str(latest), payload)
    return payload


@router.get("/set_baskets")
def set_baskets(
    limit: int = 500,
    min_cards: int = 10,
    filters: str | None = None,
    category_id: int = 3,
):
    """Return a lightweight set-completion and concentration view for the fun set explorer page."""
    limit = max(1, min(limit, 2000))
    min_cards = max(1, min(min_cards, 400))
    category = category_config(category_id)
    generation_case = build_generation_case("g.groupId", "g.name", "g.abbreviation", "g.publishedOn")
    active_filters = [part.strip() for part in (filters or "").split(",") if part.strip()]
    basket_filter = build_set_basket_filter(active_filters, "s.rarity", "s.subTypeName", "s.productName")

    sql = f"""
    WITH base AS (
        -- Use the latest product snapshot so set explorer questions stay fast and easy to browse.
        SELECT
            s.groupId,
            s.groupName,
            s.productId,
            s.productName,
            s.imageUrl,
            s.rarity,
            s.number,
            s.subTypeName,
            s.latest_price
        FROM {product_signal_from(category.category_id)} s
        WHERE COALESCE(s.productKind, '') = 'card'
          AND s.latest_price IS NOT NULL
          AND s.latest_price > 0
          AND {basket_filter}
    ),
    ranked AS (
        -- Rank cards inside each set by price so the explorer can show top-hit and top-3 concentration.
        SELECT
            b.*,
            ROW_NUMBER() OVER (
                PARTITION BY b.groupId
                ORDER BY b.latest_price DESC, lower(b.productName), lower(COALESCE(b.subTypeName, ''))
            ) AS rn
        FROM base b
    ),
    grouped AS (
        SELECT
            r.groupId,
            MAX(r.groupName) AS groupName,
            COUNT(*) AS card_count,
            SUM(r.latest_price) AS total_set_cost,
            AVG(r.latest_price) AS avg_card_price,
            MEDIAN(r.latest_price) AS median_card_price,
            MAX(CASE WHEN r.rn = 1 THEN r.productName END) AS top_hit_name,
            MAX(CASE WHEN r.rn = 1 THEN r.imageUrl END) AS top_hit_image,
            MAX(CASE WHEN r.rn = 1 THEN r.latest_price END) AS top_hit_price,
            MAX(CASE WHEN r.rn = 1 THEN r.productId END) AS top_hit_product_id,
            MAX(CASE WHEN r.rn = 1 THEN r.subTypeName END) AS top_hit_sub_type,
            SUM(CASE WHEN r.rn <= 3 THEN r.latest_price ELSE 0 END) AS top3_price
        FROM ranked r
        GROUP BY r.groupId
    )
    SELECT
        a.groupId,
        a.groupName,
        {generation_case} AS generation,
        a.card_count,
        a.total_set_cost,
        a.avg_card_price,
        a.median_card_price,
        a.top_hit_name,
        a.top_hit_image,
        a.top_hit_price,
        a.top_hit_product_id,
        a.top_hit_sub_type,
        (a.top_hit_price / NULLIF(a.total_set_cost, 0)) * 100.0 AS top_hit_share_pct,
        (a.top3_price / NULLIF(a.total_set_cost, 0)) * 100.0 AS top3_share_pct,
        -- Lower concentration means the set's value is spread more broadly across the checklist.
        100.0 - ((a.top3_price / NULLIF(a.total_set_cost, 0)) * 100.0) AS depth_score
    FROM grouped a
    LEFT JOIN {groups_from(category.category_id)} g
      ON g.groupId = a.groupId
    WHERE a.card_count >= {min_cards}
    ORDER BY a.total_set_cost DESC, a.card_count DESC, a.groupName
    LIMIT {limit}
    """
    cols, rows = q(sql)
    # Each set's release date (see set_release_dates in query_support.py).
    cols, rows = add_release_dates(cols, rows, category.category_id)
    return {
        "columns": cols,
        "rows": rows,
        "category_id": category.category_id,
        "category": category.label,
        "min_cards": min_cards,
        "limit": limit,
        "filters": active_filters,
    }


@router.get("/sealed_deals")
def sealed_deals(
    category_id: int = 3,
    limit: int = 600,
    min_price: float = 5.0,
    max_price: float = 500.0,
    include_low_confidence: bool = False,
    include_trick_or_trade: bool = False,
):
    """Return normalized sealed-product deal rows with inferred pack count and retail baseline."""
    category = category_config(category_id)
    is_japanese_market = category.category_id == 85
    limit = max(1, min(limit, 2000))
    min_price = max(0.0, min_price)
    max_price = max(min_price, max_price)
    signal_source = _product_signal_source_resilient(category.category_id)

    def build_sql(source: str) -> str:
        """The sealed-deals query against `source` (the product signal snapshot, or raw prices as a fallback)."""
        return f"""
    SELECT
      latest_date,
      groupId,
      groupName,
      productId,
      productName,
      imageUrl,
      rarity,
      number,
      productClass,
      productKind,
      subTypeName,
      latest_price
    FROM {signal_source}
    WHERE productKind IN ('sealed', 'mcap')
      AND latest_price IS NOT NULL
      AND latest_price >= {min_price}
      AND latest_price <= {max_price}
    ORDER BY latest_price ASC
    LIMIT {limit * 6}
    """
    sql = build_sql(signal_source)
    try:
        cols, rows = q(sql)
    except Exception as err:
        # If the dashboard DB file is locked, rerun this endpoint against CSV snapshots
        # using an in-memory DuckDB connection so the page keeps loading.
        message = str(err).lower()
        if "could not set lock on file" not in message and "conflicting lock is held" not in message:
            raise
        csv_source = _product_signal_source_resilient(category.category_id)
        cols, rows = _query_with_in_memory_duckdb(build_sql(csv_source))
    records = [dict(zip(cols, row)) for row in rows]

    items = []
    for row in records:
        name = str(row.get("productName") or "")
        lower_name = name.lower()
        if _should_exclude_sealed_name(name):
            continue
        if not include_trick_or_trade and _is_trick_or_trade_product(name):
            continue
        if _looks_like_individual_card(name, row.get("rarity"), row.get("number")):
            continue

        latest_price = _optional_float(row.get("latest_price"))
        if latest_price is None:
            continue
        product_class = str(row.get("productClass") or "")
        product_id = int(row.get("productId")) if row.get("productId") is not None else None
        pack_count_override = (
            _find_pack_count_override(product_id)
            or _etb_case_override(name, product_class, category.category_id, str(row.get("groupName") or ""))
            or _find_pack_count_override_by_name(name)
        )
        composition_override = _find_pack_composition_override(name)
        packs = []
        if pack_count_override and isinstance(pack_count_override.get("packs"), list):
            packs = pack_count_override.get("packs", [])
        elif composition_override and isinstance(composition_override.get("packs"), list):
            packs = composition_override.get("packs", [])
        if pack_count_override and pack_count_override.get("pack_count"):
            pack_count = int(pack_count_override.get("pack_count"))
        elif packs:
            pack_count = sum(int(pack.get("count", 0)) for pack in packs if int(pack.get("count", 0)) > 0)
        else:
            pack_count = _infer_pack_count(name, product_class, category.category_id, str(row.get("groupName") or ""))
            pack_set = str(row.get("groupName") or "Unknown Set")
            packs = [{"set": pack_set, "count": _pack_number(pack_count or 0)}] if pack_count else []
        if not packs and pack_count:
            # A count without a listed mix: assume the product's own set, like the inferred
            # counts above. The app prices that guess only for same-set types (boxes, ETBs, ...).
            packs = [{"set": str(row.get("groupName") or "Unknown Set"), "count": _pack_number(pack_count)}]
        if pack_count is None or pack_count <= 0:
            continue

        price_per_pack = latest_price / pack_count
        if is_japanese_market:
            _, jp_yen_per_pack = _jp_pricing_profile(name, str(row.get("groupName") or ""))
            # Convert JPY MSRP to USD for comparison with USD market prices.
            retail_per_pack = jp_yen_per_pack * _JPY_TO_USD_RATE
            if retail_per_pack > 0:
                msrp_estimate = retail_per_pack * pack_count
                savings_dollar = msrp_estimate - latest_price
                savings_pct = (savings_dollar / msrp_estimate) * 100 if msrp_estimate else None
                deal_score = retail_per_pack - price_per_pack
            else:
                msrp_estimate = None
                savings_dollar = None
                savings_pct = None
                deal_score = None
        else:
            msrp_total_override = (
                _optional_float(pack_count_override.get("msrp_total"))
                if pack_count_override and pack_count_override.get("msrp_total") is not None
                else None
            )
            inferred_product_type = (
                str(pack_count_override.get("product_type"))
                if pack_count_override and pack_count_override.get("product_type")
                else str(composition_override.get("product_type"))
                if composition_override and composition_override.get("product_type")
                else _infer_product_type(name, product_class)
            )
            retail_per_pack = _infer_retail_per_pack(name, product_class, inferred_product_type)
            if msrp_total_override is not None and pack_count > 0:
                msrp_estimate = msrp_total_override
                retail_per_pack = msrp_estimate / pack_count
            else:
                msrp_estimate = None
            if retail_per_pack <= 0:
                continue
            if msrp_estimate is None:
                msrp_estimate = retail_per_pack * pack_count
            if msrp_estimate <= 0:
                continue
            savings_dollar = msrp_estimate - latest_price
            savings_pct = (savings_dollar / msrp_estimate) * 100 if msrp_estimate else None
            deal_score = retail_per_pack - price_per_pack

        inferred_type = inferred_product_type if not is_japanese_market else (
            str(pack_count_override.get("product_type"))
            if pack_count_override and pack_count_override.get("product_type")
            else str(composition_override.get("product_type"))
            if composition_override and composition_override.get("product_type")
            else _infer_product_type(name, product_class)
        )
        if pack_count_override or composition_override:
            confidence = "high"
        elif "[" in name and ("set of" in lower_name or "bundle of" in lower_name):
            confidence = "high"
        elif inferred_type in {"Booster Pack", "Booster Box", "Booster Bundle", "Elite Trainer Box", "Pokemon Center ETB", "Ultra Premium Collection", "Premium Collection",
                               "Booster Box Case", "Booster Bundle Case", "Elite Trainer Box Case", "Pokemon Center ETB Case",
                               "Sleeved Booster Case", "Booster Bundle Display", "Pack Blister Case",
                               "Build & Battle Box", "Build & Battle Display"}:
            confidence = "high"
        elif inferred_type in {"Tin", "Mini Tin", "Collection Box", "Pack Blister", "Ultra Premium Collection Case"}:
            # Low-confidence types are left out of the list unless include_low_confidence is
            # set, so a new product type must be added to one of these sets to be shown.
            confidence = "medium"
        else:
            confidence = "low"

        if not include_low_confidence and confidence == "low":
            continue

        items.append(
            {
                "latest_date": str(row.get("latest_date") or ""),
                "groupId": row.get("groupId"),
                "groupName": row.get("groupName"),
                "productId": row.get("productId"),
                "productName": name,
                "imageUrl": row.get("imageUrl"),
                "productClass": product_class,
                "productType": inferred_type,
                "subTypeName": row.get("subTypeName"),
                "latest_price": round(latest_price, 2),
                "pack_count": _pack_number(pack_count),
                "pack_mix": _pack_mix_text(packs),
                # True when the packs inside were listed by hand (not guessed from the set),
                # so the app can price them against loose packs even for collection boxes.
                "pack_mix_listed": bool(
                    (pack_count_override and pack_count_override.get("packs"))
                    or (composition_override and composition_override.get("packs"))
                ),
                "pack_sets": [str(pack.get("set")) for pack in packs if pack.get("set")],
                "price_per_pack": round(price_per_pack, 3),
                "retail_per_pack": round(retail_per_pack, 3) if retail_per_pack is not None else None,
                "msrp_estimate": round(msrp_estimate, 2) if msrp_estimate is not None else None,
                "savings_dollar": round(savings_dollar, 2) if savings_dollar is not None else None,
                "savings_pct": round(savings_pct, 2) if savings_pct is not None else None,
                "premium_pct": round((-savings_pct), 2) if savings_pct is not None else None,
                "deal_score": round(deal_score, 3) if deal_score is not None else None,
                "jp_value_score": None,
                "confidence": confidence,
                "pack_note": _sealed_pack_note(name),
            }
        )

    if is_japanese_market and items:
        ranked = sorted(items, key=lambda item: float(item.get("price_per_pack") or 10_000))
        denom = max(1, len(ranked) - 1)
        for index, item in enumerate(ranked):
            score = 100.0 - ((index / denom) * 100.0)
            item["jp_value_score"] = round(score, 2)
        items = sorted(ranked, key=lambda item: (-float(item.get("jp_value_score") or 0), float(item.get("price_per_pack") or 10_000)))
    else:
        items.sort(
            key=lambda item: (
                -float(item.get("deal_score") or 0),
                -float(item.get("savings_pct") or 0),
                float(item.get("price_per_pack") or 10_000),
            )
        )
    items = items[:limit]

    def _pick_best(rows, key):
        return max(rows, key=key) if rows else None
    def _pick_worst(rows, key):
        return min(rows, key=key) if rows else None

    if is_japanese_market:
        stats = {
            "count": len(items),
            "best_jp_value": _pick_best(items, lambda item: float(item.get("jp_value_score") or 0)),
            "cheapest_pack": min(items, key=lambda item: float(item.get("price_per_pack") or 10_000)) if items else None,
            "most_expensive_pack": _pick_best(items, lambda item: float(item.get("price_per_pack") or -1)),
            "avg_price_per_pack": round(sum(float(item["price_per_pack"]) for item in items) / len(items), 3) if items else None,
            "worst_deal": _pick_worst(items, lambda item: float(item.get("savings_pct") or 9_999)),
            "highest_premium_pct": _pick_best(items, lambda item: float(item.get("premium_pct") or -1_000)),
            "below_retail_count": None,
        }
    else:
        stats = {
            "count": len(items),
            "best_deal": _pick_best(items, lambda item: float(item.get("deal_score") or 0)),
            "biggest_pct_discount": _pick_best(items, lambda item: float(item.get("savings_pct") or -1_000)),
            "cheapest_pack": min(items, key=lambda item: float(item.get("price_per_pack") or 10_000)) if items else None,
            "most_expensive_pack": _pick_best(items, lambda item: float(item.get("price_per_pack") or -1)),
            "avg_price_per_pack": round(sum(float(item["price_per_pack"]) for item in items) / len(items), 3) if items else None,
            "worst_deal": _pick_worst(items, lambda item: float(item.get("deal_score") or 9_999)),
            "highest_premium_pct": _pick_best(items, lambda item: float(item.get("premium_pct") or -1_000)),
            "below_retail_count": sum(1 for item in items if float(item.get("savings_dollar") or 0) > 0),
        }

    return {
        "items": to_jsonable(items),
        "stats": to_jsonable(stats),
        "meta": {
            "category_id": category.category_id,
            "category": category.label,
            "limit": limit,
            "min_price": min_price,
            "max_price": max_price,
            "include_trick_or_trade": include_trick_or_trade,
            "heuristics": "v1",
            "notes": "Pack count is inferred from product naming patterns. JP mode uses MSRP tiers (regular/high-class/151) converted from JPY to USD for comparison.",
        },
    }


def snapshot_history(category_id: int, productId: int, subTypeName: str, cleaned: bool = False) -> list | None:
    """A printing's whole price history from the nightly snapshots, oldest first.

    Rows are [date, price, sma7, sma30]: one per week from the long-history snapshot, then
    one per day for the last 730 days from the series snapshot. Returns None when the
    snapshots aren't there (or don't have this printing) so the caller can read the raw
    price history instead.

    cleaned=True uses the prices with single odd sales taken out (clean_prices_json, see
    scripts/common/odd_sales.py) where the snapshot has them: for the 6-Month Hold and price
    records. Charts use TCGplayer's prices (cleaned=False). The moving averages are always
    TCGplayer's.
    """
    long_source = long_series_snapshot_from(category_id)
    if long_source is None:
        return None
    rows_out: list = []
    for source in (long_source, series_snapshot_from(category_id)):
        cols, rows = q(
            f"""
            SELECT *
            FROM {source}
            WHERE categoryId = ? AND productId = ? AND subTypeName = ?
              AND latest_date = (SELECT MAX(latest_date) FROM {source})
            LIMIT 1
            """,
            [category_id, productId, subTypeName],
        )
        if rows:
            row = dict(zip(cols, rows[0]))
            prices_json = row.get("clean_prices_json") if cleaned else None
            dates, prices, sma7, sma30 = (
                json.loads(value or "[]")
                for value in (row["dates_json"], prices_json or row["prices_json"], row["sma7_json"], row["sma30_json"])
            )
            rows_out.extend([list(item) for item in zip(dates, prices, sma7, sma30)])
    return rows_out or None


@router.get("/series")
def series(productId: int, subTypeName: str, days: int = 365, category_id: int = 3):
    """Price history for one printing (productId + subTypeName) for the charts, with 7- and 30-day averages.

    Paths, fastest first:
    - days <= 730: the nightly series snapshot, trimmed to the last `days` calendar days before
      the card's latest price (calendar days, not data points, so gaps don't stretch "30D").
    - longer ("All"): the long-series snapshot (weekly older history + the daily 730 days).
    - otherwise, or when the snapshot is too thin (< 7 points), the raw prices table.
    When a card moved to another set, the snapshot can hold one row per set; the latest wins.
    """
    days = max(7, min(days, 5000))
    st = subTypeName.replace("'", "''")
    category = category_config(category_id)
    if days <= 730:
        sql = f"""
            SELECT
                latest_date,
                dates_json,
                prices_json,
                sma7_json,
                sma30_json
            FROM {series_snapshot_from(category.category_id)}
            WHERE categoryId = {category.category_id}
              AND productId = {productId}
              AND subTypeName = '{st}'
              AND latest_date = (SELECT MAX(latest_date) FROM {series_snapshot_from(category.category_id)})
        """
        _, rows = q(sql)
        if rows:
            # Snapshots built before 2026-11-05 hold two rows for a card TCGplayer moved to
            # another set (see scripts/common/price_views.py): use the one that runs latest.
            rows = sorted(rows, key=lambda row: (json.loads(row[1] or "[]") or [""])[-1], reverse=True)
            latest, dates_json, prices_json, sma7_json, sma30_json = rows[0]
            dates = json.loads(dates_json or "[]")
            prices = json.loads(prices_json or "[]")
            sma7 = json.loads(sma7_json or "[]")
            sma30 = json.loads(sma30_json or "[]")
            # Windows are calendar days back from the product's latest price, not a
            # count of observations, so gaps in the data don't stretch "30D" backwards.
            cutoff = (
                (date.fromisoformat(str(dates[-1])[:10]) - timedelta(days=days - 1)).isoformat()
                if dates else ""
            )
            rows_out = [
                row for row in zip(dates, prices, sma7, sma30)
                if str(row[0])[:10] >= cutoff
            ]
            start = rows_out[0][0] if rows_out else None
            # If the cached snapshot is too sparse, fall back to the raw prices table
            # so thin snapshots (like 3-4 points) don't flatten the chart view.
            if len(rows_out) >= min(7, days):
                return {
                    "columns": ["date", "price", "sma7", "sma30"],
                    "rows": rows_out,
                    "latest": str(latest),
                    "start": str(start) if start is not None else None,
                }
    else:
        # Longer windows ("All"): weekly older history + the daily 730-day series.
        history = snapshot_history(category.category_id, productId, subTypeName)
        if history:
            cutoff = (date.fromisoformat(str(history[-1][0])[:10]) - timedelta(days=days - 1)).isoformat()
            rows_out = [row for row in history if str(row[0])[:10] >= cutoff]
            return {
                "columns": ["date", "price", "sma7", "sma30"],
                "rows": rows_out,
                "latest": str(history[-1][0])[:10],
                "start": str(rows_out[0][0])[:10] if rows_out else None,
            }

    price_source = prices_from(category.category_id)

    latest_sql = f"""
        SELECT MAX(date) AS latest
        FROM {price_source}
        WHERE categoryId = {category.category_id}
          AND productId = {productId}
          AND subTypeName = '{st}'
    """
    cols_l, rows_l = q(latest_sql)
    latest = rows_l[0][0] if rows_l and rows_l[0] else None
    if latest is None:
        raise HTTPException(status_code=404, detail="No rows for that productId/subTypeName")

    start = latest - timedelta(days=days - 1)

    data_sql = f"""
        WITH s AS (
          SELECT
            date,
            marketPrice AS price
          FROM {price_source}
          WHERE categoryId = {category.category_id}
            AND productId = {productId}
            AND subTypeName = '{st}'
            AND date >= DATE '{start}'
            AND marketPrice IS NOT NULL
          ORDER BY date
        )
        SELECT
          date,
          price,
          AVG(price) OVER (ORDER BY date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS sma7,
          AVG(price) OVER (ORDER BY date ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) AS sma30
        FROM s
        ORDER BY date
    """
    cols, rows = q(data_sql)
    return {"columns": cols, "rows": rows, "latest": str(latest), "start": str(start)}


@router.get("/card_details")
def card_details(productId: int, subTypeName: str, category_id: int = 3):
    """Everything the nightly product snapshot knows about one printing, for the desktop
    app's full card page: price, 7/30/90/365-day changes, moving averages, 90-day high,
    streaks, trading activity, the set's release date, the card's other printings, and its
    price records (all-time high and low, 1/3/5-year change; see price_records).
    """
    category = category_config(category_id)
    source = product_signal_from(category.category_id)
    latest = f"(SELECT MAX(latest_date) FROM {source} WHERE categoryId = {category.category_id})"
    cols, rows = q(
        f"""
        SELECT *
        FROM {source}
        WHERE categoryId = ? AND productId = ? AND subTypeName = ? AND latest_date = {latest}
        LIMIT 1
        """,
        [category.category_id, productId, subTypeName],
    )
    if not rows:
        raise HTTPException(status_code=404, detail="No snapshot row for that productId/subTypeName")
    card = dict(zip(cols, rows[0]))
    # The card page shows TCGplayer's own price (owner, 2026-12-01). The snapshot's latest_price
    # is the cleaned price the % changes use; it differs only while an odd sale is being ignored
    # (scripts/common/odd_sales.py), and is kept as cleaned_price. Snapshots built before the
    # odd-sale step have no market_price column.
    has_market_price = "market_price" in card
    if has_market_price and card["market_price"] is not None:
        card["cleaned_price"] = card["latest_price"]
        card["latest_price"] = card["market_price"]
    release = set_release_dates(category.category_id).get(int(card["groupId"]), {})
    card["release_date"] = release.get("release_date")
    card["release_precision"] = release.get("release_precision", "unknown")
    shown_price = "COALESCE(market_price, latest_price)" if has_market_price else "latest_price"
    _, printings = q(
        f"""
        SELECT subTypeName, {shown_price} AS latest_price, roc_30d_pct
        FROM {source}
        WHERE categoryId = ? AND productId = ? AND subTypeName <> ? AND latest_date = {latest}
        ORDER BY 2 DESC
        """,
        [category.category_id, productId, subTypeName],
    )
    # Price records (all-time high and low) leave out odd sales: Entei Star's all-time low isn't $0.99.
    history = snapshot_history(category.category_id, productId, subTypeName, cleaned=True) or []
    return to_jsonable({
        "card": card,
        "records": price_records(history),
        "other_printings": [
            {"subTypeName": sub, "latest_price": price, "roc_30d_pct": change} for sub, price, change in printings
        ],
    })


@router.get("/hold_check")
def hold_check_route(
    productId: int,
    subTypeName: str,
    buy_price: float | None = None,
    channel: str = DEFAULT_CHANNEL,
    horizon_days: int = 180,
    category_id: int = 3,
):
    """Can buying at `buy_price` (default: market) today sell at a profit after `horizon_days`?"""
    selected = CHANNELS.get(channel)
    if selected is None:
        raise HTTPException(status_code=400, detail=f"channel must be one of {sorted(CHANNELS)}")
    horizon_days = max(30, min(horizon_days, 365))
    category = category_config(category_id)
    # Read the prepared history (weekly before the last 730 days, daily after), with single odd
    # sales taken out; the raw history is only scanned if the snapshots aren't built yet.
    history = snapshot_history(category.category_id, productId, subTypeName, cleaned=True)
    if history:
        rows = [(date.fromisoformat(str(row[0])[:10]), row[1]) for row in history if row[1] is not None]
        return hold_check(rows, buy_price, selected, horizon_days)
    _, rows = q(
        f"""
        SELECT date, marketPrice
        FROM {prices_from(category.category_id)}
        WHERE categoryId = ? AND productId = ? AND subTypeName = ? AND marketPrice IS NOT NULL
        ORDER BY date
        """,
        [category.category_id, productId, subTypeName],
    )
    if not rows:
        raise HTTPException(status_code=404, detail="No price history for that productId/subTypeName")
    return hold_check(rows, buy_price, selected, horizon_days)


@router.get("/graded_prices")
def graded_prices(productId: int, subTypeName: str):
    """Latest PriceCharting graded prices for one Pokemon printing, with the history collected
    so far. Lorcana's are at /lorcana/graded_prices (admin-only, lorcana_routes.py).

    Shown with permission on the condition that each price links back to its
    PriceCharting product page (`url`).
    """
    return graded_payload("pricecharting_prices", productId, subTypeName)


def graded_payload(table: str, productId: int, subTypeName: str) -> dict:
    """The /graded_prices answer from one PriceCharting table: pricecharting_prices (Pokemon) or
    pricecharting_lorcana_prices (Lorcana). Both tables have the same columns
    (scripts/download/fetch_pricecharting.py); `table` is one of those two names, never user input."""
    if not db_has_table(table):
        return {"available": False}
    cols, rows = q(
        f"""
        SELECT snapshot_date, pc_id, set_name, product_name, ungraded, grade9, grade9_5, psa10,
               cgc10, bgs10, sgc10, sales_volume, grade7, grade8
        FROM {table}
        WHERE productId = ? AND subTypeName = ?
        ORDER BY snapshot_date
        """,
        [productId, subTypeName],
    )
    if not rows:
        return {"available": False}
    latest = dict(zip(cols, rows[-1]))
    return {
        "available": True,
        "source": "PriceCharting",
        "url": PRICECHARTING_PRODUCT_URL.format(id=latest["pc_id"]),
        "snapshot_date": str(latest["snapshot_date"]),
        "product_name": latest["product_name"],
        "set_name": latest["set_name"],
        # grade7/grade8/grade9/grade9_5 are PriceCharting's "Grade N" prices (any grader);
        # the 10s are per grading company. Don't assume they rise with the grade.
        "prices": {key: latest[key] for key in ("ungraded", "grade7", "grade8", "grade9", "grade9_5", "psa10", "cgc10", "bgs10", "sgc10")},
        "sales_volume": latest["sales_volume"],
        "history": [
            {"date": str(row[0]), "ungraded": row[4], "grade9": row[5], "psa10": row[7]}
            for row in rows
        ],
    }


SPARKLINE_BATCH_LIMIT = 50  # products per request; desktop_home.html asks in chunks of this size


def _sparkline_rows(pairs: list, days: int, category_id: int) -> dict:
    """{"days", "items"}: the last `days` prices of each (product id, printing) pair, by row key
    ("<productId>||<printing>"). Pairs with an unreadable id are skipped, unknown ones are empty."""
    days = max(7, min(int(days or 90), 365))
    items: dict[str, list] = {}
    filters = []
    for product_id, sub_type_name in pairs[:SPARKLINE_BATCH_LIMIT]:
        try:
            product_id = int(product_id)
        except (TypeError, ValueError):
            continue
        sub_type_name = str(sub_type_name or "")
        key = f"{product_id}||{sub_type_name}"
        if key in items:
            continue
        items[key] = []
        safe_sub_type = sub_type_name.replace("'", "''")
        filters.append(f"(productId = {product_id} AND subTypeName = '{safe_sub_type}')")
    if not filters:
        return {"days": days, "items": {}}

    category = category_config(category_id)
    source = sparkline_snapshot_from(category.category_id)
    _, rows = q(f"""
    SELECT
      productId,
      subTypeName,
      prices_json
    FROM {source}
    WHERE categoryId = {category.category_id}
      AND latest_date = (SELECT MAX(latest_date) FROM {source})
      AND ({' OR '.join(filters)})
    """)
    for product_id, sub_type_name, prices_json in rows:
        try:
            values = json.loads(prices_json or "[]")
        except json.JSONDecodeError:
            values = []
        items[f"{product_id}||{sub_type_name}"] = values[-days:]
    return {"days": days, "items": items}


@router.get("/sparklines")
def sparklines(item: list[str] = Query(default=[]), days: int = 90, category_id: int = 3):
    """Small price series for a list's rows: ?item=<productId>||<printing>, up to 50 times.

    A GET on purpose (2026-12-17). As a POST (/sparkline_batch, deleted 2026-12-19), about a third of the calls died
    with a 400 after 10-45 seconds: the request arrived but its body never did, while the same
    visitors' GETs all worked. A GET has no body to lose, and browsers can reuse the answer.
    """
    return _sparkline_rows([row_key.partition("||")[::2] for row_key in item], days, category_id)


def price_records(history: list) -> dict:
    """All-time high and low (with dates) and the 1/3/5-year change, from snapshot_history rows.

    Before the last 730 days the history is weekly, so an older high or low is the best
    weekly reading, not necessarily the exact peak day.
    """
    points = [(str(row[0])[:10], float(row[1])) for row in history if row[1] is not None]
    if not points:
        return {}
    high = max(points, key=lambda p: p[1])
    low = min(points, key=lambda p: p[1])
    last_day, last_price = points[-1]
    dates = [p[0] for p in points]
    changes = {}
    for years in (1, 3, 5):
        target = (date.fromisoformat(last_day) - timedelta(days=365 * years)).isoformat()
        if target < dates[0]:
            changes[f"{years}y"] = None
            continue
        then = points[bisect.bisect_right(dates, target) - 1][1]
        changes[f"{years}y"] = round((last_price / then - 1) * 100, 1) if then else None
    return {
        "high": {"date": high[0], "price": high[1], "vs_now_pct": round((last_price / high[1] - 1) * 100, 1)},
        "low": {"date": low[0], "price": low[1], "vs_now_pct": round((last_price / low[1] - 1) * 100, 1) if low[1] else None},
        "first_date": dates[0],
        "changes": changes,
    }
