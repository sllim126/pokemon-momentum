"""Discover lists (screeners): the market lists the apps show, one route each.

Moved out of api.py unchanged on 2026-12-13 (api.py split, stage 6); api.py registers `router`.
Most lists read the nightly screener snapshot (build_screener_snapshot.py), which already holds
each printing's flags, ranks and figures, so the routes only filter and sort it. Each answers
{columns, rows}.

- Starting to move: /early_uptrends, /under_the_radar, /breakouts (rules and backtest in
  scripts/common/move_lists.py); Confirmed and Consistent: /confirmed_uptrends, /sma30_holds.
- /top_movers: the biggest moves over a chosen window.
- Pullbacks: /good_buys (a card's own dip) and /set_dips (its whole set falling with it), both
  from query_support.build_pullback_sql; /small_dips, a short pause in a strong uptrend.
- /time_to_buy, /product_signals: the older signal lists.

api.py's list_counts() calls the nine list routes by name to count them for the desktop menu,
and its daily track record (TRACKED_LISTS) records their picks.
"""

from fastapi import APIRouter, HTTPException

from scripts.dashboards.catalog_routes import _filter_browse_set_rows
from scripts.dashboards.query_support import (
    build_metadata_cte,
    build_pullback_sql,
    category_config,
    gap_scaled_threshold,
    prices_from,
    product_signal_from,
    PULLBACK_MIN_PRICE,
    q,
    screener_snapshot_from,
)

router = APIRouter()


PULLBACK_COLUMNS = """
          latest_date, groupId, groupName, productId, productName, imageUrl, rarity, number,
          productClass, productKind, subTypeName, latest_price, high_90d,
          roc_7d_pct, roc_30d_pct, roc_90d_pct, roc_365d_pct, roc_since_release_pct,
          recent_distinct_prices_30d, price_vs_sma30_pct, price_vs_sma90_pct, trend_score,
          off_high_pct, sma7_off_high_pct, band_median_30d_pct, vs_band_pts,
          set_median_30d_pct, vs_set_pts, pullback_kind
"""


# ---- Small Dips: a short pause in a strong uptrend --------------------------------------
#
# Agreed with the owner 2026-10-21. A card that has risen for months and pauses for a few days
# drops off the streak lists (one day below its 30-day average resets them) and is too strong
# for Pullbacks, so this list catches it: clearly rising over 90 days and up over the year,
# still above its 90-day average, but now a little below its recent high, back near its 30-day
# average and down this week.
#
# Reworked 2026-12-05 (owner) after a backtest (picks since Feb 2026, top 25 a day, share up 15%+
# after 180 days): ranked by the biggest 90-day gain it did worse than the market (44% vs 65%),
# because cards up 60%+ kept falling (25%). Leaving those out and ranking by the smoothest climb
# (smallest dip in the 90 days before the last 10, the screener snapshot's
# move_climb_drawdown_pct) gave 67%, with 4% losing 20%+: about the market, at low risk.
# Consistent Movers did better (85%), and the apps say so.
SMALL_DIP_MIN_PRICE = 5.0


SMALL_DIP_MIN_90D_PCT = 15.0  # the uptrend: at least +15% over 90 days


SMALL_DIP_MAX_90D_PCT = 60.0  # bigger run-ups tended to keep falling after the dip


SMALL_DIP_OFF_HIGH_PCT = (3.0, 12.0)  # a small dip: 3-12% below the 90-day high


SMALL_DIP_VS_SMA30_PCT = (-6.0, 1.0)  # back near its 30-day average


SMALL_DIP_MIN_PRICE_CHANGES_30D = 6


# --- Starting to move: Early Movers, Under the Radar, Breakouts ------------------------------
#
# Rules rewritten 2026-12-03 from the owner's descriptions (scripts/common/move_lists.py has
# them, with the backtest). The nightly screener snapshot (build_screener_snapshot.py) applies
# them and stores, per printing, <list>_default_flag/_rank and the move_* figures, so these
# routes only read it. The old per-request settings (days_required, min_7d_pct, ...) are gone:
# nothing used anything but the defaults.
_MOVE_LIST_COLUMNS = """
    productId, groupId, subTypeName, groupName, productName, imageUrl, rarity, number, productKind,
    latest_price, roc_7d_pct, roc_30d_pct, last_change_date, hold_days, cross_date,
    move_drawdown_90d_pct AS drawdown_90d_pct,  -- Consistent Movers: deepest dip below its high in 90 days
    move_changes_30d AS changes_30d,      -- price changes in 30 days (how much it trades)
    move_base_price AS base_price,        -- Early Movers: the flat base it lifted off
    move_lift_pct AS lift_pct,            -- Early Movers: % above that base
    move_roc_90d_pct AS roc_90d_pct,      -- % up over 90 days (Under the Radar: small)
    move_rise_14d_pct AS rise_14d_pct,    -- Under the Radar: % up in the last 14 days
    move_days_since_early AS days_since_early,  -- Confirmed Movers: days since it was an Early Mover
    move_rise_30d_pct AS rise_30d_pct,    -- Confirmed Movers: % up in 30 days
    move_from_high_pct AS from_high_pct,  -- Confirmed Movers: % below its 10-day high
    move_jump_3d_pct AS jump_3d_pct,      -- Breakouts: % up in the last 3 days
    move_prior_high_90d AS prior_high_90d,
    move_breakout_pct AS breakout_pct     -- Breakouts: % above the earlier 90-day high
"""


@router.get("/product_signals")
def product_signals(limit: int = 500, min_price: float = 0.0, category_id: int = 3):
    """Raw rows of the nightly product signal snapshot, strongest trend first. No page uses it today; kept for scripts and checks."""
    limit = max(1, min(limit, 5000))
    category = category_config(category_id)

    sql = f"""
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
      latest_price,
      roc_7d_pct,
      roc_30d_pct,
      roc_90d_pct,
      roc_365d_pct,
      price_vs_sma30_pct,
      price_vs_sma90_pct,
      breakout_90d_flag,
      acceleration_7d_vs_30d,
      trend_score
    FROM {product_signal_from(category.category_id)}
    WHERE latest_price >= {min_price}
      AND COALESCE(productKind, '') <> 'excluded'
    ORDER BY trend_score DESC, roc_30d_pct DESC, latest_price DESC
    LIMIT {limit}
    """
    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


def pullback_rows(
    dip: str,
    limit: int,
    min_price: float,
    max_price: float | None,
    exclude_prize_packs: bool,
    product_kind: str | None,
    category_id: int,
) -> dict:
    """Pullbacks of one kind (dip='own' or 'set'); rules in query_support.build_pullback_sql.
    Reads the day's product signal snapshot.

    'own' (Pullbacks): furthest behind similar cards first.
    'set' (Whole-set Dips): grouped by set, the set with the most cards on the list first, then
    each set's cards by how far they are off their 90-day high. Since 2026-12-07 this list is a
    market picture ("which sets are cooling off"), not a shopping list: in past prices its picks
    kept falling (37% up 15%+ after 180 days, against 65% for any card), so grouping by set
    shows the sliding sets at a glance. The old order was `vs_band_pts ASC, latest_price DESC`.
    """
    limit = max(1, min(limit, 5000))
    min_price = max(0.0, min_price)
    price_filter = f"AND latest_price >= {min_price}"
    if max_price is not None:
        price_filter += f" AND latest_price <= {max(0.0, max_price)}"
    if exclude_prize_packs:
        price_filter += " AND lower(COALESCE(groupName, '')) NOT LIKE '%prize pack%'"
    category = category_config(category_id)
    source = product_signal_from(category.category_id)
    day = f"""(SELECT * FROM {source}
             WHERE categoryId = {category.category_id}
               AND latest_date = (SELECT MAX(latest_date) FROM {source} WHERE categoryId = {category.category_id}))"""
    pullbacks = build_pullback_sql(day, "sealed" if product_kind == "sealed" else "card", category.category_id)
    if dip == "set":
        # Count each set's cards after the price filters, so the order matches what is shown.
        order = "COUNT(*) OVER (PARTITION BY groupId) DESC, groupName, off_high_pct DESC, latest_price DESC"
    else:
        order = "vs_band_pts ASC, latest_price DESC"
    sql = f"""
        SELECT {PULLBACK_COLUMNS}
        FROM ({pullbacks}) pb
        WHERE pullback_kind = '{'set' if dip == 'set' else 'own'}'
          {price_filter}
        ORDER BY {order}
        LIMIT {limit}
    """
    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


@router.get("/good_buys")
def good_buys(
    limit: int = 250,
    min_price: float = PULLBACK_MIN_PRICE,
    max_price: float | None = None,
    exclude_prize_packs: bool = False,
    product_kind: str | None = None,
    category_id: int = 3,
):
    """Pullbacks: cards dropping on their own while the market around them isn't
    (query_support.build_pullback_sql). Cards whose whole set is falling are in /set_dips."""
    return pullback_rows("own", limit, min_price, max_price, exclude_prize_packs, product_kind, category_id)


@router.get("/small_dips")
def small_dips(
    limit: int = 250,
    min_price: float = SMALL_DIP_MIN_PRICE,
    max_price: float | None = None,
    product_kind: str | None = None,
    category_id: int = 3,
):
    """Cards in a strong uptrend that have pulled back a little (see the comment above)."""
    limit = max(1, min(limit, 5000))
    kind = "sealed" if product_kind == "sealed" else "card"
    price_filter = f"AND latest_price >= {max(0.0, min_price)}"
    if max_price is not None:
        price_filter += f" AND latest_price <= {max(0.0, max_price)}"
    category = category_config(category_id)
    source = product_signal_from(category.category_id)
    off_lo, off_hi = SMALL_DIP_OFF_HIGH_PCT
    sma_lo, sma_hi = SMALL_DIP_VS_SMA30_PCT
    # The climb's smoothness comes from the screener snapshot; without it the list still works,
    # ranked by the 90-day gain alone.
    try:
        screener = screener_snapshot_from(category.category_id)
        climb_join = f"""LEFT JOIN (SELECT productId, groupId, subTypeName, move_climb_drawdown_pct FROM {screener}
                                    WHERE latest_date = (SELECT MAX(latest_date) FROM {screener})) sc
                         USING (productId, groupId, subTypeName)"""
        climb_col = "sc.move_climb_drawdown_pct"
    except HTTPException:
        climb_join, climb_col = "", "CAST(NULL AS DOUBLE)"
    sql = f"""
        WITH day AS (
          SELECT *, (1 - latest_price / NULLIF(GREATEST(high_90d, latest_price), 0)) * 100 AS off_high_pct
          FROM {source}
          WHERE categoryId = {category.category_id}
            AND latest_date = (SELECT MAX(latest_date) FROM {source} WHERE categoryId = {category.category_id})
            AND productKind = '{kind}'
        )
        SELECT latest_date, groupId, groupName, productId, productName, imageUrl, rarity, number,
               productClass, productKind, subTypeName, latest_price, high_90d, off_high_pct,
               roc_7d_pct, roc_30d_pct, roc_90d_pct, roc_365d_pct, price_vs_sma30_pct,
               price_vs_sma90_pct, recent_distinct_prices_30d, trend_score,
               {climb_col} AS climb_drawdown_pct  -- deepest dip during the climb (smaller = smoother)
        FROM day
        {climb_join}
        WHERE roc_90d_pct >= {SMALL_DIP_MIN_90D_PCT}
          AND roc_90d_pct <= {SMALL_DIP_MAX_90D_PCT}
          AND roc_365d_pct > 0
          AND price_vs_sma90_pct > 0
          AND off_high_pct BETWEEN {off_lo} AND {off_hi}
          AND price_vs_sma30_pct BETWEEN {sma_lo} AND {sma_hi}
          AND roc_7d_pct <= 0
          AND COALESCE(recent_distinct_prices_30d, 0) >= {SMALL_DIP_MIN_PRICE_CHANGES_30D}
          {price_filter}
        ORDER BY climb_drawdown_pct ASC NULLS LAST, roc_90d_pct DESC
        LIMIT {limit}
    """
    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


@router.get("/set_dips")
def set_dips(
    limit: int = 250,
    min_price: float = PULLBACK_MIN_PRICE,
    max_price: float | None = None,
    exclude_prize_packs: bool = False,
    product_kind: str | None = None,
    category_id: int = 3,
):
    """Whole-set dips: cards that pass the Pullbacks rules but whose set is falling with them."""
    return pullback_rows("set", limit, min_price, max_price, exclude_prize_packs, product_kind, category_id)


@router.get("/time_to_buy")
def time_to_buy(
    limit: int = 250,
    min_price: float = 5.0,
    lookback_days: int = 10,
    min_recent_observations: int = 10,
    min_recent_distinct_prices_30d: int = 10,
    max_variance_to_current_pct: float = 10.0,
    max_30d_pct: float = 0.0,
    max_90d_pct: float = 0.0,
    group_id: int | None = None,
    product_kind: str | None = None,
    filters: str | None = None,
    category_id: int = 3,
):
    """Older "Time to Buy" screener for one set: cards trading flat near their recent level, not rising.

    No page uses it since 2026-10-31 (docs/api_routes.md); the route is kept for now. Needs
    group_id (empty answer without it). A card qualifies when it has enough recent readings and
    distinct prices, trades at or below its 30-day average, its prices over the last
    lookback_days stay within max_variance_to_current_pct of today's, and its 30- and 90-day
    changes are at most max_30d_pct / max_90d_pct (0 = not up). Steadiest first.
    """
    limit = max(1, min(limit, 5000))
    lookback_days = max(5, min(lookback_days, 30))
    min_recent_observations = max(3, min(min_recent_observations, lookback_days))
    min_recent_distinct_prices_30d = max(2, min(min_recent_distinct_prices_30d, 30))
    if group_id is None:
        return {"columns": [], "rows": [], "available_filters": ["all"]}
    category = category_config(category_id)
    signal_source = product_signal_from(category.category_id)
    price_source = prices_from(category.category_id)
    metadata_cte = build_metadata_cte(category.category_id, include_classification=True, cte_name="metadata")
    product_kind_filter = ""
    group_filter = ""
    if product_kind in {"card", "sealed"}:
        product_kind_filter = f"AND COALESCE(m.productKind, s.productKind, '') = '{product_kind}'"
    if group_id is not None:
        group_filter = f"AND s.groupId = {int(group_id)}"

    sql = f"""
    WITH latest_signal AS (
      SELECT
        latest_date,
        productId,
        groupId,
        subTypeName,
        productKind,
        latest_price,
        latest_sma30,
        roc_7d_pct,
        roc_30d_pct,
        roc_90d_pct,
        price_vs_sma30_pct,
        recent_distinct_prices_30d
      FROM {signal_source}
      WHERE categoryId = {category.category_id}
        AND latest_date = (SELECT MAX(latest_date) FROM {signal_source})
        AND latest_price >= {min_price}
        AND latest_sma30 IS NOT NULL
        AND latest_price <= latest_sma30
        AND COALESCE(roc_30d_pct, 0) <= {max_30d_pct}
        AND COALESCE(roc_90d_pct, 0) <= {max_90d_pct}
        AND COALESCE(recent_distinct_prices_30d, 0) >= {min_recent_distinct_prices_30d}
    ),
    recent_window AS (
      SELECT
        p.productId,
        p.groupId,
        p.subTypeName,
        COUNT(*) AS recent_observations,
        COUNT(DISTINCT p.date) AS recent_days,
        MIN(p.marketPrice) AS recent_low,
        MAX(p.marketPrice) AS recent_high,
        AVG(p.marketPrice) AS recent_avg
      FROM {price_source} p
      JOIN latest_signal s
        ON p.productId = s.productId
       AND p.groupId = s.groupId
       AND p.subTypeName = s.subTypeName
      WHERE p.categoryId = {category.category_id}
        AND p.marketPrice IS NOT NULL
        AND p.date >= s.latest_date - INTERVAL {lookback_days - 1} DAY
      GROUP BY p.productId, p.groupId, p.subTypeName
    ),
    {metadata_cte}
    SELECT
      s.latest_date,
      s.groupId,
      COALESCE(m.groupName, 'Unknown Group') AS groupName,
      s.productId,
      COALESCE(m.productName, 'productId ' || CAST(s.productId AS VARCHAR)) AS productName,
      m.imageUrl,
      m.rarity,
      m.number,
      COALESCE(m.productClass, '') AS productClass,
      COALESCE(m.productKind, '') AS productKind,
      s.subTypeName,
      s.latest_price,
      s.latest_sma30,
      s.roc_7d_pct,
      s.roc_30d_pct,
      s.roc_90d_pct,
      s.price_vs_sma30_pct,
      s.recent_distinct_prices_30d,
      rw.recent_observations,
      rw.recent_days,
      rw.recent_low,
      rw.recent_high,
      rw.recent_avg,
      ((rw.recent_high - rw.recent_low) / NULLIF(s.latest_price, 0)) * 100.0 AS recent_range_pct,
      GREATEST(
        ABS(((rw.recent_high / NULLIF(s.latest_price, 0)) - 1) * 100.0),
        ABS(((rw.recent_low / NULLIF(s.latest_price, 0)) - 1) * 100.0)
      ) AS variance_to_current_pct
    FROM latest_signal s
    JOIN recent_window rw
      ON rw.productId = s.productId
     AND rw.groupId = s.groupId
     AND rw.subTypeName = s.subTypeName
    LEFT JOIN metadata m
      ON m.productId = s.productId
     AND m.groupId = s.groupId
    WHERE rw.recent_observations >= {min_recent_observations}
      AND GREATEST(
        ABS(((rw.recent_high / NULLIF(s.latest_price, 0)) - 1) * 100.0),
        ABS(((rw.recent_low / NULLIF(s.latest_price, 0)) - 1) * 100.0)
      ) <= {max_variance_to_current_pct}
      {product_kind_filter}
      {group_filter}
    ORDER BY variance_to_current_pct ASC, s.roc_90d_pct ASC, s.latest_price DESC
    LIMIT {limit}
    """
    cols, rows = q(sql)
    available_filters = ["all"]
    if product_kind != "sealed":
        rows, available_filters = _filter_browse_set_rows(cols, rows, filters)
    return {"columns": cols, "rows": rows, "available_filters": available_filters}


@router.get("/top_movers")
def top_movers(
    days: int = 30,
    limit: int = 200,
    min_prior: float = 5.0,
    min_signal_days: int = 4,
    min_daily_move_pct: float = 1.0,
    min_recent_observations: int = 5,
    min_recent_distinct_prices: int = 4,
    recent_variation_window_days: int = 14,
    require_recent_change: bool = True,
    recent_change_within_days: int = 3,
    min_gain_pct: float = 15.0,
    product_kind: str | None = None,
    category_id: int = 3,
):
    """Top Movers: the biggest 30-day gains among cards that really trade.

    A leaderboard to look at, not a buy list (owner, 2026-12-04): in a backtest since 2026-02 its
    top picks beat the market for 1-2 months, then did worse than a random card by 6 months, and
    the 60%+ gainers faded most. The apps say so and tag 60%+ rows.

    Only gains of min_gain_pct or more are listed (default 15%, about what fees take). This was
    added 2026-12-04 so the sealed list stops filling with products up 3-5%; pass min_gain_pct=-1000
    for the old behavior.

    A card needs a prior price of at least min_prior, enough days with a signal, enough recent
    readings and distinct prices (so one odd sale can't make a mover), and, by default, a price
    change in the last few days. Activity bars are lowered when the feed missed days
    (gap_scaled_threshold).

    Fast path: with the default window (30 days, 1% daily move, 14-day variation window) it reads
    the precomputed top_mover_* columns of the product signal snapshot. Any other window runs the
    full query over raw prices, which takes seconds. Sorted by 30-day change.
    """
    category = category_config(category_id)
    min_recent_observations = max(2, min(min_recent_observations, 30))
    min_recent_distinct_prices = max(2, min(min_recent_distinct_prices, 15))
    recent_variation_window_days = max(3, min(recent_variation_window_days, 30))
    # Lower the activity bars when the feed has missing days (see gap_scaled_threshold).
    # Signal days are counted over days + 7; readings and distinct prices over the
    # recent-variation window.
    min_signal_days = gap_scaled_threshold(min_signal_days, days + 7, category.category_id)
    min_recent_observations = gap_scaled_threshold(min_recent_observations, recent_variation_window_days, category.category_id)
    min_recent_distinct_prices = gap_scaled_threshold(min_recent_distinct_prices, recent_variation_window_days, category.category_id)
    use_snapshot = (
        days == 30
        and abs(min_daily_move_pct - 1.0) < 1e-9
        and recent_variation_window_days == 14
    )

    if use_snapshot:
        product_kind_filter = ""
        if product_kind in {"card", "sealed"}:
            product_kind_filter = f"AND productKind = '{product_kind}'"
        sql = f"""
        SELECT
            productId,
            subTypeName,
            groupId,
            groupName,
            productName,
            imageUrl,
            rarity,
            number,
            productClass,
            productKind,
            latest_price AS p_now,
            price_30d AS p_prior,
            roc_30d_pct AS roc_pct,
            top_mover_signal_days AS signal_days,
            top_mover_recent_observations AS recent_observations,
            top_mover_recent_distinct_prices AS recent_distinct_prices,
            top_mover_recent_points AS recent_points,
            top_mover_last_change_date AS last_change_date
        FROM {product_signal_from(category.category_id)}
        WHERE categoryId = {category.category_id}
          AND latest_date = (SELECT MAX(latest_date) FROM {product_signal_from(category.category_id)})
          AND latest_price IS NOT NULL
          AND price_30d IS NOT NULL
          AND price_30d >= {min_prior}
          AND roc_30d_pct >= {float(min_gain_pct)}
          AND COALESCE(top_mover_signal_days, 0) >= {min_signal_days}
          AND COALESCE(top_mover_recent_observations, 0) >= {min_recent_observations}
          AND COALESCE(top_mover_recent_distinct_prices, 0) >= {min_recent_distinct_prices}
          {product_kind_filter}
          AND (
            NOT {1 if require_recent_change else 0}
            OR (
              top_mover_last_change_date IS NOT NULL
              AND top_mover_last_change_date >= latest_date - INTERVAL {recent_change_within_days} DAY
            )
          )
        ORDER BY
          roc_30d_pct DESC,
          top_mover_recent_distinct_prices DESC,
          top_mover_signal_days DESC,
          latest_price DESC
        LIMIT {limit}
        """
        cols, rows = q(sql)
        return {"columns": cols, "rows": rows}

    price_source = prices_from(category.category_id)
    product_kind_filter = ""
    if product_kind in {"card", "sealed"}:
        product_kind_filter = f"AND m.productKind = '{product_kind}'"
    metadata_cte = build_metadata_cte(category.category_id, include_classification=True, cte_name="metadata")

    sql = f"""
    WITH d AS (
        SELECT MAX(date) AS max_date
        FROM {price_source}
        WHERE categoryId = {category.category_id}
          AND marketPrice IS NOT NULL
    ),
    base AS (
        SELECT
            productId,
            subTypeName,
            groupId,
            MAX(CASE WHEN date = (SELECT max_date FROM d) THEN marketPrice END) AS p_now,
            MAX(CASE WHEN date <= (SELECT max_date FROM d) - INTERVAL {days} DAY THEN marketPrice END) AS p_prior
        FROM {price_source}
        WHERE categoryId = {category.category_id}
          AND marketPrice IS NOT NULL
        GROUP BY groupId, productId, subTypeName
    ),
    recent_changes AS (
        SELECT
            groupId,
            productId,
            subTypeName,
            date,
            marketPrice,
            LAG(marketPrice) OVER (
                PARTITION BY groupId, productId, subTypeName
                ORDER BY date
            ) AS prev_price
        FROM {price_source}
        WHERE categoryId = {category.category_id}
          AND marketPrice IS NOT NULL
          AND date >= (SELECT max_date FROM d) - INTERVAL {days + 7} DAY
    ),
    activity AS (
        SELECT
            groupId,
            productId,
            subTypeName,
            COUNT(*) FILTER (
                WHERE prev_price IS NOT NULL
                  AND prev_price > 0
                  AND ((marketPrice / prev_price) - 1) * 100 >= {min_daily_move_pct}
            ) AS signal_days,
            COUNT(*) FILTER (WHERE prev_price IS NOT NULL) AS observed_changes
        FROM recent_changes
        GROUP BY groupId, productId, subTypeName
    ),
    recent_variation AS (
        SELECT
            groupId,
            productId,
            subTypeName,
            COUNT(*) FILTER (
                WHERE date >= (SELECT max_date FROM d) - INTERVAL {recent_variation_window_days} DAY
            ) AS recent_observations,
            COUNT(DISTINCT marketPrice) FILTER (
                WHERE date >= (SELECT max_date FROM d) - INTERVAL {recent_variation_window_days} DAY
            ) AS recent_distinct_prices
        FROM recent_changes
        GROUP BY groupId, productId, subTypeName
    ),
    latest_rows AS (
        SELECT
            groupId,
            productId,
            subTypeName,
            date,
            marketPrice,
            ROW_NUMBER() OVER (
                PARTITION BY groupId, productId, subTypeName
                ORDER BY date DESC
            ) AS rn
        FROM {price_source}
        WHERE categoryId = {category.category_id}
          AND marketPrice IS NOT NULL
    ),
    latest_window AS (
        SELECT
            groupId,
            productId,
            subTypeName,
            COUNT(*) FILTER (WHERE rn <= 3) AS recent_points,
            COUNT(DISTINCT marketPrice) FILTER (WHERE rn <= 3) AS recent_distinct_prices
        FROM latest_rows
        GROUP BY groupId, productId, subTypeName
    ),
    recent_activity AS (
        SELECT
            groupId,
            productId,
            subTypeName,
            MAX(date) FILTER (
                WHERE prev_price IS NOT NULL
                  AND marketPrice IS NOT NULL
                  AND prev_price IS NOT NULL
                  AND marketPrice <> prev_price
            ) AS last_change_date
        FROM recent_changes
        GROUP BY groupId, productId, subTypeName
    ),
    {metadata_cte}
    SELECT
        b.productId,
        b.subTypeName,
        b.groupId,
        m.groupName,
        m.productName,
        m.imageUrl,
        m.rarity,
        m.number,
        m.productClass,
        m.productKind,
        b.p_now,
        b.p_prior,
        (b.p_now / b.p_prior - 1) * 100 AS roc_pct,
        a.signal_days,
        rv.recent_observations,
        rv.recent_distinct_prices,
        lw.recent_points,
        ra.last_change_date
    FROM base b
    LEFT JOIN activity a
      ON a.productId = b.productId
     AND a.subTypeName = b.subTypeName
     AND a.groupId = b.groupId
    LEFT JOIN recent_variation rv
      ON rv.productId = b.productId
     AND rv.subTypeName = b.subTypeName
     AND rv.groupId = b.groupId
    LEFT JOIN latest_window lw
      ON lw.productId = b.productId
     AND lw.subTypeName = b.subTypeName
     AND lw.groupId = b.groupId
    LEFT JOIN recent_activity ra
      ON ra.productId = b.productId
     AND ra.subTypeName = b.subTypeName
     AND ra.groupId = b.groupId
    LEFT JOIN metadata m
      ON m.productId = b.productId
     AND m.groupId = b.groupId
    WHERE b.p_now IS NOT NULL
      AND b.p_prior IS NOT NULL
      AND b.p_prior >= {min_prior}
      AND (b.p_now / b.p_prior - 1) * 100 >= {float(min_gain_pct)}
      AND COALESCE(a.signal_days, 0) >= {min_signal_days}
      AND COALESCE(rv.recent_observations, 0) >= {min_recent_observations}
      AND COALESCE(rv.recent_distinct_prices, 0) >= {min_recent_distinct_prices}
      {product_kind_filter}
      AND (
        NOT {1 if require_recent_change else 0}
        OR (
          ra.last_change_date IS NOT NULL
          AND ra.last_change_date >= (SELECT max_date FROM d) - INTERVAL {recent_change_within_days} DAY
        )
      )
    ORDER BY
      roc_pct DESC,
      rv.recent_distinct_prices DESC,
      a.signal_days DESC,
      b.p_now DESC
    LIMIT {limit}
    """

    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


def _move_list(key: str, limit: int, product_kind: str | None, category_id: int) -> dict:
    """One "Starting to move" list from the screener snapshot, in its own rank order.

    key: early_uptrends, under_the_radar, breakouts, confirmed_uptrends (Confirmed Movers, the
    step after Early Movers) or sma30_holds (Consistent Movers, clean 90-day trends). Empty
    when the snapshot isn't built.
    """
    category = category_config(category_id)
    limit = max(1, min(limit, 1000))
    try:
        source = screener_snapshot_from(category.category_id)
    except HTTPException:
        return {"columns": [], "rows": []}
    kind_filter = f"AND productKind = '{product_kind}'" if product_kind in {"card", "sealed"} else ""
    sql = f"""
    SELECT {_MOVE_LIST_COLUMNS}
    FROM {source}
    WHERE categoryId = {category.category_id}
      AND latest_date = (SELECT MAX(latest_date) FROM {source})
      AND {key}_default_flag = 1
      {kind_filter}
    ORDER BY {key}_default_rank
    LIMIT {limit}
    """
    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


@router.get("/breakouts")
def breakouts(limit: int = 200, product_kind: str | None = None, category_id: int = 3):
    """Breakouts: a sudden jump to a new 90-day high after a calm month (move_lists.py).

    Biggest 3-day jump first (jump_3d_pct).
    """
    return _move_list("breakouts", limit, product_kind, category_id)


@router.get("/sma30_holds")
def sma30_holds(limit: int = 200, product_kind: str | None = None, category_id: int = 3):
    """Consistent Movers: clean 90-day trends, the long-hold list (move_lists.compute).

    Reworked 2026-12-04: the old rule (30+ days above the 30-day average, longest first) put
    year-long grinders on top. Smoothest first (smallest 90-day dip, then biggest 90-day rise);
    hold_days and cross_date still say how long it has stayed above its 30-day average.
    """
    return _move_list("sma30_holds", limit, product_kind, category_id)


@router.get("/confirmed_uptrends")
def confirmed_uptrends(limit: int = 200, product_kind: str | None = None, category_id: int = 3):
    """Confirmed Movers: former Early Movers still holding their move (move_lists.compute_confirmed).

    Reworked 2026-12-03: the old rule (a 5+ day bullish streak, longest first) matched about
    6,000 cards and showed only those rising for 7+ months. Steadiest first (closest to the
    10-day high, then the biggest 30-day rise); days_since_early says when it was an Early Mover.
    """
    return _move_list("confirmed_uptrends", limit, product_kind, category_id)


@router.get("/under_the_radar")
def under_the_radar(limit: int = 200, product_kind: str | None = None, category_id: int = 3):
    """Under the Radar: rarely traded cards, nearly flat for 90 days, now rising (move_lists.py).

    Biggest 14-day rise first (rise_14d_pct).
    """
    return _move_list("under_the_radar", limit, product_kind, category_id)


@router.get("/early_uptrends")
def early_uptrends(limit: int = 200, product_kind: str | None = None, category_id: int = 3):
    """Early Movers: flat for a month or more, now lifting off that base (move_lists.py).

    Most traded first; lift_pct is the rise above the base price.
    """
    return _move_list("early_uptrends", limit, product_kind, category_id)
