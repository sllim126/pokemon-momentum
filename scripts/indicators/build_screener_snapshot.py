"""Screener snapshot: precomputed flags and ranks for the slower screener lists.

Built from the product signal snapshot (which must exist first). Adds the default
Pullbacks (good_buys) flag and rank, the "Starting to move" lists' flags, ranks and figures
(Early Movers, Under the Radar, Breakouts), Confirmed and Consistent Movers' flags, ranks and figures
(rules in scripts/common/move_lists.py, columns move_*), recent-lift and 7-day price-floor fields, so those lists read prepared rows instead
of recomputing them.
The recent readings come from price_views.cleaned_prices_by_current_group, so they use the same
cleaned prices (single odd sales taken out) as the product signal snapshot.
"""

import argparse
import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.common import move_lists
from scripts.common.category_config import get_category_config
from scripts.common.duckdb_settings import connect_capped
from scripts.common.price_views import cleaned_prices_by_current_group
from scripts.dashboards.query_support import build_pullback_sql


EXTRACTED_DIR = "/app/data/extracted"
PROCESSED_DIR = "/app/data/processed"
DB_PATH = f"{PROCESSED_DIR}/prices_db.duckdb"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build the per-product screener helper snapshot for a category."
    )
    parser.add_argument(
        "--category-id",
        type=int,
        default=3,
        help="Category ID to snapshot. Default: 3 (Pokemon).",
    )
    return parser.parse_args()


def move_list_frame(con: duckdb.DuckDBPyConnection, prices: str, category_id: int, latest_date) -> pd.DataFrame:
    """Early Movers / Under the Radar / Breakouts / Confirmed Movers for latest_date, one row per printing.

    Reads the last move_lists.CONFIRMED_WINDOW_DAYS days of cleaned prices (plus 60 more, so a
    price set before the window still carries forward into it), lays them out one column per
    calendar day with the last price carried over days without a reading, and runs
    move_lists.compute and compute_confirmed (about 15 s for the English market).
    """
    first_day = pd.Timestamp(latest_date) - pd.Timedelta(days=move_lists.CONFIRMED_WINDOW_DAYS + 60)
    rows = con.execute(
        f"""
        SELECT productId, groupId, subTypeName, date, marketPrice
        FROM {prices}
        WHERE categoryId = ? AND marketPrice IS NOT NULL AND date > ? AND date <= ?
        """,
        [category_id, first_day.date(), latest_date],
    ).df()
    keys = ["productId", "groupId", "subTypeName"]
    if rows.empty:
        return pd.DataFrame(columns=keys)
    rows["date"] = pd.to_datetime(rows["date"])
    wide = rows.pivot_table(index=keys, columns="date", values="marketPrice", aggfunc="last")
    calendar = pd.date_range(first_day + pd.Timedelta(days=1), pd.Timestamp(latest_date), freq="D")
    wide = wide.reindex(columns=calendar).ffill(axis=1).iloc[:, -move_lists.CONFIRMED_WINDOW_DAYS:]
    matrix = wide.to_numpy()
    out = move_lists.compute(matrix[:, -move_lists.WINDOW_DAYS:])
    confirmed = move_lists.compute_confirmed(matrix)
    frame = wide.index.to_frame(index=False)
    frame["early_uptrends_default_flag"] = out["early"].astype(int)
    frame["early_uptrends_default_rank"] = np.where(out["early"], out["early_rank"], np.nan)
    frame["under_the_radar_default_flag"] = out["radar"].astype(int)
    frame["under_the_radar_default_rank"] = np.where(out["radar"], out["radar_rank"], np.nan)
    frame["breakouts_default_flag"] = out["breakout"].astype(int)
    frame["breakouts_default_rank"] = np.where(out["breakout"], out["breakout_rank"], np.nan)
    frame["sma30_holds_default_flag"] = out["consistent"].astype(int)  # Consistent Movers
    frame["sma30_holds_default_rank"] = np.where(out["consistent"], out["consistent_rank"], np.nan)
    frame["confirmed_uptrends_default_flag"] = confirmed["confirmed"].astype(int)
    frame["confirmed_uptrends_default_rank"] = np.where(confirmed["confirmed"], confirmed["confirmed_rank"], np.nan)
    for name in ("days_since_early", "rise_30d_pct", "from_high_pct"):
        frame[f"move_{name}"] = confirmed[name]
    for name in ("changes_30d", "base_price", "lift_pct", "roc_90d_pct", "rise_14d_pct", "drawdown_90d_pct", "climb_drawdown_pct", "jump_3d_pct", "prior_high_90d", "breakout_pct"):
        frame[f"move_{name}"] = out[name]
    return frame


def main() -> int:
    """Rebuild <slug>_screener_snapshot from the product signal snapshot plus the last few readings of
    each printing, and write its CSV copy. Raises RuntimeError if the product signal snapshot
    doesn't exist yet (run build_product_signal_snapshot.py first).
    """
    args = parse_args()
    category = get_category_config(args.category_id)
    out_csv = f"{EXTRACTED_DIR}/{category.screener_snapshot_csv}"
    table_name = category.screener_snapshot_table
    product_signal_table = category.product_signal_table
    pullback_sql = build_pullback_sql("enriched", category_id=category.category_id)

    con = connect_capped(DB_PATH)
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    if product_signal_table not in tables:
        raise RuntimeError(
            f"{product_signal_table} does not exist. Run scripts/indicators/build_product_signal_snapshot.py first."
        )
    prices = cleaned_prices_by_current_group(con, category.category_id)
    latest_date = con.execute(
        f"SELECT MAX(latest_date) FROM {product_signal_table} WHERE categoryId = ?", [category.category_id]
    ).fetchone()[0]
    con.register("move_lists_today", move_list_frame(con, prices, category.category_id, latest_date))

    con.execute(
        f"""
        CREATE OR REPLACE TABLE {table_name} AS
        WITH latest_snapshot AS (
            SELECT *
            FROM {product_signal_table}
            WHERE categoryId = {category.category_id}
              AND latest_date = (
                SELECT MAX(latest_date)
                FROM {product_signal_table}
                WHERE categoryId = {category.category_id}
              )
        ),
        recent_prices AS (
            SELECT
                productId,
                groupId,
                subTypeName,
                date,
                marketPrice,
                ROW_NUMBER() OVER (
                    PARTITION BY productId, groupId, subTypeName
                    ORDER BY date DESC
                ) AS rn
            FROM {prices}
            WHERE categoryId = {category.category_id}
              AND marketPrice IS NOT NULL
              AND date >= (
                SELECT MAX(latest_date)
                FROM latest_snapshot
              ) - INTERVAL 10 DAY
        ),
        recent_lift AS (
            SELECT
                productId,
                groupId,
                subTypeName,
                MAX(CASE WHEN rn = 1 THEN marketPrice END) AS latest_price_1d,
                MAX(CASE WHEN rn = 2 THEN marketPrice END) AS latest_price_2d,
                MAX(CASE WHEN rn = 3 THEN marketPrice END) AS latest_price_3d,
                COUNT(*) FILTER (WHERE rn <= 3) AS recent_price_points
            FROM recent_prices
            WHERE rn <= 3
            GROUP BY productId, groupId, subTypeName
        ),
        floor_window AS (
            SELECT
                rp.productId,
                rp.groupId,
                rp.subTypeName,
                COUNT(*) AS floor_observations_7d,
                MIN(rp.marketPrice) AS floor_low_7d,
                MAX(rp.marketPrice) AS floor_high_7d,
                AVG(rp.marketPrice) AS floor_avg_7d
            FROM recent_prices rp
            JOIN latest_snapshot s
              ON s.productId = rp.productId
             AND s.groupId = rp.groupId
             AND s.subTypeName = rp.subTypeName
            WHERE rp.date >= s.latest_date - INTERVAL 7 DAY
            GROUP BY rp.productId, rp.groupId, rp.subTypeName
        ),
        enriched AS (
            SELECT
                s.*,
                rl.latest_price_1d,
                rl.latest_price_2d,
                rl.latest_price_3d,
                COALESCE(rl.recent_price_points, 0) AS recent_price_points,
                fw.floor_observations_7d,
                fw.floor_low_7d,
                fw.floor_high_7d,
                fw.floor_avg_7d,
                CASE
                    WHEN s.latest_price IS NULL OR s.latest_price = 0
                      OR fw.floor_high_7d IS NULL OR fw.floor_low_7d IS NULL
                    THEN NULL
                    ELSE GREATEST(
                        ABS(((fw.floor_high_7d / NULLIF(s.latest_price, 0)) - 1) * 100.0),
                        ABS(((fw.floor_low_7d / NULLIF(s.latest_price, 0)) - 1) * 100.0)
                    )
                END AS floor_variance_to_current_pct_7d
            FROM latest_snapshot s
            LEFT JOIN recent_lift rl
              ON rl.productId = s.productId
             AND rl.groupId = s.groupId
             AND rl.subTypeName = s.subTypeName
            LEFT JOIN floor_window fw
              ON fw.productId = s.productId
             AND fw.groupId = s.groupId
             AND fw.subTypeName = s.subTypeName
        ),
        good_buys_ranked AS (
            -- Pullbacks dropping on their own (same rules as /good_buys:
            -- query_support.build_pullback_sql), ranked like that list.
            SELECT
                productId,
                groupId,
                subTypeName,
                ROW_NUMBER() OVER (ORDER BY vs_band_pts ASC, latest_price DESC) AS good_buys_default_rank
            FROM ({pullback_sql}) pb
            WHERE pullback_kind = 'own'
        )
        SELECT
            e.*,
            CASE WHEN gb.good_buys_default_rank IS NULL THEN 0 ELSE 1 END AS good_buys_default_flag,
            gb.good_buys_default_rank,
            -- Starting to move (scripts/common/move_lists.py): flags, ranks and figures.
            COALESCE(mv.early_uptrends_default_flag, 0) AS early_uptrends_default_flag,
            CAST(mv.early_uptrends_default_rank AS INTEGER) AS early_uptrends_default_rank,
            COALESCE(mv.under_the_radar_default_flag, 0) AS under_the_radar_default_flag,
            CAST(mv.under_the_radar_default_rank AS INTEGER) AS under_the_radar_default_rank,
            COALESCE(mv.breakouts_default_flag, 0) AS breakouts_default_flag,
            CAST(mv.breakouts_default_rank AS INTEGER) AS breakouts_default_rank,
            mv.move_changes_30d,
            mv.move_base_price,
            mv.move_lift_pct,
            mv.move_roc_90d_pct,
            mv.move_rise_14d_pct,
            COALESCE(mv.confirmed_uptrends_default_flag, 0) AS confirmed_uptrends_default_flag,
            CAST(mv.confirmed_uptrends_default_rank AS INTEGER) AS confirmed_uptrends_default_rank,
            mv.move_days_since_early,
            COALESCE(mv.sma30_holds_default_flag, 0) AS sma30_holds_default_flag,
            CAST(mv.sma30_holds_default_rank AS INTEGER) AS sma30_holds_default_rank,
            mv.move_drawdown_90d_pct,
            mv.move_climb_drawdown_pct,
            mv.move_rise_30d_pct,
            mv.move_from_high_pct,
            mv.move_jump_3d_pct,
            mv.move_prior_high_90d,
            mv.move_breakout_pct
        FROM enriched e
        LEFT JOIN good_buys_ranked gb
          ON gb.productId = e.productId
         AND gb.groupId = e.groupId
         AND gb.subTypeName = e.subTypeName
        LEFT JOIN move_lists_today mv
          ON mv.productId = e.productId
         AND mv.groupId = e.groupId
         AND mv.subTypeName = e.subTypeName
        """
    )

    con.execute(
        f"""
        COPY (
            SELECT *
            FROM {table_name}
            ORDER BY COALESCE(under_the_radar_default_rank, 999999), COALESCE(good_buys_default_rank, 999999), COALESCE(early_uptrends_default_rank, 999999), trend_score DESC
        ) TO '{out_csv}' WITH (HEADER, DELIMITER ',')
        """
    )

    rows = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    latest = con.execute(f"SELECT MAX(latest_date) FROM {table_name}").fetchone()[0]
    con.close()

    print(f"Category: {category.label} ({category.category_id})")
    print("Wrote:", out_csv)
    print("DuckDB table:", table_name)
    print("Database:", DB_PATH)
    print("Latest date:", latest)
    print("Rows:", rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
