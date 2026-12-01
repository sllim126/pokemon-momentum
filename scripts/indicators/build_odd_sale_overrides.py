"""Nightly step: find days whose market price is a single odd sale, before the snapshots run.

Writes <slug>_odd_sale_overrides: one row per ignored day (productId, subTypeName, date,
raw_price = TCGplayer's market price, clean_price = the last good price held instead). The rule
is in scripts/common/odd_sales.py. Raw prices are never changed; the snapshot builders read
prices through price_views.cleaned_prices_by_current_group, which applies these rows.

Only printings whose highest price is over 2.5x their lowest are checked (no other printing can
have a suspicious level). The whole history
is re-checked each night, because a new day can only ever extend an episode.

    python scripts/indicators/build_odd_sale_overrides.py --category-id 3

Needs the DuckDB write lock (the nightly stops the site first).
"""

import argparse
import sys
import time
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.common.category_config import get_category_config
from scripts.common.duckdb_settings import connect_capped
from scripts.common.odd_sales import MIN_SPREAD_TO_CHECK, clean_prices


PROCESSED_DIR = "/app/data/processed"
DB_PATH = f"{PROCESSED_DIR}/prices_db.duckdb"
FETCH_ROWS = 200_000


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Find odd-sale days and write the overrides table.")
    parser.add_argument("--category-id", type=int, default=3, help="Category ID. Default: 3 (Pokemon).")
    return parser.parse_args()


def build_overrides(con, category_id: int) -> list[tuple]:
    """Rows (productId, subTypeName, date, raw_price, clean_price) for every ignored day."""
    cursor = con.execute(
        f"""
        WITH spread AS (
            SELECT productId, subTypeName
            FROM pokemon_prices
            WHERE categoryId = {int(category_id)} AND marketPrice > 0
            GROUP BY productId, subTypeName
            HAVING MAX(marketPrice) > {MIN_SPREAD_TO_CHECK} * MIN(marketPrice)
        )
        SELECT p.productId, p.subTypeName, p.date, p.marketPrice, p.lowPrice, p.midPrice
        FROM pokemon_prices p
        JOIN spread USING (productId, subTypeName)
        WHERE p.categoryId = {int(category_id)}
        ORDER BY p.productId, p.subTypeName, p.date
        """
    )
    out: list[tuple] = []
    key, days = None, []

    def finish():
        if not days:
            return
        raw = {day["date"]: day["market"] for day in days}
        for day, clean in clean_prices(days).items():
            if clean is not None:
                out.append((key[0], key[1], day, raw[day], clean))

    while True:
        chunk = cursor.fetchmany(FETCH_ROWS)
        if not chunk:
            break
        for product_id, sub_type, day, market, low, mid in chunk:
            if (product_id, sub_type) != key:
                finish()
                key, days = (product_id, sub_type), []
            days.append({"date": day, "market": market, "low": low, "mid": mid})
    finish()
    return out


def main() -> int:
    args = parse_args()
    category = get_category_config(args.category_id)
    table = category.odd_sale_overrides_table
    con = connect_capped(DB_PATH)
    started = time.monotonic()
    rows = build_overrides(con, category.category_id)
    checked_in = time.monotonic() - started
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {table} (
            productId BIGINT, subTypeName VARCHAR, date DATE, raw_price DOUBLE, clean_price DOUBLE
        )
        """
    )
    if rows:
        # One bulk insert from a DataFrame: executemany took about 12 minutes for 130,000 rows.
        frame = pd.DataFrame(rows, columns=["productId", "subTypeName", "date", "raw_price", "clean_price"])
        con.register("odd_sale_rows", frame)
        con.execute(f"INSERT INTO {table} SELECT * FROM odd_sale_rows")
        con.unregister("odd_sale_rows")
    printings, latest_ignored = con.execute(
        f"""
        SELECT COUNT(DISTINCT (productId, subTypeName)),
               COUNT(*) FILTER (WHERE date = (SELECT MAX(date) FROM pokemon_prices WHERE categoryId = ?))
        FROM {table}
        """,
        [category.category_id],
    ).fetchone()
    con.close()
    print(f"Category: {category.label} ({category.category_id})")
    print(f"DuckDB table: {table}")
    print(f"Ignored days: {len(rows)} across {printings} printings; {latest_ignored} ignored on the latest day")
    print(f"Checked in {checked_in:.0f} s, written in {time.monotonic() - started - checked_in:.0f} s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
