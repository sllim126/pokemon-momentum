"""Price rows with each product under its current set (groupId), for the snapshot builders.

TCGplayer sometimes moves a product to a different set listing (a new groupId) and keeps its
productId: Basic Darkness Energy (Cracked Ice Holo), 599747, moved from 23537 to 24382 on
2025-08-08. pokemon_prices keeps the old rows under the old groupId. The snapshot builders
group by (groupId, productId, subTypeName), so a moved card got two histories: two chart rows
(the /series endpoint picked one at random, sometimes the one that ended in 2025) and signals
worked out on only the newest part of its history. On 2026-11-05: 116 English and 7 Japanese
products had moved, and none had prices under two sets on the same day.

prices_by_current_group() is a drop-in for pokemon_prices that relabels every row of a moved
product with the set it was in on its latest price day, so each card has one history.

cleaned_prices_by_current_group() is the same with single odd sales taken out
(scripts/common/odd_sales.py): marketPrice is the cleaned price and rawMarketPrice TCGplayer's.
"""

from __future__ import annotations

import duckdb

VIEW = "prices_by_current_group"


def prices_by_current_group(con: duckdb.DuckDBPyConnection, category_id: int) -> str:
    """Create (or replace) a temp view of pokemon_prices for one category with moved products
    relabelled to their current groupId, and return its name to use in FROM clauses."""
    con.execute(
        f"""
        CREATE OR REPLACE TEMP VIEW {VIEW} AS
        WITH moved AS (
            SELECT productId, arg_max(groupId, date) AS current_group_id
            FROM pokemon_prices
            WHERE categoryId = {int(category_id)}
            GROUP BY productId
            HAVING COUNT(DISTINCT groupId) > 1
        )
        SELECT * EXCLUDE (current_group_id) REPLACE (COALESCE(m.current_group_id, p.groupId) AS groupId)
        FROM pokemon_prices p
        LEFT JOIN moved m USING (productId)
        WHERE p.categoryId = {int(category_id)}
        """
    )
    return VIEW


CLEANED_VIEW = "cleaned_prices_by_current_group"


def cleaned_prices_by_current_group(con: duckdb.DuckDBPyConnection, category_id: int) -> str:
    """Like prices_by_current_group, with single odd sales taken out (scripts/common/odd_sales.py).

    marketPrice is the cleaned price: on a day listed in <slug>_odd_sale_overrides it is the last
    good price held, otherwise TCGplayer's. rawMarketPrice is always TCGplayer's own price, for
    what the site shows as "the price" on card pages and charts. Without the overrides table
    (first run, or a market that has none) both columns are TCGplayer's price.
    """
    from scripts.common.category_config import get_category_config

    base = prices_by_current_group(con, category_id)
    table = get_category_config(category_id).odd_sale_overrides_table
    has_overrides = con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [table]
    ).fetchone()[0]
    if has_overrides:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW {CLEANED_VIEW} AS
            SELECT b.* REPLACE (COALESCE(o.clean_price, b.marketPrice) AS marketPrice),
                   b.marketPrice AS rawMarketPrice
            FROM {base} b
            LEFT JOIN {table} o
              ON o.productId = b.productId AND o.subTypeName = b.subTypeName AND o.date = b.date
            """
        )
    else:
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW {CLEANED_VIEW} AS SELECT *, marketPrice AS rawMarketPrice FROM {base}"
        )
    return CLEANED_VIEW
