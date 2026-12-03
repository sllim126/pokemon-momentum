"""Market indexes (api._build_market_index_payload): equal-weighted, cleaned prices, clipped moves.

A few made-up products in an in-memory DuckDB stand in for the price history, so each rule can
be checked with numbers worked out by hand.
"""

import unittest
from datetime import date, timedelta
from unittest import mock

import duckdb

from scripts.dashboards import api
from scripts.dashboards.index_config import INDEX_DEFINITIONS

D0 = date(2026, 11, 1)


def day(n: int) -> date:
    return D0 + timedelta(days=n)


class MarketIndexTests(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect()
        self.con.execute(
            """CREATE TABLE meta_t (productId BIGINT, groupId BIGINT, productName VARCHAR, groupName VARCHAR,
               imageUrl VARCHAR, rarity VARCHAR, number VARCHAR, productKind VARCHAR)"""
        )
        self.con.execute(
            "CREATE TABLE prices_t (categoryId BIGINT, groupId BIGINT, productId BIGINT, subTypeName VARCHAR, date DATE, marketPrice DOUBLE)"
        )
        self.con.execute(
            "CREATE TABLE pokemon_odd_sale_overrides (productId BIGINT, subTypeName VARCHAR, date DATE, raw_price DOUBLE, clean_price DOUBLE)"
        )

        def run(sql, params=None):
            cursor = self.con.execute(sql, params or [])
            return [d[0] for d in cursor.description], cursor.fetchall()

        for name, value in {
            "q": run,
            "prices_from": lambda _category: "prices_t",
            "build_metadata_cte": lambda *_a, cte_name="metadata", **_k: f"{cte_name} AS (SELECT * FROM meta_t)",
            "db_has_table": lambda table: table == "pokemon_odd_sale_overrides",
        }.items():
            patcher = mock.patch.object(api, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def tearDown(self):
        self.con.close()

    def add(self, product_id: int, kind: str, prices: list[float | None]):
        """One product with a price per day from D0 (None = no price that day)."""
        self.con.execute(
            "INSERT INTO meta_t VALUES (?, 1, ?, 'Set', '', '', '', ?)", [product_id, f"Product {product_id}", kind]
        )
        for n, price in enumerate(prices):
            if price is not None:
                self.con.execute("INSERT INTO prices_t VALUES (3, 1, ?, 'Normal', ?, ?)", [product_id, day(n), price])

    def build(self, key="market_all"):
        return api._build_index_overview_payload(3, key)

    def levels(self, payload):
        return [round(row["index_level"], 2) for row in payload["series"]]

    def test_every_product_counts_equally(self):
        self.add(1, "card", [10, 20])     # doubles
        self.add(2, "card", [100, 100])   # flat
        # Equal-weighted: (2 + 1) / 2 = 1.5. Adding prices up would give 120 / 110 instead.
        self.assertEqual(self.levels(self.build()), [1000.0, 1500.0])

    def test_one_products_move_is_capped(self):
        self.add(1, "card", [5, 50])      # 10x in a day counts as 2x
        self.add(2, "card", [10, 10])
        self.assertEqual(self.levels(self.build()), [1000.0, 1500.0])

    def test_odd_sales_are_taken_out(self):
        self.add(1, "card", [10, 18, 10])
        self.add(2, "card", [10, 10, 10])
        # Day 1's $18 was an odd sale: the cleaned price holds $10, so the index stays flat.
        self.con.execute("INSERT INTO pokemon_odd_sale_overrides VALUES (1, 'Normal', ?, 18, 10)", [day(1)])
        self.assertEqual(self.levels(self.build()), [1000.0, 1000.0, 1000.0])

    def test_bulk_and_long_gaps_are_not_moves(self):
        self.add(1, "card", [1, 4])                      # was under $2: not counted
        self.add(2, "card", [10, 10] + [None] * 20 + [30])  # 21 days since its last price: not counted
        self.add(3, "card", [10, 11] + [11] * 20 + [11])
        levels = self.levels(self.build())
        self.assertEqual(levels[1], 1050.0)  # only product 2 (flat) and 3 (+10%) on day 1
        self.assertEqual(levels[-1], levels[-2])  # product 2's jump after the gap doesn't count

    def test_singles_and_sealed_indexes_keep_to_their_kind(self):
        self.add(1, "card", [10, 20])
        self.add(2, "sealed", [100, 100])
        self.assertEqual(self.levels(self.build("market_singles")), [1000.0, 2000.0])
        sealed = self.build("market_sealed")
        self.assertEqual(self.levels(sealed), [1000.0, 1000.0])
        self.assertEqual([h["productId"] for h in sealed["holdings"]], [2])
        self.assertEqual(sealed["holdings"][0]["productKind"], "sealed")

    def test_breadth_is_the_share_above_their_30_day_average(self):
        self.add(1, "card", [10, 12])   # above its average
        self.add(2, "card", [10, 8])    # below
        self.add(3, "card", [10, 11])   # above
        self.add(4, "card", [10, 10])   # at its average: left out of the share
        summary = self.build()["summary"]
        self.assertAlmostEqual(summary["breadth_pct"], 200 / 3)
        self.assertEqual(summary["product_count"], 4)
        self.assertAlmostEqual(summary["average_card_price"], 41 / 4)

    def test_market_indexes_are_defined_for_both_markets(self):
        english = [k for k, d in INDEX_DEFINITIONS.items() if d.get("group") == "markets" and not d.get("category_id")]
        japanese = [k for k, d in INDEX_DEFINITIONS.items() if d.get("group") == "markets" and d.get("category_id") == 85]
        self.assertEqual(english, ["market_all", "market_singles", "market_sealed"])
        self.assertEqual(japanese, ["jp_market_all", "jp_market_singles", "jp_market_sealed"])
        self.assertTrue(all(k.startswith("jp_") for k in japanese))  # the apps pick category 85 by the prefix


class IndexTabLinkTests(unittest.TestCase):
    """An index page's own link (/?list=index&index=...&tab=breadth) must not be taken for an old
    dashboard link (/?tab=breakouts) and forwarded away (found 2026-12-03)."""

    def redirect(self, query: str):
        from starlette.requests import Request

        scope = {
            "type": "http", "method": "GET", "path": "/", "query_string": query.encode(),
            "headers": [(b"user-agent", b"Mozilla/5.0 (X11; Linux x86_64) Chrome/130.0")],
        }
        return api.desktop_app_redirect(Request(scope))

    def test_index_tabs_stay_put(self):
        for tab in ("breadth", "method", "sets", "reshuffles"):
            self.assertIsNone(self.redirect(f"list=index&index=market_all&tab={tab}"), tab)

    def test_old_dashboard_tabs_still_forward(self):
        self.assertEqual(self.redirect("tab=breakouts"), "/?list=breakouts")


if __name__ == "__main__":
    unittest.main()
