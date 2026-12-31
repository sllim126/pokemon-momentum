"""Market and graded indexes: equal-weighted, cleaned prices, clipped moves, bad jumps left out.

market_indexes._build_market_index_payload (TCGplayer prices) and market_indexes._build_graded_index_payload
(PriceCharting graded prices) run against a few made-up products in an in-memory DuckDB, so
each rule can be checked with numbers worked out by hand, including Lorcana's Chase, Sealed and
year indexes. Also: graded and Lorcana indexes are admin-only,
and an index page's own ?tab= link isn't forwarded as an old dashboard link.
"""

import unittest
from datetime import date, timedelta
from unittest import mock

import duckdb

from scripts.dashboards import api, market_indexes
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
            patcher = mock.patch.object(market_indexes, name, value)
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
        return market_indexes._build_index_overview_payload(3, key)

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


class LorcanaIndexTests(MarketIndexTests):
    """Lorcana's indexes (index_config.LORCANA_INDEX_DEFINITIONS, category 71): Chase and Sealed
    narrow the equal-weighted method by rarity or product name, and a year index takes the main
    sets released that year and starts on the first one's release date."""

    def setUp(self):
        super().setUp()
        self.con.execute("CREATE TABLE groups_t (groupId BIGINT, name VARCHAR, abbreviation VARCHAR, publishedOn VARCHAR)")
        patcher = mock.patch.object(market_indexes, "groups_from", lambda _category: "groups_t")
        patcher.start()
        self.addCleanup(patcher.stop)

    def add_lorcana(self, product_id, prices, kind="card", rarity="", name=None, group_id=1, start=0):
        """One Lorcana product (category 71) with a price per day from day(start)."""
        self.con.execute(
            "INSERT INTO meta_t VALUES (?, ?, ?, 'Set', '', ?, '', ?)",
            [product_id, group_id, name or f"Product {product_id}", rarity, kind],
        )
        for n, price in enumerate(prices):
            self.con.execute("INSERT INTO prices_t VALUES (71, ?, ?, 'Normal', ?, ?)", [group_id, product_id, day(start + n), price])

    def build71(self, key):
        return market_indexes._build_index_overview_payload(71, key)

    def test_chase_counts_only_enchanted_iconic_and_epic(self):
        self.add_lorcana(1, [100, 150], rarity="Enchanted")
        self.add_lorcana(2, [10, 10], rarity="Epic")
        self.add_lorcana(3, [10, 40], rarity="Legendary")  # not a chase card: its 4x is ignored
        payload = self.build71("lorcana_chase")
        self.assertEqual(self.levels(payload), [1000.0, 1250.0])
        self.assertEqual(sorted(h["productId"] for h in payload["holdings"]), [1, 2])
        self.assertEqual(payload["rarities"], ["Enchanted", "Iconic", "Epic"])

    def test_sealed_counts_each_booster_box_but_not_cases(self):
        self.add_lorcana(1, [100, 120], kind="sealed", name="Disney Lorcana: Fabled Booster Box")
        self.add_lorcana(2, [500, 2000], kind="sealed", name="Disney Lorcana: Fabled Booster Box Case")
        self.add_lorcana(3, [40, 80], kind="sealed", name="Disney Lorcana: Fabled Gift Box - Elsa")
        payload = self.build71("lorcana_sealed")
        self.assertEqual(self.levels(payload), [1000.0, 1200.0])
        self.assertEqual([h["productId"] for h in payload["holdings"]], [1])

    def test_year_index_takes_that_years_main_sets_from_release(self):
        self.con.execute("""INSERT INTO groups_t VALUES
            (1, 'Set Seven', '7', '2025-03-07T00:00:00'),
            (2, 'Promo Cards', 'DLPC', '2025-01-01T00:00:00'),
            (3, 'Set Six', '6', '2024-11-15T00:00:00')""")
        release = (date(2025, 3, 7) - D0).days  # day number of 2025-03-07
        # Set Seven: presale prices from two days before release; only release day on counts.
        self.add_lorcana(1, [1, 5, 50, 100], group_id=1, start=release - 2)
        self.add_lorcana(2, [999] * 4, group_id=2, start=release - 2)  # promo group: not a main set
        self.add_lorcana(3, [999] * 4, group_id=3, start=release - 2)  # released in 2024
        payload = self.build71("lorcana_2025")
        self.assertEqual([s["name"] for s in payload["included_sets"]], ["Set Seven"])
        self.assertEqual(payload["series"][0]["date"], "2025-03-07")
        self.assertEqual(self.levels(payload), [1000.0, 2000.0])

    def test_lorcana_indexes_are_admin_only_category_71(self):
        keys = market_indexes.index_overview_keys_for_category(71)
        self.assertEqual(keys, ["lorcana100", "lorcana_2023", "lorcana_2024", "lorcana_2025", "lorcana_2026",
                                "lorcana_chase", "lorcana_sealed"])
        for key in keys:
            self.assertTrue(INDEX_DEFINITIONS[key].get("internal"), key)
            self.assertTrue(key.startswith("lorcana"), key)  # the apps pick category 71 by the prefix
        self.assertIn(71, market_indexes.INDEX_CATEGORY_IDS)


class GradedIndexTests(unittest.TestCase):
    """Graded market indexes (market_indexes._build_graded_index_payload) over a made-up PriceCharting table."""

    def setUp(self):
        self.con = duckdb.connect()
        self.con.execute(
            "CREATE TABLE pricecharting_prices (snapshot_date DATE, pc_id BIGINT, set_name VARCHAR, product_name VARCHAR, psa10 DOUBLE, grade9 DOUBLE)"
        )

        def run(sql, params=None):
            cursor = self.con.execute(sql, params or [])
            return [d[0] for d in cursor.description], cursor.fetchall()

        for name, value in {"q": run, "db_has_table": lambda table: table == "pricecharting_prices"}.items():
            patcher = mock.patch.object(market_indexes, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def tearDown(self):
        self.con.close()

    def add(self, pc_id: int, psa10: list[float], set_name="Pokemon Base Set"):
        for n, price in enumerate(psa10):
            self.con.execute(
                "INSERT INTO pricecharting_prices VALUES (?, ?, ?, ?, ?, NULL)", [day(n), pc_id, set_name, f"Card {pc_id}", price]
            )

    def levels(self, key="graded_psa10", category_id=3):
        return [round(row["index_level"], 2) for row in market_indexes._build_index_overview_payload(category_id, key)["series"]]

    def test_every_card_counts_equally(self):
        self.add(1, [100, 120])    # +20%
        self.add(2, [1000, 1000])  # flat
        self.assertEqual(self.levels(), [1000.0, 1100.0])

    def test_a_card_with_a_3x_jump_is_left_out(self):
        self.add(1, [100, 110, 110])
        self.add(2, [3000, 3000, 900000])  # bad data: left out of the whole history
        payload = market_indexes._build_index_overview_payload(3, "graded_psa10")
        self.assertEqual([round(r["index_level"], 2) for r in payload["series"]], [1000.0, 1100.0, 1100.0])
        self.assertEqual(payload["jumped_left_out"], 1)
        self.assertEqual(payload["jumped_examples"][0]["product_name"], "Card 2")
        self.assertEqual(payload["holdings"], [])  # no PriceCharting prices without their link

    def test_japanese_cards_have_their_own_index(self):
        self.add(1, [100, 200])
        self.add(2, [100, 150], set_name="Pokemon Japanese Promo")
        self.assertEqual(self.levels(), [1000.0, 2000.0])
        self.assertEqual(self.levels("jp_graded_psa10", 85), [1000.0, 1500.0])


class GradedIndexAccessTests(unittest.TestCase):
    """Graded indexes are admin-only for now: anyone else gets 404, as for an unknown index."""

    def request(self):
        from starlette.requests import Request

        return Request({"type": "http", "method": "GET", "path": "/index-overview-data", "query_string": b"", "headers": []})

    def test_not_admin_gets_404(self):
        from fastapi import HTTPException

        with mock.patch.object(market_indexes, "_is_admin_request", return_value=False):
            with self.assertRaises(HTTPException) as caught:
                market_indexes.index_overview_data(self.request(), category_id=3, index="graded_psa10")
        self.assertEqual(caught.exception.status_code, 404)

    def test_admin_gets_it_privately(self):
        payload = {"index_key": "graded_psa10", "series": []}
        with mock.patch.object(market_indexes, "_is_admin_request", return_value=True), \
                mock.patch.object(market_indexes, "_index_overview_payload_cached", return_value=payload):
            response = market_indexes.index_overview_data(self.request(), category_id=3, index="graded_psa10")
        self.assertEqual(response.headers["cache-control"], "private, no-store")

    def test_lorcana_index_not_admin_gets_404(self):
        from fastapi import HTTPException

        with mock.patch.object(market_indexes, "_is_admin_request", return_value=False):
            with self.assertRaises(HTTPException) as caught:
                market_indexes.index_overview_data(self.request(), category_id=71, index="lorcana100")
        self.assertEqual(caught.exception.status_code, 404)

    def test_public_indexes_need_no_sign_in(self):
        with mock.patch.object(market_indexes, "_is_admin_request", side_effect=AssertionError("not checked")), \
                mock.patch.object(market_indexes, "_index_overview_payload_cached", return_value={"index_key": "market_all"}):
            self.assertEqual(market_indexes.index_overview_data(self.request(), category_id=3, index="market_all"), {"index_key": "market_all"})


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
