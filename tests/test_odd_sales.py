"""The odd-sale rule (scripts/common/odd_sales.py), the nightly overrides step and the cleaned
price view, on small made-up histories shaped like the cases that started it (docs/todo.txt)."""

import unittest
from datetime import date, timedelta

import duckdb

from scripts.common import odd_sales
from scripts.common.price_views import cleaned_prices_by_current_group
from scripts.indicators.build_odd_sale_overrides import build_overrides


def history(*runs):
    """Days from runs of (market price, days, low listing, mid listing), starting 2026-01-01."""
    out, day = [], date(2026, 1, 1)
    for market, count, low, mid in runs:
        for _ in range(count):
            out.append({"date": day, "market": market, "low": low, "mid": mid})
            day += timedelta(days=1)
    return out


class RuleTests(unittest.TestCase):
    def test_junk_drop_with_no_cheap_listings_is_ignored(self):
        # Like Entei Star: $1,000 card, a 99-cent sale, listings still at $1,000+.
        days = history((1000.0, 20, 950.0, 1100.0), (0.99, 30, 1000.0, 1200.0), (1050.0, 10, 990.0, 1100.0))
        ignored = odd_sales.clean_prices(days)
        self.assertEqual(len(ignored), 30)
        self.assertEqual(set(ignored.values()), {1000.0})

    def test_one_cheap_listing_day_does_not_vouch_for_the_whole_episode(self):
        # Like Venusaur: ~$72 junk for months; one day at $74.99 had a $78 listing up.
        days = history(
            (800.0, 20, 790.0, 900.0),
            (71.88, 60, 799.0, 950.0),
            (74.99, 1, 78.0, 900.0),
            (72.38, 60, 750.0, 950.0),
        )
        ignored = odd_sales.clean_prices(days)
        self.assertEqual(len(ignored), 121)
        self.assertEqual(set(ignored.values()), {800.0})

    def test_a_real_crash_backed_by_listings_is_kept(self):
        days = history((100.0, 20, 95.0, 110.0), (30.0, 20, 28.0, 35.0))
        self.assertEqual(odd_sales.clean_prices(days), {})

    def test_a_junk_spike_is_ignored_but_a_backed_rise_is_kept(self):
        spike = history((10.0, 20, 9.0, 11.0), (80.0, 15, 9.5, 12.0), (10.5, 5, 9.0, 11.0))
        self.assertEqual(len(odd_sales.clean_prices(spike)), 15)
        rise = history((10.0, 20, 9.0, 11.0), (80.0, 15, 70.0, 85.0))
        self.assertEqual(odd_sales.clean_prices(rise), {})

    def test_moves_inside_the_band_need_no_listings(self):
        # Normal price $8 after $10 and $6; $14 is 175% of it, inside the 40%-250% band.
        days = history((10.0, 5, None, None), (6.0, 5, None, None), (14.0, 5, None, None))
        self.assertEqual(odd_sales.clean_prices(days), {})

    def test_missing_prices_are_skipped(self):
        days = history((10.0, 5, 9.0, 11.0)) + [{"date": date(2026, 2, 1), "market": None, "low": None, "mid": None}]
        self.assertEqual(odd_sales.clean_prices(days), {})


class NightlyStepAndViewTests(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect()
        self.con.execute(
            """CREATE TABLE pokemon_prices (date DATE, categoryId INTEGER, groupId BIGINT, productId BIGINT,
               subTypeName VARCHAR, lowPrice DOUBLE, midPrice DOUBLE, highPrice DOUBLE,
               marketPrice DOUBLE, directLowPrice DOUBLE)"""
        )
        rows = []
        for d in history((1000.0, 20, 950.0, 1100.0), (0.99, 10, 1000.0, 1200.0)):
            rows.append((d["date"], 3, 1, 85275, "Holofoil", d["low"], d["mid"], None, d["market"], None))
        for d in history((5.0, 30, 4.5, 5.5)):  # a steady card: never checked
            rows.append((d["date"], 3, 1, 42, "Normal", d["low"], d["mid"], None, d["market"], None))
        self.con.executemany("INSERT INTO pokemon_prices VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)

    def tearDown(self):
        self.con.close()

    def test_overrides_list_only_the_ignored_days(self):
        overrides = build_overrides(self.con, 3)
        self.assertEqual(len(overrides), 10)
        self.assertTrue(all(row[:2] == (85275, "Holofoil") and row[3:] == (0.99, 1000.0) for row in overrides))

    def test_cleaned_view_holds_the_good_price_and_keeps_the_raw_one(self):
        self.con.execute(
            "CREATE TABLE pokemon_odd_sale_overrides (productId BIGINT, subTypeName VARCHAR, date DATE, raw_price DOUBLE, clean_price DOUBLE)"
        )
        self.con.executemany("INSERT INTO pokemon_odd_sale_overrides VALUES (?, ?, ?, ?, ?)", build_overrides(self.con, 3))
        view = cleaned_prices_by_current_group(self.con, 3)
        market, raw = self.con.execute(
            f"SELECT marketPrice, rawMarketPrice FROM {view} WHERE productId = 85275 ORDER BY date DESC LIMIT 1"
        ).fetchone()
        self.assertEqual((market, raw), (1000.0, 0.99))
        steady = self.con.execute(f"SELECT COUNT(*) FROM {view} WHERE productId = 42 AND marketPrice <> rawMarketPrice").fetchone()[0]
        self.assertEqual(steady, 0)

    def test_cleaned_view_without_overrides_table_is_the_raw_price(self):
        view = cleaned_prices_by_current_group(self.con, 3)
        differ = self.con.execute(f"SELECT COUNT(*) FROM {view} WHERE marketPrice <> rawMarketPrice").fetchone()[0]
        self.assertEqual(differ, 0)


if __name__ == "__main__":
    unittest.main()
