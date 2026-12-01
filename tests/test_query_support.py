from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
from fastapi import HTTPException

from scripts.dashboards import query_support


class FakeCursor:
    def __init__(self, description, rows):
        self.description = description
        self._rows = rows

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeConnection:
    def __init__(self, description=None, rows=None, tables=None):
        self.description = description or [("value",)]
        self.rows = rows or []
        self.tables = tables or []
        self.closed = False

    def execute(self, sql, params=None):
        if sql == "SHOW TABLES":
            return FakeCursor([("name",)], [(table,) for table in self.tables])
        return FakeCursor(self.description, self.rows)

    def close(self):
        self.closed = True

    def cursor(self):
        # get_con() hands out cursors on the shared connection.
        self.cursor_result = FakeConnection(self.description, self.rows, self.tables)
        return self.cursor_result


class QuerySupportTests(unittest.TestCase):
    def setUp(self):
        # The table list, parquet checks and shared connection are remembered per process.
        query_support.clear_source_caches()
        self.addCleanup(query_support.clear_source_caches)

    def test_category_config_proxy_returns_real_config(self):
        category = query_support.category_config(85)

        self.assertEqual(category.slug, "pokemon_jp")
        self.assertEqual(category.label, "Pokemon Japanese")

    def test_first_existing_path_returns_first_match_or_none(self):
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            missing = root / "missing.csv"
            present = root / "present.csv"
            later = root / "later.csv"
            present.write_text("a\n", encoding="utf-8")
            later.write_text("b\n", encoding="utf-8")

            self.assertEqual(query_support.first_existing_path(missing, present, later), present)
            self.assertIsNone(query_support.first_existing_path(missing))

    def test_prefer_csv_source_requires_existing_file(self):
        with TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            missing = tmp_path / "missing.csv"
            present = tmp_path / "present.csv"
            present.write_text("ok\n", encoding="utf-8")

            self.assertFalse(query_support.prefer_csv_source(None))
            self.assertFalse(query_support.prefer_csv_source(missing))
            self.assertTrue(query_support.prefer_csv_source(present))

    def test_products_from_prefers_database_table_when_csv_not_preferred(self):
        with patch.object(query_support, "db_has_table", return_value=True), patch.object(
            query_support, "prefer_csv_source", return_value=False
        ), patch.object(query_support, "first_existing_path", return_value=None):
            self.assertEqual(query_support.products_from(3), "pokemon_products")

    def test_groups_from_prefers_database_table_when_csv_not_preferred(self):
        with patch.object(query_support, "db_has_table", return_value=True), patch.object(
            query_support, "prefer_csv_source", return_value=False
        ), patch.object(query_support, "first_existing_path", return_value=None):
            self.assertEqual(query_support.groups_from(85), "pokemon_jp_groups")

    def test_products_from_falls_back_to_csv_when_available(self):
        with TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "pokemon_products.csv"
            csv_path.write_text("productId,name\n1,Pikachu\n", encoding="utf-8")
            with patch.object(query_support, "db_has_table", return_value=False), patch.object(
                query_support, "first_existing_path", return_value=csv_path
            ):
                self.assertEqual(query_support.products_from(3), f"read_csv_auto('{csv_path}')")

    def test_groups_from_falls_back_to_csv_when_available(self):
        with TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "pokemon_jp_groups.csv"
            csv_path.write_text("groupId,name\n1,Test Set\n", encoding="utf-8")
            with patch.object(query_support, "db_has_table", return_value=False), patch.object(
                query_support, "first_existing_path", return_value=csv_path
            ):
                self.assertEqual(query_support.groups_from(85), f"read_csv_auto('{csv_path}')")

    def test_products_from_raises_when_no_source_exists(self):
        with patch.object(query_support, "db_has_table", return_value=False), patch.object(
            query_support, "first_existing_path", return_value=None
        ):
            with self.assertRaises(HTTPException) as ctx:
                query_support.products_from(3)

        self.assertEqual(ctx.exception.status_code, 500)
        self.assertIn("pokemon_products metadata not found", ctx.exception.detail)

    def test_snapshot_source_prefers_table_then_csv_then_error(self):
        with patch.object(query_support, "db_has_table", return_value=True):
            self.assertEqual(query_support.product_signal_from(85), "pokemon_jp_product_signal_snapshot")
            self.assertEqual(query_support.group_signal_from(3), "pokemon_group_signal_snapshot")
            self.assertEqual(query_support.sparkline_snapshot_from(3), "pokemon_sparkline_snapshot")
            self.assertEqual(query_support.health_snapshot_from(3), "pokemon_health_snapshot")
            self.assertEqual(query_support.series_snapshot_from(3), "pokemon_series_snapshot")

        with TemporaryDirectory() as tmpdir:
            extracted = Path(tmpdir)
            csv_path = extracted / "pokemon_product_signal_snapshot.csv"
            csv_path.write_text("productId\n1\n", encoding="utf-8")
            group_csv = extracted / "pokemon_group_signal_snapshot.csv"
            spark_csv = extracted / "pokemon_sparkline_snapshot.csv"
            health_csv = extracted / "pokemon_health_snapshot.csv"
            series_csv = extracted / "pokemon_series_snapshot.csv"
            group_csv.write_text("groupId\n1\n", encoding="utf-8")
            spark_csv.write_text("productId\n1\n", encoding="utf-8")
            health_csv.write_text("rows,latest\n1,2026-03-30\n", encoding="utf-8")
            series_csv.write_text("productId,date\n1,2026-03-30\n", encoding="utf-8")
            with patch.object(query_support, "db_has_table", return_value=False), patch.object(
                query_support, "EXTRACTED_DIR", extracted
            ):
                self.assertEqual(
                    query_support.product_signal_from(3),
                    f"read_csv_auto('{csv_path}')",
                )
                self.assertEqual(query_support.group_signal_from(3), f"read_csv_auto('{group_csv}')")
                self.assertEqual(query_support.sparkline_snapshot_from(3), f"read_csv_auto('{spark_csv}')")
                self.assertEqual(query_support.health_snapshot_from(3), f"read_csv_auto('{health_csv}')")
                self.assertEqual(query_support.series_snapshot_from(3), f"read_csv_auto('{series_csv}')")

        with patch.object(query_support, "db_has_table", return_value=False), patch.object(
            query_support, "EXTRACTED_DIR", Path("/tmp/definitely-missing")
        ):
            with self.assertRaises(HTTPException):
                query_support.series_snapshot_from(3)

    def test_has_parquet_checks_globbed_files(self):
        with TemporaryDirectory() as tmpdir:
            parquet_root = Path(tmpdir)
            (parquet_root / "nested").mkdir()
            (parquet_root / "nested" / "prices.parquet").write_text("placeholder", encoding="utf-8")
            with patch.object(query_support, "PARQUET_ROOT", parquet_root):
                self.assertTrue(query_support.has_parquet())

        with TemporaryDirectory() as tmpdir:
            with patch.object(query_support, "PARQUET_ROOT", Path(tmpdir)):
                self.assertFalse(query_support.has_parquet())

    def test_parquet_has_category_uses_duckdb_query(self):
        fake_con = FakeConnection(rows=[(1,)])
        with patch.object(query_support, "has_parquet", return_value=True), patch.object(
            query_support.duckdb, "connect", return_value=fake_con
        ):
            self.assertTrue(query_support.parquet_has_category(85))
        self.assertTrue(fake_con.closed)

        fake_con = FakeConnection(rows=[])
        with patch.object(query_support, "has_parquet", return_value=True), patch.object(
            query_support.duckdb, "connect", return_value=fake_con
        ):
            self.assertFalse(query_support.parquet_has_category(3))

    def test_prices_from_prefers_parquet_when_available(self):
        with patch.object(query_support, "has_parquet", return_value=True), patch.object(
            query_support, "parquet_has_category", return_value=True
        ):
            self.assertIn("read_parquet", query_support.prices_from(85))

        with patch.object(query_support, "has_parquet", return_value=False):
            self.assertEqual(query_support.prices_from(3), "pokemon_prices")

    def test_db_has_table_checks_show_tables(self):
        fake_con = FakeConnection(tables=["pokemon_prices", "pokemon_groups"])
        query_support.clear_source_caches()
        self.addCleanup(query_support.clear_source_caches)
        with patch.object(query_support, "DB_PATH", Path("/tmp/fake.duckdb")), patch.object(
            query_support, "_file_id", return_value=(1, 2)
        ), patch.object(query_support, "_open_path", return_value="/tmp/fake.duckdb"), patch.object(
            query_support.duckdb, "connect", return_value=fake_con
        ):
            self.assertTrue(query_support.db_has_table("pokemon_groups"))
            self.assertFalse(query_support.db_has_table("missing_table"))
        self.assertTrue(fake_con.closed)

    def test_get_con_uses_disk_db_when_present_or_memory_otherwise(self):
        fake_disk = FakeConnection()
        fake_memory = FakeConnection()
        query_support.clear_source_caches()
        self.addCleanup(query_support.clear_source_caches)
        with patch.object(query_support, "DB_PATH", Path("/tmp/fake.duckdb")), patch.object(
            query_support, "_file_id", return_value=(1, 2)
        ), patch.object(query_support, "_open_path", return_value="/tmp/fake.duckdb"), patch.object(
            query_support.duckdb, "connect", return_value=fake_disk
        ):
            self.assertIs(query_support.get_con(), fake_disk.cursor_result)

        query_support.clear_source_caches()
        with patch.object(query_support, "DB_PATH", Path("/tmp/fake.duckdb")), patch.object(
            query_support, "_file_id", return_value=None
        ), patch.object(query_support.duckdb, "connect", return_value=fake_memory):
            self.assertIs(query_support.get_con(), fake_memory)

    def test_q_returns_columns_and_rows_and_closes_connection(self):
        fake_con = FakeConnection(description=[("alpha",), ("beta",)], rows=[(1, 2), (3, 4)])
        with patch.object(query_support, "get_con", return_value=fake_con):
            cols, rows = query_support.q("SELECT 1, 2")

        self.assertEqual(cols, ["alpha", "beta"])
        self.assertEqual(rows, [(1, 2), (3, 4)])
        self.assertTrue(fake_con.closed)

    def test_to_jsonable_normalizes_common_dashboard_values(self):
        ts = pd.Timestamp("2026-03-30T12:00:00Z")
        payload = {
            "timestamp": ts,
            "nan_value": np.nan,
            "tuple_value": (np.int64(5), pd.Timestamp("2026-03-29")),
            "list_value": [np.float64(1.5), {"nested": np.nan}],
        }

        normalized = query_support.to_jsonable(payload)

        self.assertEqual(normalized["timestamp"], ts.isoformat())
        self.assertIsNone(normalized["nan_value"])
        self.assertEqual(normalized["tuple_value"][0], 5)
        self.assertEqual(normalized["tuple_value"][1], "2026-03-29T00:00:00")
        self.assertEqual(normalized["list_value"][0], 1.5)
        self.assertIsNone(normalized["list_value"][1]["nested"])

    def test_build_metadata_cte_optionally_includes_classification_fields(self):
        # Stub the metadata lookups: a clean checkout has no data/ files, and this test is
        # about the SQL text only.
        with patch.object(query_support, "products_from", return_value="pokemon_products"), \
                patch.object(query_support, "groups_from", return_value="pokemon_groups"):
            plain_sql = query_support.build_metadata_cte(3, include_classification=False)
            classified_sql = query_support.build_metadata_cte(3, include_classification=True)

        self.assertIn("COALESCE(g.name, 'Unknown Group') AS groupName", plain_sql)
        self.assertNotIn("AS productClass", plain_sql)
        self.assertIn("AS productClass", classified_sql)
        self.assertIn("AS productKind", classified_sql)

    def test_build_premium_rarity_filter_covers_expected_rarities(self):
        sql = query_support.build_premium_rarity_filter("rarity_col")

        self.assertIn("%double rare%", sql)
        self.assertIn("%special illustration rare%", sql)
        self.assertIn("%secret rare%", sql)

    def test_build_set_basket_filter_supports_all_and_targeted_filters(self):
        self.assertEqual(query_support.build_set_basket_filter([]), "1=1")
        self.assertEqual(query_support.build_set_basket_filter(["all"]), "1=1")

        sql = query_support.build_set_basket_filter(
            ["reverse_holo", "pokeball_holo", "masterball_holo", "stamped", "illustration_rare"],
            rarity_column="rarity_col",
            subtype_column="subtype_col",
            product_name_column="name_col",
        )
        self.assertIn("lower(COALESCE(subtype_col, '')) LIKE '%reverse holo%'", sql)
        self.assertIn("lower(COALESCE(name_col, '')) LIKE '%poke ball%'", sql)
        self.assertIn("lower(COALESCE(subtype_col, '')) LIKE '%poke ball%'", sql)
        self.assertIn("lower(COALESCE(name_col, '')) LIKE '%master ball%'", sql)
        self.assertIn("lower(COALESCE(subtype_col, '')) LIKE '%master ball%'", sql)
        self.assertIn("lower(COALESCE(name_col, '')) LIKE '%stamp%'", sql)
        self.assertIn("lower(COALESCE(rarity_col, '')) LIKE '%illustration rare%'", sql)

    def test_build_generation_case_prioritizes_mega_before_sv(self):
        sql = query_support.build_generation_case()

        self.assertIn("1522 THEN 'XY'", sql)
        self.assertIn("24459 THEN 'MEG'", sql)
        self.assertIn("24499 THEN 'MEG'", sql)
        self.assertIn("M1L:%", sql)
        self.assertIn("M1S:%", sql)
        self.assertIn("START DECK 100 BATTLE COLLECTION", sql)
        self.assertLess(sql.index("THEN 'MEG'"), sql.index("THEN 'SV'"))

    def test_build_generation_case_does_not_use_refresh_timestamps_as_release_dates(self):
        sql = query_support.build_generation_case()

        self.assertIn("strftime(CAST(g.publishedOn AS TIMESTAMP), '%H:%M:%S') = '00:00:00'", sql)

    def test_build_generation_case_recognizes_later_mega_prefixes(self):
        sql = query_support.build_generation_case()

        for prefix in ("M5:%", "M6:%", "MEM:%", "MEZ:%", "MF:%"):
            self.assertIn(prefix, sql)
        self.assertIn("ELSE 'Legacy'", sql)


class GapScaledThresholdTests(unittest.TestCase):
    """Screener activity bars shrink with missing feed days and are unchanged otherwise."""

    def _dates(self, days_back):
        from datetime import date, timedelta
        latest = date(2026, 10, 11)
        return [latest - timedelta(days=n) for n in days_back]

    def test_full_feed_keeps_threshold(self):
        with patch.object(query_support, "recent_feed_dates", return_value=self._dates(range(0, 60))):
            self.assertEqual(query_support.gap_scaled_threshold(10, 30, 3), 10)
            self.assertEqual(query_support.gap_scaled_threshold(4, 7, 3), 4)

    def test_gap_scales_down_at_same_rate(self):
        # 9 of the last 31 dates have prices: ceil(10 * 9 / 31) = 3.
        dates = self._dates(list(range(0, 4)) + list(range(26, 31)) + list(range(40, 60)))
        with patch.object(query_support, "recent_feed_dates", return_value=dates):
            self.assertEqual(query_support.gap_scaled_threshold(10, 30, 3), 3)

    def test_floor_and_never_above_threshold(self):
        dates = self._dates([0])
        with patch.object(query_support, "recent_feed_dates", return_value=dates):
            self.assertEqual(query_support.gap_scaled_threshold(10, 30, 3), 2)
            self.assertEqual(query_support.gap_scaled_threshold(5, 7, 3, floor=3), 3)
            self.assertEqual(query_support.gap_scaled_threshold(1, 30, 3), 1)

    def test_unreadable_feed_keeps_threshold(self):
        with patch.object(query_support, "recent_feed_dates", return_value=[]):
            self.assertEqual(query_support.gap_scaled_threshold(10, 30, 3), 10)


class DatabaseSwapTests(unittest.TestCase):
    """The nightly update renames a new database over the old one while the site runs
    (2026-11-19); get_con() must notice, reopen, forget cached answers and run the hooks."""

    def setUp(self):
        query_support.clear_source_caches()
        self.addCleanup(query_support.clear_source_caches)

    @staticmethod
    def make_db(path, value):
        import duckdb
        con = duckdb.connect(str(path))
        con.execute("CREATE TABLE t AS SELECT ? AS x", [value])
        con.close()

    def test_new_file_is_noticed_and_old_connection_retired(self):
        import os
        import threading
        with TemporaryDirectory() as tmp:
            live, new = Path(tmp) / "prices_db.duckdb", Path(tmp) / "next.duckdb"
            self.make_db(live, 1)
            self.make_db(new, 2)
            ran = threading.Event()
            with patch.object(query_support, "DB_PATH", live), patch.object(query_support, "_data_swap_hooks", []):
                query_support.on_data_swap(ran.set)
                first = query_support.q("SELECT x FROM t")[1][0][0]
                query_support._table_names_cache = (0.0, frozenset({"stale"}))
                query_support._feed_dates_cache[3] = (0.0, ["stale"])
                old_con = query_support._shared_con
                os.replace(new, live)                      # what the nightly job does
                second = query_support.q("SELECT x FROM t")[1][0][0]
                self.assertEqual((first, second), (1, 2))
                self.assertTrue(ran.wait(5), "the swap hook should run")
                self.assertIsNone(query_support._table_names_cache)
                self.assertNotIn(3, query_support._feed_dates_cache)
                self.assertIs(query_support._retired_cons[0][1], old_con)
                # A query on the retired connection still works until it is closed.
                self.assertEqual(old_con.cursor().execute("SELECT x FROM t").fetchone()[0], 1)
                with patch.object(query_support.time, "monotonic",
                                  return_value=query_support._retired_cons[0][0] + query_support.RETIRE_AFTER_SECONDS):
                    query_support.get_con().close()
                self.assertEqual(query_support._retired_cons, [])
                # Only the link to the current file is left.
                links = sorted(p.name for p in (Path(tmp) / ".open").iterdir())
                self.assertEqual(len(links), 1)

    def test_same_file_does_not_reopen(self):
        with TemporaryDirectory() as tmp:
            live = Path(tmp) / "prices_db.duckdb"
            self.make_db(live, 1)
            with patch.object(query_support, "DB_PATH", live):
                query_support.q("SELECT x FROM t")
                con = query_support._shared_con
                query_support.q("SELECT x FROM t")
                self.assertIs(query_support._shared_con, con)
                self.assertEqual(query_support._retired_cons, [])
