"""The small price charts in lists: GET /sparklines and its old POST form /sparkline_batch."""

import unittest
from unittest import mock

import duckdb
from fastapi.testclient import TestClient

from scripts.dashboards import api, market_data_routes


class SparklineTests(unittest.TestCase):
    def setUp(self):
        con = duckdb.connect()
        self.addCleanup(con.close)
        con.execute(
            """CREATE TABLE spark_t AS SELECT * FROM (VALUES
                 (DATE '2026-12-16', 3, 1, 'Holofoil', '[1.0,2.0,3.0,4.0,5.0,6.0,7.0,8.0]'),
                 (DATE '2026-12-16', 3, 1, 'Normal', '[9.0]'),
                 (DATE '2026-12-16', 3, 2, 'Collector''s Foil', '[5.0,6.0]')
               ) t(latest_date, categoryId, productId, subTypeName, prices_json)"""
        )

        def run(sql, params=None):
            cursor = con.execute(sql)
            return [d[0] for d in cursor.description], cursor.fetchall()

        for name, value in (("q", run), ("sparkline_snapshot_from", lambda _category: "spark_t")):
            patcher = mock.patch.object(market_data_routes, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.client = TestClient(api.app)

    def get(self, *items, days=90):
        return self.client.get("/sparklines", params={"item": list(items), "days": days})

    def test_returns_each_printing_by_row_key(self):
        response = self.get("1||Holofoil", "2||Collector's Foil", "404||Normal", days=7)
        self.assertEqual(response.json(), {"days": 7, "items": {
            "1||Holofoil": [2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0],
            "2||Collector's Foil": [5.0, 6.0],
            "404||Normal": [],
        }})

    def test_browsers_may_reuse_the_answer(self):
        self.assertIn("max-age", self.get("1||Normal").headers["cache-control"])

    def test_bad_or_missing_items_give_an_empty_answer(self):
        self.assertEqual(self.get().json()["items"], {})
        self.assertEqual(self.get("x||Normal", "").json()["items"], {})

    def test_the_old_post_form_gives_the_same_answer(self):
        items = [{"productId": 1, "subTypeName": "Holofoil"}, {"productId": 2, "subTypeName": "Collector's Foil"}]
        old = self.client.post("/sparkline_batch", json={"items": items, "days": 90})
        self.assertEqual(old.json(), self.get("1||Holofoil", "2||Collector's Foil").json())


if __name__ == "__main__":
    unittest.main()
