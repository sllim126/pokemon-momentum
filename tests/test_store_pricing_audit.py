from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts.utilities import audit_store_pricing_coverage


class StorePricingAuditTests(unittest.TestCase):
    def test_build_audit_rows_classifies_expected_and_missing_items(self):
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            store_db = root / "store.db"
            rules_csv = root / "rules.csv"
            market_csv = root / "market.csv"
            expectations_csv = root / "expectations.csv"

            con = sqlite3.connect(store_db)
            con.execute("CREATE TABLE products (sku TEXT, title TEXT, price_cents INTEGER, stock INTEGER, kind TEXT, visible INTEGER)")
            con.executemany("INSERT INTO products VALUES (?, ?, ?, ?, ?, ?)", [
                ("AUTO-1", "Automated Item", 1000, 5, "sealed", 1),
                ("MANUAL-1", "Manual Item", 2000, 2, "sealed", 1),
                ("HOLD-1", "Hold Item", 3000, 1, "sealed", 1),
                ("MISS-1", "Missing Item", 4000, 3, "sealed", 1),
                ("MAT-1", "Play Mat", 2500, 4, "accessory", 1),
                ("HIDDEN-1", "Hidden Item", 500, 0, "sealed", 0),
            ])
            con.commit()
            con.close()
            rules_csv.write_text(
                "sku,pricing_mode\n"
                "AUTO-1,market\n"
                "MANUAL-1,manual\n",
                encoding="utf-8",
            )
            market_csv.write_text(
                "sku,market_price,target_price\n"
                "AUTO-1,10.00,10.00\n",
                encoding="utf-8",
            )
            expectations_csv.write_text(
                "sku,classification,note\n"
                "HOLD-1,hold_expected,Waiting for release\n",
                encoding="utf-8",
            )

            with patch.object(audit_store_pricing_coverage, "STORE_DB", store_db), patch.object(
                audit_store_pricing_coverage, "RULES_CSV", rules_csv
            ), patch.object(audit_store_pricing_coverage, "MARKET_CSV", market_csv), patch.object(
                audit_store_pricing_coverage, "EXPECTATIONS_CSV", expectations_csv
            ):
                rows = audit_store_pricing_coverage.build_audit_rows()

        by_sku = {row["sku"]: row for row in rows}
        self.assertEqual(by_sku["AUTO-1"]["classification"], "automated")
        self.assertEqual(by_sku["MANUAL-1"]["classification"], "manual_expected")
        self.assertEqual(by_sku["HOLD-1"]["classification"], "hold_expected")
        self.assertEqual(by_sku["MISS-1"]["classification"], "missing_unexpected")
        self.assertEqual(by_sku["MAT-1"]["classification"], "manual_expected")
        self.assertNotIn("HIDDEN-1", by_sku)
        self.assertEqual(by_sku["AUTO-1"]["price"], "10.00")


if __name__ == "__main__":
    unittest.main()
