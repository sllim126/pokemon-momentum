#!/usr/bin/env python3
"""
Audit the store's visible products and classify how each one is priced.

Reads poke6s.com's own database (data/storefront/store.db; until 2026-12-01 the April Squarespace
export). Each visible product is "automated" (it has a row in data/market_prices_latest.csv),
"manual_expected" (a manual rule, or an accessory such as a play mat, which has no market price),
"hold_expected" (listed in data/store_price_audit_expectations.csv) or "missing_unexpected". The
nightly update runs it and logs a warning when anything is missing_unexpected.
"""

from __future__ import annotations

import csv
import sqlite3
from collections import Counter
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
STORE_DB = REPO_ROOT / "data" / "storefront" / "store.db"
RULES_CSV = REPO_ROOT / "data" / "store_price_rules.csv"
MARKET_CSV = REPO_ROOT / "data" / "market_prices_latest.csv"
EXPECTATIONS_CSV = REPO_ROOT / "data" / "store_price_audit_expectations.csv"


def load_rule_modes(path: Path) -> dict[str, str]:
    modes: dict[str, str] = {}
    with path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            sku = str(row.get("sku") or "").strip()
            if sku:
                modes[sku] = str(row.get("pricing_mode") or "").strip()
    return modes


def load_market_skus(path: Path) -> set[str]:
    skus: set[str] = set()
    if not path.exists():
        return skus
    with path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            sku = str(row.get("sku") or "").strip()
            if sku:
                skus.add(sku)
    return skus


def load_expectations(path: Path) -> dict[str, dict[str, str]]:
    expectations: dict[str, dict[str, str]] = {}
    if not path.exists():
        return expectations
    with path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            sku = str(row.get("sku") or "").strip()
            if sku:
                expectations[sku] = {
                    "classification": str(row.get("classification") or "").strip(),
                    "note": str(row.get("note") or "").strip(),
                }
    return expectations


def iter_visible_store_rows(store_db: Path):
    """The store's visible products, read-only from store.db."""
    con = sqlite3.connect(f"file:{store_db}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "SELECT sku, title, price_cents, stock, kind FROM products "
            "WHERE visible = 1 AND sku IS NOT NULL AND sku <> '' ORDER BY sku"
        ).fetchall()
    finally:
        con.close()
    for sku, title, price_cents, stock, kind in rows:
        yield {
            "sku": sku.strip(),
            "title": (title or "").strip(),
            "price": f"{(price_cents or 0) / 100:.2f}",
            "stock": str(stock if stock is not None else ""),
            "kind": (kind or "").strip(),
        }


def classify_sku(
    sku: str,
    rule_modes: dict[str, str],
    market_skus: set[str],
    expectations: dict[str, dict[str, str]],
    kind: str = "",
) -> tuple[str, str]:
    rule_mode = rule_modes.get(sku, "")
    expected = expectations.get(sku)

    if sku in market_skus:
        return "automated", "Included in generated pricing targets"
    if rule_mode == "manual":
        return "manual_expected", "Manual pricing rule"
    if kind == "accessory" and sku not in rule_modes:
        return "manual_expected", "Accessory: no market price, priced by hand"
    if expected is not None:
        return expected["classification"], expected["note"]
    if sku in rule_modes:
        return "missing_unexpected", "Has pricing rule but is missing from generated targets"
    return "missing_unexpected", "Visible SKU has no pricing rule or expectation"


def build_audit_rows() -> list[dict[str, str]]:
    rule_modes = load_rule_modes(RULES_CSV)
    market_skus = load_market_skus(MARKET_CSV)
    expectations = load_expectations(EXPECTATIONS_CSV)

    rows: list[dict[str, str]] = []
    for row in iter_visible_store_rows(STORE_DB):
        classification, note = classify_sku(row["sku"], rule_modes, market_skus, expectations, row["kind"])
        rows.append(
            {
                **row,
                "classification": classification,
                "note": note,
            }
        )
    rows.sort(key=lambda item: (item["classification"], item["sku"]))
    return rows


def main() -> int:
    rows = build_audit_rows()
    counts = Counter(row["classification"] for row in rows)

    print(f"Visible SKUs audited: {len(rows)}")
    for name in ["automated", "manual_expected", "hold_expected", "missing_unexpected"]:
        print(f"{name}: {counts.get(name, 0)}")

    for name in ["missing_unexpected", "hold_expected", "manual_expected"]:
        matching = [row for row in rows if row["classification"] == name]
        if not matching:
            continue
        print(f"\n{name}:")
        for row in matching:
            print(
                f"  {row['sku']} | {row['price']} | stock={row['stock']} | {row['title']} | {row['note']}"
            )
    return 0 if counts.get("missing_unexpected", 0) == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
