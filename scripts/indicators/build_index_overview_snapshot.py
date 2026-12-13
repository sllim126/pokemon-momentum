"""Build the JSON snapshot for every index of one category (index_config.INDEX_DEFINITIONS).

Each payload is saved for /index-overview-data. Three kinds (market_indexes._build_index_overview_payload):
- era indexes: level series, holdings, included sets and reshuffles, from the parquet price
  history;
- market indexes (whole market, singles, sealed): equal-weighted over every product priced
  $2+, from the parquet history with the night's odd-sale overrides (cleaned prices);
- graded indexes (admin-only): equal-weighted over PriceCharting's graded prices
  (pricecharting_prices).
The nightly update runs this after the parquet export, and after the odd-sales and
PriceCharting steps, so the newest day is included.
"""

import argparse
import sys
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.dashboards.market_indexes import (
    _build_index_overview_payload,
    index_overview_keys_for_category,
    save_index_overview_snapshot,
)


def parse_args() -> argparse.Namespace:
    """--category-id, and optional --index keys to rebuild only those indexes (default: every index of the category)."""
    parser = argparse.ArgumentParser(
        description="Build persisted index overview payload snapshots for one category."
    )
    parser.add_argument(
        "--category-id",
        type=int,
        default=3,
        help="Category ID to snapshot. Default: 3 (Pokemon).",
    )
    parser.add_argument(
        "--index",
        action="append",
        default=[],
        help="Optional index key to build. Can be passed multiple times.",
    )
    return parser.parse_args()


def main() -> int:
    """Build and save the payload of each requested index (market_indexes._build_index_overview_payload).

    Reads the price history and writes JSON files only, so it is safe to run while the site is
    up (about 4 minutes for both markets: 2.5 for the era indexes, 1.3 for the market indexes,
    a few seconds for the graded ones). Returns 1 if the category has no indexes.
    """
    args = parse_args()
    requested_indexes = [str(value or "").strip().lower() for value in args.index if str(value or "").strip()]
    index_keys = requested_indexes or index_overview_keys_for_category(args.category_id)
    if not index_keys:
        print(f"No eligible index overview snapshots found for category_id={args.category_id}.")
        return 1

    built_count = 0
    for index_key in index_keys:
        payload = _build_index_overview_payload(category_id=args.category_id, index_key=index_key)
        path = save_index_overview_snapshot(args.category_id, index_key, payload)
        built_count += 1
        print(f"Built {index_key} -> {path}")

    print(f"Built {built_count} index overview snapshot(s) for category_id={args.category_id}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
