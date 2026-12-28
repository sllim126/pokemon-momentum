"""Download PriceCharting's daily price CSV for one game and add it to the graded-price history.

Two games, one CSV each a day (`--game`, default pokemon):
- pokemon: the `pokemon-cards` file, matched to English and Japanese printings, into
  `pricecharting_prices` (plus the Chinese table below).
- lorcana: the `lorcana-cards` file, matched to Lorcana printings (category 71), into its own
  table `pricecharting_lorcana_prices`. Lorcana is admin-only until it is published
  (docs/lorcana_market_plan.md), and the Pokemon graded pages read `pricecharting_prices`
  without a game filter, so Lorcana rows must never go in that table. The owner said
  PriceCharting OK'd obtaining and using the Lorcana data (2026-12-26).

PriceCharting only publishes current prices (no history), so each nightly snapshot
is kept: the raw CSV (gzipped) under data/pricecharting/raw/ and the matched rows in
the DuckDB table `pricecharting_prices`, one row per (snapshot_date, productId,
subTypeName). Chinese cards have no TCGplayer product, so they go in their own table,
`pricecharting_chinese_prices`, keyed by PriceCharting id (pc_id). Everything
PriceCharting-derived lives in that directory and those tables so it can be deleted in one
step if the subscription ends.
Each run also loads any saved raw CSV of its game whose date is missing from the game's table
(backfill_matched; added 2026-12-28 after Lorcana's first, hand-downloaded file missed its
night), and the Chinese rows of any saved raw CSV missing from that table, so the Chinese
history goes back as far as the raw files (2026-10-09). The site keeps
the live database open, so this only works inside the nightly update (which writes to a copy).

The token comes from PRICECHARTING_API_TOKEN in the environment or the repo's .env.
"""

import argparse
import csv
import gzip
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.common.category_config import get_category_config
from scripts.common.pricecharting import chinese_rows, choose_lorcana_subtype, choose_subtype, fill_ids_from_siblings, match_rows, parse_row

DATA_DIR = Path("/app/data")
RAW_DIR = DATA_DIR / "pricecharting" / "raw"
DB_PATH = DATA_DIR / "processed" / "prices_db.duckdb"
EXTRACTED_DIR = DATA_DIR / "extracted"
TABLE = "pricecharting_prices"
CHINESE_TABLE = "pricecharting_chinese_prices"
CSV_URL = "https://www.pricecharting.com/price-guide/download-custom"
USER_AGENT = "Poke6sMarket/1.0.0"

# game -> PriceCharting CSV category, our TCGplayer categories, table, and printing chooser.
GAMES = {
    # English and Japanese: one PriceCharting CSV covers both.
    "pokemon": {"pc_category": "pokemon-cards", "category_ids": (3, 85), "table": "pricecharting_prices", "chinese": True, "chooser": choose_subtype, "fill_ids": False},
    "lorcana": {"pc_category": "lorcana-cards", "category_ids": (71,), "table": "pricecharting_lorcana_prices", "chinese": False, "chooser": choose_lorcana_subtype, "fill_ids": True},
}
CATEGORY_IDS = GAMES["pokemon"]["category_ids"]

# Price columns kept from the CSV (see scripts/common/pricecharting.py for the mapping).
PRICE_FIELDS = ["ungraded", "grade7", "grade8", "grade9", "grade9_5", "psa10", "bgs10", "cgc10", "sgc10"]


def parse_args() -> argparse.Namespace:
    """--date records a snapshot under another date; --reload re-matches a saved file."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--game", choices=sorted(GAMES), default="pokemon", help="Which PriceCharting CSV (default: pokemon).")
    parser.add_argument("--date", help="Snapshot date to record (default: today, UTC).")
    parser.add_argument("--reload", action="store_true", help="Re-match an existing raw file without downloading.")
    return parser.parse_args()


def api_token() -> str:
    """The PriceCharting token from the environment, falling back to the repo's .env file."""
    token = os.getenv("PRICECHARTING_API_TOKEN", "").strip()
    env_file = ROOT / ".env"
    if not token and env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "PRICECHARTING_API_TOKEN":
                token = value.strip().strip("'\"")
    return token


def download(raw_path: Path, pc_category: str = "pokemon-cards") -> None:
    """Download today's CSV and save it gzipped at raw_path (via a temp file, so a failed
    download never leaves a half-written snapshot behind)."""
    token = api_token()
    if not token:
        raise SystemExit("PRICECHARTING_API_TOKEN is not set; skipping PriceCharting download.")
    response = requests.get(
        CSV_URL,
        params={"t": token, "category": pc_category},
        headers={"User-Agent": USER_AGENT},
        timeout=600,
    )
    if response.status_code != 200 or not response.content.startswith(b"id,"):
        # Never echo the URL: it contains the token.
        raise SystemExit(f"PriceCharting download failed: HTTP {response.status_code}, {len(response.content)} bytes")
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = raw_path.with_suffix(".tmp")
    with gzip.open(tmp_path, "wb") as f:
        f.write(response.content)
    tmp_path.rename(raw_path)
    print(f"Downloaded {len(response.content):,} bytes -> {raw_path}")


def tracked_subtypes(con: duckdb.DuckDBPyConnection, category_ids=CATEGORY_IDS) -> dict[int, set[str]]:
    """Printings we have prices for, per TCGplayer product, across the given categories
    (English and Japanese by default)."""
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    subtypes: dict[int, set[str]] = defaultdict(set)
    for category_id in category_ids:
        category = get_category_config(category_id)
        source = category.product_signal_table
        if source not in tables:
            csv_path = EXTRACTED_DIR / category.product_signal_csv
            if not csv_path.exists():
                continue
            source = f"read_csv_auto('{csv_path}')"
        for product_id, subtype in con.execute(f"SELECT DISTINCT productId, subTypeName FROM {source}").fetchall():
            subtypes[int(product_id)].add(subtype)
    return subtypes


def read_raw(raw_path: Path) -> list[dict]:
    """Parsed rows of one saved PriceCharting CSV."""
    with gzip.open(raw_path, "rt", encoding="utf-8", newline="") as f:
        return [row for row in (parse_row(r) for r in csv.DictReader(f)) if row]


def store_chinese(con: duckdb.DuckDBPyConnection, rows: list[dict], snapshot_date: str) -> int:
    """Replace one day's Chinese rows; returns how many were stored."""
    columns = ["pc_id", "tcg_id", "set_name", "product_name", "printing_tag", *PRICE_FIELDS, "sales_volume", "release_date"]
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {CHINESE_TABLE} (
            snapshot_date DATE,
            pc_id BIGINT,
            tcg_id BIGINT,
            set_name VARCHAR,
            product_name VARCHAR,
            printing_tag VARCHAR,
            {", ".join(f"{field} DOUBLE" for field in PRICE_FIELDS)},
            sales_volume BIGINT,
            release_date VARCHAR
        )
        """
    )
    con.execute(f"DELETE FROM {CHINESE_TABLE} WHERE snapshot_date = ?", [snapshot_date])
    chinese = chinese_rows(rows)
    frame = pd.DataFrame([{c: row[c] for c in columns} for row in chinese], columns=columns)
    frame.insert(0, "snapshot_date", pd.Timestamp(snapshot_date).date())
    con.register("pc_chinese", frame)
    try:
        con.execute(f"INSERT INTO {CHINESE_TABLE} (snapshot_date, {', '.join(columns)}) SELECT snapshot_date, {', '.join(columns)} FROM pc_chinese")
    finally:
        con.unregister("pc_chinese")
    return len(chinese)


def backfill_chinese(con: duckdb.DuckDBPyConnection) -> int:
    """Load the Chinese rows of saved raw CSVs whose date isn't in the Chinese table yet.

    Returns the number of days added. Run after store_chinese, so the table exists.
    """
    stored = {str(d) for (d,) in con.execute(f"SELECT DISTINCT snapshot_date FROM {CHINESE_TABLE}").fetchall()}
    added = 0
    for raw_path in sorted(RAW_DIR.glob("pokemon-cards-*.csv.gz")):
        snapshot_date = raw_path.name.removeprefix("pokemon-cards-").removesuffix(".csv.gz")
        if snapshot_date not in stored:
            store_chinese(con, read_raw(raw_path), snapshot_date)
            added += 1
    return added


COLUMNS = ["productId", "subTypeName", "pc_id", "set_name", "product_name", "printing_tag", *PRICE_FIELDS, "sales_volume", "release_date"]


def store_matched(con: duckdb.DuckDBPyConnection, game: dict, rows: list[dict], snapshot_date: str,
                  subtypes: dict[int, set[str]]) -> tuple[int, dict]:
    """Match one day's parsed rows and replace that day in the game's table.

    Returns (printings stored, match stats). `rows` may be changed in place (ids filled from
    sibling rows, for Lorcana)."""
    table = game["table"]
    filled = fill_ids_from_siblings(rows) if game["fill_ids"] else 0
    matched, stats = match_rows(rows, subtypes, chooser=game["chooser"])
    stats["ids_from_siblings"] = filled
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            snapshot_date DATE,
            productId BIGINT,
            subTypeName VARCHAR,
            pc_id BIGINT,
            set_name VARCHAR,
            product_name VARCHAR,
            printing_tag VARCHAR,
            {", ".join(f"{field} DOUBLE" for field in PRICE_FIELDS)},
            sales_volume BIGINT,
            release_date VARCHAR
        )
        """
    )
    con.execute(f"DELETE FROM {table} WHERE snapshot_date = ?", [snapshot_date])
    # One bulk insert from a DataFrame; row-by-row executemany takes minutes in DuckDB.
    frame = pd.DataFrame([{c: row[c] for c in COLUMNS} for row in matched], columns=COLUMNS)
    frame.insert(0, "snapshot_date", pd.Timestamp(snapshot_date).date())
    con.register("pc_snapshot", frame)
    try:
        con.execute(f"INSERT INTO {table} (snapshot_date, {', '.join(COLUMNS)}) SELECT snapshot_date, {', '.join(COLUMNS)} FROM pc_snapshot")
    finally:
        con.unregister("pc_snapshot")
    return len(matched), stats


def backfill_matched(con: duckdb.DuckDBPyConnection, game: dict, subtypes: dict[int, set[str]]) -> list[str]:
    """Load every saved raw file of this game whose day isn't in its table yet; returns those days.

    PriceCharting keeps no history, so a downloaded day that never reached the table would
    otherwise be lost: for example a file downloaded by hand after that night's run (Lorcana's
    first file, 2026-12-26). Old days are matched to today's printings. Run after the day's own
    store_matched, so the table exists. No download: only files already on disk."""
    prefix = f"{game['pc_category']}-"
    stored = {str(d) for (d,) in con.execute(f"SELECT DISTINCT snapshot_date FROM {game['table']}").fetchall()}
    added = []
    for raw_path in sorted(RAW_DIR.glob(f"{prefix}*.csv.gz")):
        day = raw_path.name.removeprefix(prefix).removesuffix(".csv.gz")
        if day not in stored:
            store_matched(con, game, read_raw(raw_path), day, subtypes)
            added.append(day)
    return added


def main() -> int:
    """Download (once a day), match rows to our printings, and replace that day's rows; then
    load any earlier saved day missing from the table."""
    args = parse_args()
    game = GAMES[args.game]
    table = game["table"]
    snapshot_date = args.date or datetime.now(timezone.utc).date().isoformat()
    # Raw files are named by PriceCharting category, so each game keeps its own daily file.
    raw_path = RAW_DIR / f"{game['pc_category']}-{snapshot_date}.csv.gz"

    if raw_path.exists():
        print(f"Raw snapshot for {snapshot_date} already downloaded; PriceCharting asks for one pull a day.")
    elif args.reload:
        print(f"ERROR: --reload given but {raw_path} does not exist.")
        return 1
    else:
        download(raw_path, game["pc_category"])

    rows = read_raw(raw_path)

    con = duckdb.connect(str(DB_PATH))
    try:
        subtypes = tracked_subtypes(con, game["category_ids"])
        stored, stats = store_matched(con, game, rows, snapshot_date, subtypes)
        backfilled = backfill_matched(con, game, subtypes)
        chinese_count = chinese_backfilled = None
        if game["chinese"]:
            chinese_count = store_chinese(con, rows, snapshot_date)
            chinese_backfilled = backfill_chinese(con)
        total_dates = con.execute(f"SELECT COUNT(DISTINCT snapshot_date) FROM {table}").fetchone()[0]
    finally:
        con.close()

    print(f"PriceCharting {args.game} {snapshot_date}: {stats}")
    print(f"Stored {stored:,} matched printings; history now covers {total_dates} day(s).")
    if backfilled:
        print(f"Loaded {len(backfilled)} saved earlier day(s) missing from {table}: {', '.join(backfilled)}")
    if chinese_count is not None:
        print(f"Stored {chinese_count:,} Chinese cards (by PriceCharting id); filled in {chinese_backfilled} earlier day(s).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
