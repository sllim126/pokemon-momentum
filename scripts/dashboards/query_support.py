"""Shared query helpers for the web server (api.py): the database connection, table pickers and SQL builders.

- get_con() / q(sql): one shared read-only DuckDB connection for the whole server (each call
  uses its own cursor); q returns (columns, rows) with values made JSON-safe.
- *_from(category_id): the table a route should read for a market (prices, products, groups,
  each nightly snapshot), falling back to a CSV under data/extracted when the table is
  missing. Table names come from scripts/common/category_config.py.
- build_metadata_cte, build_generation_case, build_pullback_sql, build_set_basket_filter...:
  SQL fragments shared by several routes (names and images, era of a set, Pullbacks rules).
- gap_scaled_threshold / recent_feed_dates: lower activity bars when the price feed missed
  days, so lists don't empty out after an outage.

Paths are container paths (/app/...): run this inside the pokemon-momentum container.
"""

import csv
import math
import os
import threading
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
from fastapi import HTTPException

from scripts.common.category_config import get_category_config
from scripts.common.product_classification import get_product_class_sql, get_product_kind_sql


DATA_ROOT = Path("/app/data")
EXTRACTED_DIR = DATA_ROOT / "extracted"
PROCESSED_DIR = DATA_ROOT / "processed"
OUTPUT_DIR = Path("/app/output")
DB_PATH = PROCESSED_DIR / "prices_db.duckdb"
PARQUET_ROOT = DATA_ROOT / "parquet"
PARQUET_GLOB = str(PARQUET_ROOT / "**/*.parquet")

PRODUCT_CLASS_SQL = get_product_class_sql("p")
PRODUCT_KIND_SQL = get_product_kind_sql("p")

# Exact set-level overrides are safer than trying to keep stretching the era
# heuristics to fit every promo, subset, or custom supplemental release.
# This table is expected to grow as real-world metadata edge cases are found,
# especially for JP Mega-era releases that use multiple parallel prefixes.
GENERATION_OVERRIDES = {
    1522: "XY",      # Kalos Starter Set is the XY-series introduction despite its 2013 date.
    17688: "SWSH",   # Crown Zenith
    17689: "SWSH",   # Crown Zenith: Galarian Gallery
    1384: "DP/HGSS", # Supreme Victors
    2175: "DP/HGSS", # Burger King Promos (2008 Diamond & Pearl and 2009 Platinum promo cards)
    1414: "POP",     # POP Series 7
    1422: "POP",     # POP Series 1
    1432: "POP",     # POP Series 6
    1439: "POP",     # POP Series 5
    1442: "POP",     # POP Series 3
    1446: "POP",     # POP Series 9
    1447: "POP",     # POP Series 2
    1450: "POP",     # POP Series 8
    1452: "POP",     # POP Series 4
    24380: "MEG",    # ME01: Mega Evolution
    24451: "MEG",    # ME: Mega Evolution Promo
    24448: "MEG",    # ME02: Phantasmal Flames
    24444: "MEG",    # MBG: MEGA Starter Set Mega Gengar ex
    24445: "MEG",    # MBD: MEGA Starter Set Mega Diancie ex
    24541: "MEG",    # ME: Ascended Heroes
    24461: "MEG",    # MEE: Mega Evolution Energies
    24459: "MEG",    # M2: Inferno X
    24499: "MEG",    # M2a: High Class Pack: MEGA Dream ex
    24607: "MEG",    # MP1: Start Deck 100 Battle Collection CoroCiao Version
    24587: "MEG",    # ME03: Perfect Order
    24600: "MEG",    # M3: Nihil Zero
    24655: "MEG",    # ME04: Chaos Rising
}


def category_config(category_id: int):
    return get_category_config(category_id)


# ---- Cached source checks and the shared database connection ------------------------
#
# Every request used to open the 13 GB DuckDB file several times just to ask which tables
# exist (~100 ms each), query the parquet history to see whether a market is in it
# (~270 ms), and open the file again for each query (~80 ms). Those answers only change
# when the nightly update rebuilds the data, so they are worked out once and remembered.
# SOURCE_CHECK_TTL_SECONDS is a backstop. Failed checks (for example a locked database) are
# never remembered.
#
# Since 2026-11-19 the nightly update no longer stops the website: it writes a copy of the
# database and then renames the copy over prices_db.duckdb in one step
# (scripts/pipeline/run_daily_update_host.sh). get_con() notices the new file (its inode
# changes), opens it, forgets every remembered answer and runs the data-swap hooks (api.py
# registers its own cache clearing and start-up jobs). The old connection keeps working for
# queries already running on it and is closed RETIRE_AFTER_SECONDS later.
#
# Why the file is opened through a hard link (processed/.open/prices_db.<device>-<inode>.duckdb)
# and not by its own name: DuckDB keeps one database per path inside a process, so connecting
# to the same path again while the old connection is open hands back the OLD file. A link
# named after the inode is a new path for each new file. Links cost no space; old ones are
# removed as soon as the new file is open (an open file stays readable after its last name
# is gone, so the retired connection is unaffected).
SOURCE_CHECK_TTL_SECONDS = 600
RETIRE_AFTER_SECONDS = 120
_table_names_cache: tuple[float, frozenset] | None = None
_parquet_category_cache: dict[int, tuple[float, bool]] = {}
_shared_con = None
_shared_con_id: tuple[int, int] | None = None   # (device, inode) of the file it opened
_retired_cons: list[tuple[float, object]] = []   # (retired at, connection), closed later
_shared_con_lock = threading.Lock()
_data_swap_hooks: list = []


def on_data_swap(hook) -> None:
    """Run hook() (in a background thread) whenever a new database file is noticed."""
    _data_swap_hooks.append(hook)


def _file_id(path: Path) -> tuple[int, int] | None:
    try:
        st = os.stat(path)
    except OSError:
        return None
    return (st.st_dev, st.st_ino)


def _alias_dir() -> Path:
    return DB_PATH.parent / ".open"


def _open_path(file_id: tuple[int, int]) -> str:
    """The path to open the current database file by: its per-inode hard link (see above).
    Falls back to the file's own name if the link can't be made (then a swap is only picked
    up after a restart)."""
    alias = _alias_dir() / f"{DB_PATH.stem}.{file_id[0]}-{file_id[1]}{DB_PATH.suffix}"
    try:
        if not alias.exists():
            alias.parent.mkdir(exist_ok=True)
            os.link(DB_PATH, alias)
        if _file_id(alias) == file_id:
            return str(alias)
    except OSError as exc:
        print(f"Could not link {DB_PATH.name} under {alias.parent}: {exc}", flush=True)
    return str(DB_PATH)


def _remove_other_aliases(keep: str) -> None:
    """Delete the links to older database files, so their disk space is freed once closed."""
    folder = _alias_dir()
    if not folder.is_dir():
        return
    for link in folder.glob(f"{DB_PATH.stem}.*{DB_PATH.suffix}"):
        if str(link) != keep:
            try:
                link.unlink()
            except OSError:
                pass


def _forget_answers() -> None:
    """Drop every remembered answer that came from the database (not the connection)."""
    global _table_names_cache
    _table_names_cache = None
    _parquet_category_cache.clear()
    _release_dates_cache.clear()
    _feed_dates_cache.clear()


def _run_swap_hooks() -> None:
    for hook in list(_data_swap_hooks):
        try:
            hook()
        except Exception as exc:  # noqa: BLE001 - one failing hook must not stop the others
            print(f"Data swap hook {getattr(hook, '__name__', hook)} failed: {exc}", flush=True)


def _close_retired(now: float, force: bool = False) -> None:
    """Close connections retired long enough ago that no query can still be using them."""
    keep = []
    for retired_at, con in _retired_cons:
        if force or now - retired_at >= RETIRE_AFTER_SECONDS:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass
        else:
            keep.append((retired_at, con))
    _retired_cons[:] = keep


def clear_source_caches() -> None:
    """Forget the cached table list and parquet checks and close the shared connection."""
    global _shared_con, _shared_con_id
    _forget_answers()
    with _shared_con_lock:
        if _shared_con is not None:
            try:
                _shared_con.close()
            except Exception:  # noqa: BLE001 - closing a dead connection is fine
                pass
        _shared_con = None
        _shared_con_id = None
        _close_retired(0, force=True)


def _fresh(cached_at: float) -> bool:
    return time.monotonic() - cached_at < SOURCE_CHECK_TTL_SECONDS


def has_parquet() -> bool:
    return PARQUET_ROOT.exists() and any(PARQUET_ROOT.rglob("*.parquet"))


def parquet_has_category(category_id: int) -> bool:
    """Whether the parquet price history has rows for a category (remembered; see above)."""
    cached = _parquet_category_cache.get(category_id)
    if cached and _fresh(cached[0]):
        return cached[1]
    if not has_parquet():
        return False
    con = duckdb.connect()
    try:
        row = con.execute(
            f"""
            SELECT 1
            FROM read_parquet('{PARQUET_GLOB}')
            WHERE categoryId = ?
            LIMIT 1
            """,
            [category_id],
        ).fetchone()
        found = row is not None
    finally:
        con.close()
    _parquet_category_cache[category_id] = (time.monotonic(), found)
    return found


def prices_from(category_id: int | None = None) -> str:
    if has_parquet() and (category_id is None or parquet_has_category(category_id)):
        return f"read_parquet('{PARQUET_GLOB}')"
    return "pokemon_prices"


def db_has_table(name: str) -> bool:
    """Whether the DuckDB file has a table (the table list is remembered; see above)."""
    global _table_names_cache
    if _table_names_cache and _fresh(_table_names_cache[0]):
        return name in _table_names_cache[1]
    file_id = _file_id(DB_PATH)
    if file_id is None:
        return False
    try:
        # Same path as the shared connection, so DuckDB reuses that open database.
        con = duckdb.connect(_open_path(file_id), read_only=True)
    except duckdb.IOException:
        # When another process holds the DuckDB write/read lock, metadata checks
        # should gracefully fall back to CSV/parquet sources instead of taking
        # the whole dashboard down.
        return False
    try:
        tables = frozenset(row[0] for row in con.execute("SHOW TABLES").fetchall())
    finally:
        con.close()
    _table_names_cache = (time.monotonic(), tables)
    return name in tables


def first_existing_path(*paths: Path) -> Path | None:
    for path in paths:
        if path.exists():
            return path
    return None


def prefer_csv_source(csv_path: Path | None) -> bool:
    """Prefer CSV metadata exports whenever they exist.

    The dashboard has repeatedly hit stale placeholder names in DuckDB metadata
    tables even after the CSV export was corrected. The CSV export is the safer
    source of truth for product/group naming because it is rebuilt directly from
    the upstream metadata pull and is small enough to read on demand.
    """
    return csv_path is not None and csv_path.exists()


def products_from(category_id: int) -> str:
    category = category_config(category_id)
    csv_path = first_existing_path(
        EXTRACTED_DIR / category.products_csv,
        OUTPUT_DIR / category.products_csv,
    )
    if db_has_table(category.products_table) and not prefer_csv_source(csv_path):
        return category.products_table
    if csv_path is None:
        raise HTTPException(status_code=500, detail=f"{category.products_table} metadata not found")
    return f"read_csv_auto('{csv_path}')"


def groups_from(category_id: int) -> str:
    category = category_config(category_id)
    csv_path = first_existing_path(
        EXTRACTED_DIR / category.groups_csv,
        OUTPUT_DIR / category.groups_csv,
    )
    if db_has_table(category.groups_table) and not prefer_csv_source(csv_path):
        return category.groups_table
    if csv_path is None:
        raise HTTPException(status_code=500, detail=f"{category.groups_table} metadata not found")
    return f"read_csv_auto('{csv_path}')"


def product_signal_from(category_id: int) -> str:
    category = category_config(category_id)
    if db_has_table(category.product_signal_table):
        return category.product_signal_table
    csv_path = EXTRACTED_DIR / category.product_signal_csv
    if csv_path.exists():
        return f"read_csv_auto('{csv_path}')"
    raise HTTPException(status_code=500, detail=f"{category.product_signal_table} snapshot not found")


def group_signal_from(category_id: int) -> str:
    category = category_config(category_id)
    if db_has_table(category.group_signal_table):
        return category.group_signal_table
    csv_path = EXTRACTED_DIR / category.group_signal_csv
    if csv_path.exists():
        return f"read_csv_auto('{csv_path}')"
    raise HTTPException(status_code=500, detail=f"{category.group_signal_table} snapshot not found")


def sparkline_snapshot_from(category_id: int) -> str:
    category = category_config(category_id)
    if db_has_table(category.sparkline_snapshot_table):
        return category.sparkline_snapshot_table
    csv_path = EXTRACTED_DIR / category.sparkline_snapshot_csv
    if csv_path.exists():
        return f"read_csv_auto('{csv_path}')"
    raise HTTPException(status_code=500, detail=f"{category.sparkline_snapshot_table} snapshot not found")


def health_snapshot_from(category_id: int) -> str:
    category = category_config(category_id)
    if db_has_table(category.health_snapshot_table):
        return category.health_snapshot_table
    csv_path = EXTRACTED_DIR / category.health_snapshot_csv
    if csv_path.exists():
        return f"read_csv_auto('{csv_path}')"
    raise HTTPException(status_code=500, detail=f"{category.health_snapshot_table} snapshot not found")


def series_snapshot_from(category_id: int) -> str:
    category = category_config(category_id)
    if db_has_table(category.series_snapshot_table):
        return category.series_snapshot_table
    csv_path = EXTRACTED_DIR / category.series_snapshot_csv
    if csv_path.exists():
        return f"read_csv_auto('{csv_path}')"
    raise HTTPException(status_code=500, detail=f"{category.series_snapshot_table} snapshot not found")


def long_series_snapshot_from(category_id: int) -> str | None:
    """The weekly older-history table (see build_series_snapshot.py), or None until the
    nightly update has built it; callers then fall back to the raw price history."""
    category = category_config(category_id)
    if db_has_table(category.long_series_snapshot_table):
        return category.long_series_snapshot_table
    csv_path = EXTRACTED_DIR / category.long_series_snapshot_csv
    if csv_path.exists():
        return f"read_csv_auto('{csv_path}')"
    return None


def screener_snapshot_from(category_id: int) -> str:
    category = category_config(category_id)
    if db_has_table(category.screener_snapshot_table):
        return category.screener_snapshot_table
    csv_path = EXTRACTED_DIR / category.screener_snapshot_csv
    if csv_path.exists():
        return f"read_csv_auto('{csv_path}')"
    raise HTTPException(status_code=500, detail=f"{category.screener_snapshot_table} snapshot not found")


def get_con():
    """A connection for one query; close it when done.

    Returns a cursor on one shared read-only connection to the DuckDB file, opened on first
    use (cursors are DuckDB's way to use one connection from several threads, and closing
    a cursor leaves the shared connection open). While the site runs it holds a read lock,
    so nothing may write to this file in place: the nightly update writes a copy and swaps
    it in (see the notes above _table_names_cache), and each call here checks whether the
    file was swapped (one stat call). If the file is missing or locked by a writer, falls
    back to an in-memory connection so queries on CSV/parquet sources still work.
    """
    global _shared_con, _shared_con_id
    file_id = _file_id(DB_PATH)
    if file_id is None:
        return duckdb.connect()
    swapped = False
    with _shared_con_lock:
        if _shared_con is not None and file_id != _shared_con_id:
            # A new database file: retire the old connection (queries running on it finish)
            # and forget what was remembered from it.
            now = time.monotonic()
            _retired_cons.append((now, _shared_con))
            _shared_con = None
            _forget_answers()
            swapped = True
        if _retired_cons:
            _close_retired(time.monotonic())
        if _shared_con is None:
            path = _open_path(file_id)
            try:
                _shared_con = duckdb.connect(path, read_only=True)
                _shared_con_id = file_id
            except duckdb.IOException:
                return duckdb.connect()
            _remove_other_aliases(keep=path)
        cursor = _shared_con.cursor()
    if swapped:
        print("New price database noticed; reopened it and cleared cached answers.", flush=True)
        threading.Thread(target=_run_swap_hooks, name="data-swap-hooks", daemon=True).start()
    return cursor


def q(sql: str, params=None):
    con = get_con()
    try:
        if params is None:
            cur = con.execute(sql)
        else:
            cur = con.execute(sql, params)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        return cols, rows
    finally:
        con.close()


# --- Feed-gap scaling for screener activity thresholds -------------------------------
#
# The Discover screeners require trading activity such as "10 different prices in the last
# 30 days" or "4 readings in the last 7 days". Those numbers assume a price every day. After
# a gap in the feed (TCGCSV had none from 2026-09-16 to 2026-10-07) no card can reach them
# and every list goes empty, so each threshold is scaled to the days of data that actually
# exist in its window. With a complete feed the thresholds are unchanged.

FEED_DATES_TTL_SECONDS = 600  # re-read after the nightly update within ten minutes
FEED_DATES_LOOKBACK_DAYS = 400
_feed_dates_cache: dict[int, tuple[float, list]] = {}


def recent_feed_dates(category_id: int) -> list:
    """Dates (newest first) in the last ~400 days that have any prices for a category.

    Cached for FEED_DATES_TTL_SECONDS because the query scans the price history (~1 s).
    Returns an empty list if the price source can't be read.
    """
    cached = _feed_dates_cache.get(category_id)
    if cached and time.monotonic() - cached[0] < FEED_DATES_TTL_SECONDS:
        return cached[1]
    source = prices_from(category_id)
    try:
        _, rows = q(
            f"""
            WITH d AS (SELECT MAX(date) AS max_date FROM {source} WHERE categoryId = {int(category_id)})
            SELECT DISTINCT date
            FROM {source}
            WHERE categoryId = {int(category_id)}
              AND date >= (SELECT max_date FROM d) - INTERVAL {FEED_DATES_LOOKBACK_DAYS} DAY
            ORDER BY date DESC
            """
        )
        dates = [row[0] for row in rows]
    except Exception:  # noqa: BLE001 - scaling must never break a screener
        dates = []
    _feed_dates_cache[category_id] = (time.monotonic(), dates)
    return dates


def gap_scaled_threshold(threshold: int, window_days: int, category_id: int, floor: int = 2) -> int:
    """Scale an activity threshold to the days of data in its look-back window.

    `window_days` matches the SQL `date >= latest - INTERVAL window_days DAY`, which spans
    window_days + 1 dates. The result keeps the same rate (threshold per full window),
    rounded up, and is never above `threshold` or below `floor` (or the threshold itself,
    if that is smaller). Example: 10 distinct prices in 30 days, with prices on only 9 of
    the last 31 dates, becomes ceil(10 * 9 / 31) = 3.
    """
    dates = recent_feed_dates(category_id)
    if not dates or window_days <= 0:
        return threshold
    start = dates[0] - timedelta(days=window_days)
    days_with_data = sum(1 for d in dates if d >= start)
    expected = window_days + 1
    if days_with_data >= expected:
        return threshold
    scaled = math.ceil(threshold * days_with_data / expected)
    return max(min(floor, threshold), min(threshold, scaled))


# ---- Set release dates ---------------------------------------------------------------
#
# TCGCSV's set "publishedOn" date is the release date for normal sets (new sets show
# pre-sale prices months before it, which is fine), but TCGplayer sometimes re-publishes
# old sets and their date jumps to that day (on 2026-10-12, POP Series 1-9 and many promo
# sets got that date). So, per set:
#   1. a hand-checked date from data/set_release_dates.csv, if listed there;
#   2. otherwise publishedOn, unless it is more than REPUBLISHED_AFTER_DAYS after the set's
#      first price (then it was re-published and the date is unknown: None).
SET_RELEASE_DATES_CSV = DATA_ROOT / "set_release_dates.csv"
REPUBLISHED_AFTER_DAYS = 300
_release_dates_cache: dict[int, tuple[float, dict]] = {}


def set_release_dates(category_id: int) -> dict[int, dict]:
    """{groupId: {"release_date": "YYYY-MM-DD" or None, "release_precision": ...}} for a market.

    release_precision is "day", "month", "approximate" (from the CSV) or "published"
    (TCGCSV's date), or "unknown". Remembered for SOURCE_CHECK_TTL_SECONDS.
    """
    cached = _release_dates_cache.get(category_id)
    if cached and _fresh(cached[0]):
        return cached[1]
    _, rows = q(
        f"""
        WITH first_price AS (
            SELECT groupId, MIN(date) AS first_price
            FROM {prices_from(category_id)}
            WHERE categoryId = {int(category_id)}
            GROUP BY groupId
        )
        SELECT g.groupId, CAST(CAST(g.publishedOn AS TIMESTAMP) AS DATE), fp.first_price
        FROM {groups_from(category_id)} g
        LEFT JOIN first_price fp ON fp.groupId = g.groupId
        """
    )
    dates: dict[int, dict] = {}
    for group_id, published, first_price in rows:
        republished = published is not None and first_price is not None and (
            (published - (first_price.date() if hasattr(first_price, "date") else first_price)).days > REPUBLISHED_AFTER_DAYS
        )
        if published is None or republished:
            dates[int(group_id)] = {"release_date": None, "release_precision": "unknown"}
        else:
            dates[int(group_id)] = {"release_date": published.isoformat(), "release_precision": "published"}
    # The hand-kept file is edited by people: a row that can't be read is skipped (and
    # printed to the server log) rather than breaking the Sets pages.
    if SET_RELEASE_DATES_CSV.exists():
        with SET_RELEASE_DATES_CSV.open(newline="", encoding="utf-8") as f:
            for line_number, row in enumerate(csv.DictReader(f), start=2):
                try:
                    if int(row["category_id"]) == int(category_id):
                        released = date.fromisoformat(row["release_date"].strip()).isoformat()
                        dates[int(row["group_id"])] = {"release_date": released, "release_precision": (row.get("precision") or "day").strip()}
                except (KeyError, TypeError, ValueError, AttributeError):
                    print(f"set_release_dates.csv line {line_number} skipped: {row}")
    _release_dates_cache[category_id] = (time.monotonic(), dates)
    return dates


def add_release_dates(cols: list, rows: list, category_id: int, group_column: str = "groupId") -> tuple[list, list]:
    """Append release_date and release_precision columns to a result keyed by groupId."""
    dates = set_release_dates(category_id)
    index = cols.index(group_column)
    out = []
    for row in rows:
        info = dates.get(int(row[index]), {"release_date": None, "release_precision": "unknown"})
        out.append(tuple(row) + (info["release_date"], info["release_precision"]))
    return cols + ["release_date", "release_precision"], out


def to_jsonable(value):
    """Turn a query value into something json.dumps accepts: missing values (None, NaN, NaT) to
    None, pandas timestamps to ISO text, numpy scalars to plain Python numbers, and lists,
    tuples and dicts converted item by item. Anything else is returned unchanged.
    """
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_jsonable(v) for v in value]
    if isinstance(value, tuple):
        return [to_jsonable(v) for v in value]
    if pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass
    return value


def build_metadata_cte(category_id: int, include_classification: bool = False, cte_name: str = "metadata") -> str:
    """Return a reusable metadata CTE for product/group name joins in dashboard queries."""
    product_fields = [
        "p.productId",
        "p.groupId",
        "COALESCE(p.name, p.cleanName, 'Product ' || CAST(p.productId AS VARCHAR)) AS productName",
        "p.imageUrl",
        "p.rarity",
        "p.number",
    ]
    if include_classification:
        product_fields.extend(
            [
                f"{PRODUCT_CLASS_SQL} AS productClass",
                f"{PRODUCT_KIND_SQL} AS productKind",
            ]
        )
    product_fields.append("COALESCE(g.name, 'Unknown Group') AS groupName")
    product_fields.append("COALESCE(g.abbreviation, '') AS groupAbbreviation")
    fields_sql = ",\n            ".join(product_fields)
    return f"""
    {cte_name} AS (
        SELECT
            {fields_sql}
        FROM {products_from(category_id)} p
        LEFT JOIN {groups_from(category_id)} g
          ON g.groupId = p.groupId
    )
    """.strip()


def build_premium_rarity_filter(column: str = "rarity") -> str:
    """Return a SQL predicate matching the premium card rarities the dashboard treats as higher-end buys."""
    lower_col = f"lower(COALESCE({column}, ''))"
    return f"""(
        {lower_col} LIKE '%double rare%'
        OR {lower_col} LIKE '%illustration rare%'
        OR {lower_col} LIKE '%special illustration rare%'
        OR {lower_col} LIKE '%ultra rare%'
        OR {lower_col} LIKE '%hyper rare%'
        OR {lower_col} LIKE '%secret rare%'
        OR {lower_col} LIKE '%amazing rare%'
    )"""


# ---- Pullbacks: "what's going down when everything is going up" -----------------------
#
# Agreed with the owner 2026-10-17 (trial in docs/todo.txt), live for a trial week. A card is
# a pullback when it has dropped a real amount from its recent high, the drop has lasted,
# and it is doing clearly worse than cards in its price band, while it is not collapsing and
# is still up over the year. Cards without a year of prices (sets under a year old) skip the
# "up over the year" test and only need to pass the rest (owner, 2026-10-29: new cards count
# too). Requiring "up since release" instead was tried and let in almost none: most new cards
# are below their release price after the usual post-release drop. roc_since_release_pct is
# returned so the lists can show it. Comparing with cards of a similar price (not the Top 151 index)
# matters: the index is high-end cards, and cheap cards would all look "behind" it.
# A pullback is "own" when the card is also well behind its own set; otherwise the whole set
# is falling ("set"), which is shown as a separate list. Used by /good_buys, /set_dips and the
# screener snapshot's good_buys_default_flag.
# A backtest (2026-12-05, picks since Feb 2026) found these cards kept falling more often than a
# random card (40% vs 65% up 15%+ after 6 months; 31% lost 20%+), so the apps call Pullbacks a
# warning list and the Budget Builder no longer rewards the flag.
PULLBACK_MIN_PRICE = 5.0
PULLBACK_MIN_OFF_HIGH_PCT = 10.0  # price at least this far below the 90-day high
PULLBACK_MIN_SMA7_OFF_HIGH_PCT = 8.0  # the 7-day average too, so a one-day dip doesn't count
PULLBACK_MAX_OFF_HIGH_PCT = 40.0  # further down is a collapse (or bad data), not a dip
PULLBACK_MIN_BEHIND_PTS = 10.0  # 30-day change at least this many points behind the peers
PULLBACK_MIN_PRICE_CHANGES_30D = 6  # fixed: not lowered for feed gaps
# Japanese cards change price far less often (median 1 change in 30 days, English 3), so 6 left
# the Japanese lists nearly empty. Owner chose 3 on 2026-10-29 (the Deal Checker's "few sales" line).
PULLBACK_MIN_PRICE_CHANGES_30D_JP = 3
PULLBACK_MIN_SET_PEERS = 5  # fewer pool cards in a set: too few to judge the set's move
PULLBACK_PRICE_BANDS = (20, 50, 100, 250)  # band edges in dollars: $5-20, 20-50, ..., 250+


def build_pullback_sql(source: str, product_kind: str = "card", category_id: int = 3) -> str:
    """SQL selecting the pullbacks from `source`, a product signal or screener snapshot
    (table or CTE) for one category and day. Returns every source column plus:

    off_high_pct / sma7_off_high_pct  how far the price / 7-day average sit below the 90-day high
    band_median_30d_pct, vs_band_pts  the price band's median 30-day change, and the card's gap to it
    set_median_30d_pct, vs_set_pts    the same for the card's set (NULL when the set is too small)
    pullback_kind                     'own' (behind its set too) or 'set' (the whole set is falling)

    The peer medians are taken over the whole pool (premium cards, or sealed products, at
    PULLBACK_MIN_PRICE and up), before any price filter a caller adds. category_id 85
    (Japanese) uses the lower price-change bar, PULLBACK_MIN_PRICE_CHANGES_30D_JP.
    """
    min_changes = PULLBACK_MIN_PRICE_CHANGES_30D_JP if category_id == 85 else PULLBACK_MIN_PRICE_CHANGES_30D
    if product_kind == "sealed":
        pool_filter = "productKind = 'sealed'"
    else:
        pool_filter = f"productKind = 'card' AND {build_premium_rarity_filter('rarity')}"
    band_case = "CASE " + " ".join(
        f"WHEN latest_price < {edge} THEN {i}" for i, edge in enumerate(PULLBACK_PRICE_BANDS)
    ) + f" ELSE {len(PULLBACK_PRICE_BANDS)} END"
    high = "NULLIF(GREATEST(high_90d, latest_price), 0)"
    return f"""
    WITH pullback_pool AS (
      SELECT *,
        {band_case} AS pullback_band,
        (1 - latest_price / {high}) * 100 AS off_high_pct,
        (1 - latest_sma7 / {high}) * 100 AS sma7_off_high_pct
      FROM {source}
      WHERE {pool_filter} AND latest_price >= {PULLBACK_MIN_PRICE}
    ),
    pullback_peers AS (
      SELECT *,
        MEDIAN(roc_30d_pct) OVER (PARTITION BY pullback_band) AS band_median_30d_pct,
        MEDIAN(roc_30d_pct) OVER (PARTITION BY groupId) AS set_median_all_30d_pct,
        COUNT(*) OVER (PARTITION BY groupId) AS set_peer_count
      FROM pullback_pool
    ),
    pullback_scored AS (
      SELECT *,
        roc_30d_pct - band_median_30d_pct AS vs_band_pts,
        CASE WHEN set_peer_count >= {PULLBACK_MIN_SET_PEERS} THEN set_median_all_30d_pct END AS set_median_30d_pct
      FROM pullback_peers
    )
    SELECT * EXCLUDE (set_median_all_30d_pct, set_peer_count),
      roc_30d_pct - set_median_30d_pct AS vs_set_pts,
      CASE WHEN set_median_30d_pct IS NULL OR roc_30d_pct - set_median_30d_pct <= -{PULLBACK_MIN_BEHIND_PTS}
           THEN 'own' ELSE 'set' END AS pullback_kind
    FROM pullback_scored
    WHERE off_high_pct >= {PULLBACK_MIN_OFF_HIGH_PCT}
      AND off_high_pct <= {PULLBACK_MAX_OFF_HIGH_PCT}
      AND sma7_off_high_pct >= {PULLBACK_MIN_SMA7_OFF_HIGH_PCT}
      AND vs_band_pts <= -{PULLBACK_MIN_BEHIND_PTS}
      AND (roc_365d_pct > 0 OR roc_365d_pct IS NULL)
      AND COALESCE(recent_distinct_prices_30d, 0) >= {min_changes}
    """


def build_set_basket_filter(
    filters: list[str],
    rarity_column: str = "rarity",
    subtype_column: str = "subTypeName",
    product_name_column: str = "productName",
) -> str:
    """Return a SQL predicate for Set Explorer rarity/variant filtering.

    The explorer now answers multiple set questions through one basket view:
    full tracked set, only hits, only reverse holos, only IR/SIR, etc. The UI
    sends normalized filter keys which are translated here into the matching
    rarity/subtype rules.
    """
    normalized = {str(value).strip().lower() for value in (filters or []) if str(value).strip()}
    if not normalized or "all" in normalized:
        return "1=1"

    rarity = f"lower(COALESCE({rarity_column}, ''))"
    subtype = f"lower(COALESCE({subtype_column}, ''))"
    product_name = f"lower(COALESCE({product_name_column}, ''))"
    clauses = []
    if "common" in normalized:
        clauses.append(f"{rarity} = 'common'")
    if "uncommon" in normalized:
        clauses.append(f"{rarity} = 'uncommon'")
    if "rare" in normalized:
        clauses.append(f"{rarity} = 'rare'")
    if "reverse_holo" in normalized:
        clauses.append(f"{subtype} LIKE '%reverse holo%'")
    if "pokeball_holo" in normalized:
        clauses.append(f"({product_name} LIKE '%poke ball%' OR {subtype} LIKE '%poke ball%')")
    if "masterball_holo" in normalized:
        clauses.append(f"({product_name} LIKE '%master ball%' OR {subtype} LIKE '%master ball%')")
    if "holo_rare" in normalized:
        clauses.append(f"{rarity} = 'holo rare'")
    if "double_rare" in normalized:
        clauses.append(f"{rarity} LIKE '%double rare%'")
    if "illustration_rare" in normalized:
        clauses.append(f"{rarity} LIKE '%illustration rare%' AND {rarity} NOT LIKE '%special illustration rare%'")
    if "special_illustration_rare" in normalized:
        clauses.append(f"{rarity} LIKE '%special illustration rare%'")
    if "ultra_rare" in normalized:
        clauses.append(f"{rarity} LIKE '%ultra rare%'")
    if "hyper_rare" in normalized:
        clauses.append(f"{rarity} LIKE '%hyper rare%'")
    if "secret_rare" in normalized:
        clauses.append(f"{rarity} LIKE '%secret rare%'")
    if "promo" in normalized:
        clauses.append(f"{rarity} LIKE '%promo%'")
    if "stamped" in normalized:
        clauses.append(f"({product_name} LIKE '%stamp%' OR {subtype} LIKE '%stamp%')")

    return "(\n        " + "\n        OR ".join(clauses or ["1=1"]) + "\n    )"


def build_generation_case(
    group_id_column: str = "g.groupId",
    name_column: str = "g.name",
    abbreviation_column: str = "g.abbreviation",
    published_on_column: str = "g.publishedOn",
) -> str:
    """Return a broad generation/era label for set-level grouping in the dashboard.

    The matching intentionally prefers exact program buckets and explicit era
    prefixes in the set name (for example `SV:` or `SWSH:`) over loose
    abbreviations or raw dates. Some real set abbreviations like `MEW` would
    otherwise collide with the custom Mega bucket if we matched every `ME*`
    abbreviation.
    """
    group_id = f"CAST({group_id_column} AS BIGINT)"
    name = f"upper(COALESCE({name_column}, ''))"
    abbr = f"upper(COALESCE({abbreviation_column}, ''))"
    published_on = f"CAST({published_on_column} AS DATE)"
    # TCGCSV sometimes fills an unknown release date with the metadata refresh
    # timestamp. Real release dates in the current feeds are normalized to
    # midnight; only those values are safe as an era-classification fallback.
    has_release_date = (
        f"strftime(CAST({published_on_column} AS TIMESTAMP), '%H:%M:%S') = '00:00:00'"
    )
    override_clauses = "\n".join(
        f"  WHEN {group_id} = {group_id_value} THEN '{generation}'"
        for group_id_value, generation in sorted(GENERATION_OVERRIDES.items())
    )
    return f"""
CASE
{override_clauses}
  WHEN {name} LIKE 'MCDONALD%'
    OR {abbr} LIKE 'M%'
    AND {name} LIKE '%PROMO%'
    THEN 'MCD'
  WHEN {name} LIKE 'TRICK OR TRADE%'
    OR {abbr} LIKE 'TT%'
    THEN 'TOTT'
  WHEN {name} LIKE '%PRIZE PACK%'
    OR {name} LIKE 'PRIZE PACK SERIES%'
    OR {abbr} LIKE 'PPS%'
    THEN 'PRIZE'
  WHEN {name} LIKE '%PROMO%'
    OR {name} LIKE '%BLACK STAR%'
    OR {abbr} IN ('SVP', 'SWSD', 'SMP', 'BWP', 'HSP', 'DPP', 'NP', 'WP', 'MEP')
    THEN 'PROMO'
  WHEN {name} LIKE '%MEGA EVOLUTION%'
    OR {name} LIKE 'ME:%'
    OR {name} LIKE 'ME0%'
    OR {name} LIKE 'M1:%'
    OR {name} LIKE 'M1A:%'
    OR {name} LIKE 'M1L:%'
    OR {name} LIKE 'M1S:%'
    OR {name} LIKE 'M2:%'
    OR {name} LIKE 'M2A:%'
    OR {name} LIKE 'M3:%'
    OR {name} LIKE 'M3A:%'
    OR {name} LIKE 'M4:%'
    OR {name} LIKE 'M4A:%'
    OR {name} LIKE 'M5:%'
    OR {name} LIKE 'M5A:%'
    OR {name} LIKE 'M6:%'
    OR {name} LIKE 'M6A:%'
    OR {name} LIKE 'MBD:%'
    OR {name} LIKE 'MBG:%'
    OR {name} LIKE 'MEM:%'
    OR {name} LIKE 'MEZ:%'
    OR {name} LIKE 'MF:%'
    OR {name} LIKE 'MP1:%'
    OR {name} LIKE '%START DECK 100 BATTLE COLLECTION%'
    OR {name} LIKE 'MEE:%'
    OR {abbr} = 'ME'
    OR {abbr} LIKE 'ME0%'
    OR {abbr} LIKE 'MEE%'
    OR {abbr} IN ('M1', 'M1A', 'M1L', 'M1S', 'M2', 'M2A', 'M3', 'M3A', 'M4', 'M4A', 'M5', 'M5A', 'M6', 'M6A', 'MBD', 'MBG', 'MEM', 'MEZ', 'MF', 'MP1')
    THEN 'MEG'
  WHEN {name} LIKE 'SV:%'
    OR {name} LIKE 'SV %'
    OR {name} LIKE 'SCARLET & VIOLET%'
    OR ({has_release_date} AND {published_on} >= DATE '2023-03-31')
    THEN 'SV'
  WHEN {name} LIKE 'SWSH:%'
    OR {name} LIKE 'SWSH %'
    OR {name} LIKE 'SWORD & SHIELD%'
    OR {abbr} LIKE 'SWSH%'
    OR ({has_release_date} AND {published_on} >= DATE '2020-02-07')
    THEN 'SWSH'
  WHEN {name} LIKE 'SM:%'
    OR {name} LIKE 'SM %'
    OR {name} LIKE 'SUN & MOON%'
    OR {abbr} LIKE 'SM%'
    OR ({has_release_date} AND {published_on} >= DATE '2017-02-03')
    THEN 'SM'
  WHEN {name} LIKE 'XY:%'
    OR {name} LIKE 'XY %'
    OR {abbr} LIKE 'XY%'
    OR ({has_release_date} AND {published_on} >= DATE '2014-02-05')
    THEN 'XY'
  WHEN {name} LIKE 'BW:%'
    OR {name} LIKE 'BW %'
    OR {name} LIKE 'BLACK & WHITE%'
    OR {abbr} LIKE 'BW%'
    OR ({has_release_date} AND {published_on} >= DATE '2011-04-25')
    THEN 'BW'
  WHEN {name} LIKE 'POP SERIES%'
    OR {abbr} = 'POP'
    THEN 'POP'
  WHEN {name} LIKE 'EX %'
    OR {name} IN (
      'RUBY & SAPPHIRE',
      'SANDSTORM',
      'DRAGON',
      'TEAM MAGMA VS TEAM AQUA',
      'HIDDEN LEGENDS',
      'FIRERED & LEAFGREEN',
      'TEAM ROCKET RETURNS',
      'DEOXYS',
      'EMERALD',
      'UNSEEN FORCES',
      'DELTA SPECIES',
      'LEGEND MAKER',
      'HOLON PHANTOMS',
      'CRYSTAL GUARDIANS',
      'DRAGON FRONTIERS',
      'POWER KEEPERS'
    )
    OR ({has_release_date} AND {published_on} >= DATE '2003-07-18' AND {published_on} < DATE '2007-05-23')
    THEN 'EX'
  WHEN {name} LIKE 'DP%'
    OR {name} LIKE 'HGSS%'
    OR {abbr} LIKE 'DP%'
    OR {abbr} LIKE 'HGSS%'
    OR ({has_release_date} AND {published_on} >= DATE '2007-01-01')
    THEN 'DP/HGSS'
  ELSE 'Legacy'
END
""".strip()


# Moved from api.py 2026-12-12 (api.py split, stage 4): api.py and market_indexes.py both use it.
def _safe_float(value, default: float = 0.0) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    if pd.isna(number):
        return default
    return number
