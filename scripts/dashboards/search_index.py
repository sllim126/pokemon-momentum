"""The prepared in-memory tables behind /search (catalog_routes.search).

Why: each search used to parse the whole products and sets CSV files, classify all ~45,000
products and strip the punctuation from every name, set and number, twice (once for the rows,
once for the count). That took 1.2-2.4 s a search, although the data only changes when a
nightly or catalogue job runs. Now that work is done once per market and kept in memory.

Each market (category) has its own small in-memory DuckDB with three tables:
- products:     one row per product printing with a price (the product signal snapshot), with its
                name, set, number and class, plus the ready-to-compare text columns below;
- sets:         the sets those products belong to, with how many products each has;
- catalog_sets: every set in the catalogue, for the typo fallback.

Text columns come in pairs: `*_lc` is the text in lower case, `*_fold` is that without
spaces and punctuation (fold_sql). `all_*` is name, set, set code, number and printing together.

Freshness: every query compares _source_key (which database file, which CSV files and when they
were written; a few stat calls) with the key the tables were built from, and rebuilds when it
differs. So a nightly database swap or a new catalogue CSV shows up in the next search.
"""

import threading

import duckdb

from scripts.dashboards import query_support

_indexes: dict[int, tuple[tuple, object]] = {}   # category id -> (source key, connection)
_locks: dict[int, threading.Lock] = {}
_locks_guard = threading.Lock()


def fold_sql(expr: str) -> str:
    """SQL for a text in lower case without spaces, apostrophes, hyphens, dots, colons or slashes."""
    for char in ("''", "’", " ", "-", ".", ":", "/"):
        expr = f"replace({expr}, '{char}', '')"
    return f"lower({expr})"


def _text_columns(columns: dict[str, str]) -> str:
    """The `<name>_lc` and `<name>_fold` select columns for {name: SQL text expression}."""
    return ",\n            ".join(
        f"lower({expr}) AS {name}_lc, {fold_sql(expr)} AS {name}_fold" for name, expr in columns.items()
    )


def products_sql(category_id: int) -> str:
    """The query that fills `products`, from the live database and the catalogue CSVs."""
    text = {
        "name": "COALESCE(m.productName, '')",
        "set": "COALESCE(m.groupName, '')",
        "code": "COALESCE(m.groupAbbreviation, '')",
        "number": "COALESCE(m.number, '')",
        "printing": "COALESCE(ap.subTypeName, '')",
    }
    text["all"] = f"CONCAT_WS(' ', {', '.join(text.values())})"
    return f"""
        WITH {query_support.build_metadata_cte(category_id, include_classification=True, cte_name="metadata")}
        SELECT
            ap.productId, ap.subTypeName, ap.groupId, ap.latest_price, ap.latest_date,
            m.productName, m.groupName, m.groupAbbreviation, m.imageUrl, m.rarity, m.number,
            m.productClass, m.productKind,
            {_text_columns(text)}
        FROM {query_support.product_signal_from(category_id)} ap
        LEFT JOIN metadata m
          ON m.productId = ap.productId
         AND m.groupId = ap.groupId
        WHERE COALESCE(m.productKind, '') <> 'excluded'
    """


def sets_sql(category_id: int) -> str:
    """The query that fills `sets`: sets with priced products, and their product counts."""
    text = {"name": "COALESCE(g.name, '')", "code": "COALESCE(g.abbreviation, '')"}
    return f"""
        WITH active AS (
            SELECT groupId, COUNT(DISTINCT productId) AS productCount
            FROM {query_support.product_signal_from(category_id)}
            GROUP BY groupId
        )
        SELECT a.groupId, a.productCount,
            COALESCE(g.name, 'Unknown Group') AS groupName,
            COALESCE(g.abbreviation, '') AS groupAbbreviation,
            {_text_columns(text)}
        FROM active a
        LEFT JOIN {query_support.groups_from(category_id)} g ON g.groupId = a.groupId
    """


def catalog_sets_sql(category_id: int) -> str:
    """The query that fills `catalog_sets`: every set, priced products or not."""
    text = {"all": "CONCAT_WS(' ', COALESCE(g.name, ''), COALESCE(g.abbreviation, ''))"}
    return f"""
        SELECT g.groupId,
            COALESCE(g.name, 'Unknown Group') AS groupName,
            COALESCE(g.abbreviation, '') AS groupAbbreviation,
            {_text_columns(text)}
        FROM {query_support.groups_from(category_id)} g
    """


def _source_key(category_id: int) -> tuple:
    """What the tables depend on: the database file, the sources picked, and the CSVs' write times."""
    sources = (
        query_support.products_from(category_id),
        query_support.groups_from(category_id),
        query_support.product_signal_from(category_id),
    )
    written = []
    for source in sources:
        if source.startswith("read_csv_auto('"):   # otherwise a table inside the database file
            stat = query_support.os.stat(source.split("'")[1])
            written.append((stat.st_ino, stat.st_mtime_ns, stat.st_size))
    return (query_support._file_id(query_support.DB_PATH), sources, tuple(written))


def _build(category_id: int):
    """Read the sources once and return a new in-memory database holding the three tables."""
    source = query_support.get_con()
    index = duckdb.connect(":memory:")
    try:
        for table, sql in (
            ("products", products_sql(category_id)),
            ("sets", sets_sql(category_id)),
            ("catalog_sets", catalog_sets_sql(category_id)),
        ):
            # Arrow copies the rows between the two databases with their column types intact.
            rows = source.execute(sql).to_arrow_table()
            index.register("incoming", rows)
            index.execute(f"CREATE TABLE {table} AS SELECT * FROM incoming")
            index.unregister("incoming")
    except Exception:
        index.close()
        raise
    finally:
        source.close()
    return index


def _index_for(category_id: int):
    """The market's current tables, built or rebuilt when their sources changed.

    Only one thread builds; meanwhile other searches use the previous tables if there are any.
    If a rebuild fails (say a CSV is half written), the previous tables stay in use and the next
    search tries again.
    """
    with _locks_guard:
        lock = _locks.setdefault(category_id, threading.Lock())
    current = _indexes.get(category_id)
    try:
        key = _source_key(category_id)
    except Exception:
        if current is None:
            raise
        return current[1]
    if current and current[0] == key:
        return current[1]
    if not lock.acquire(blocking=current is None):
        return current[1]
    try:
        current = _indexes.get(category_id)   # another thread may have just built it
        if current and current[0] == key:
            return current[1]
        try:
            index = _build(category_id)
        except Exception as exc:
            if current is None:
                raise
            print(f"Search tables: rebuild failed (category {category_id}), using the previous ones: {exc}", flush=True)
            return current[1]
        # The old database is freed once the last search using it finishes.
        _indexes[category_id] = (key, index)
        return index
    finally:
        lock.release()


def query(category_id: int, sql: str) -> tuple[list, list]:
    """Run SQL on a market's prepared tables; returns (column names, rows) like query_support.q."""
    cursor = _index_for(int(category_id)).cursor()
    try:
        result = cursor.execute(sql)
        return [column[0] for column in result.description], result.fetchall()
    finally:
        cursor.close()


def warm(category_id: int) -> None:
    """Build the tables now, so the first visitor to search doesn't wait for it."""
    _index_for(int(category_id))
