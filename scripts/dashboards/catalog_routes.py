"""Search and catalog: finding cards, sets and products, and the lists behind the apps' browsers.

Moved out of api.py unchanged on 2026-12-13 (api.py split, stage 6); api.py registers `router`.

- /search: the search box (names, nicknames, card numbers, set codes); /browse_species lists
  every card of one Pokemon, built on search().
- /universe, /groups, /group_products, /product_picker: the catalog the apps browse, with the
  Browse Set filters (_filter_browse_set_rows, also used by the Time to Buy screener).
- /tracking/items/resolve: turns a visitor's saved tag rows into display-ready items. It sits
  here, not in tracking_routes.py, because it reads the catalog through universe().
- /store_link: whether poke6s.com stocks a product, read from the store's database (read-only).
"""

import difflib
import os
import re
import sqlite3
from pathlib import Path

from fastapi import APIRouter, HTTPException

from scripts.common.card_nicknames import expand_nickname
from scripts.common import lorcana_rarity
from scripts.common.category_config import LORCANA_CATEGORY_ID
from scripts.dashboards.query_support import (
    build_metadata_cte,
    category_config,
    groups_from,
    prices_from,
    product_signal_from,
    q,
)

# This file's folder (scripts/dashboards), as in api.py: the store database path is built from it.
SCRIPT_DIR = Path(__file__).resolve().parent
router = APIRouter()


_BROWSE_SET_FILTER_IDS = (
    "all",
    "bulk",
    "hits",
    "ir_plus",
    "common",
    "uncommon",
    "rare",
    "holo_rare",
    "double_rare",
    "illustration_rare",
    "special_illustration_rare",
    "ultra_rare",
    "hyper_rare",
    "secret_rare",
    "promo",
    "stamped",
    "reverse_holo",
    "pokeball_holo",
    "masterball_holo",
    "ball_pattern",
    "energy_symbol_pattern",
)


TRACKED_ITEMS_LIMIT = 5000  # far above any real saved list; stops oversized requests


# Where the "Our store" button sends buyers: the product's page on our own store, poke6s.com
# (checkout live since 2026-11-13; before that the button opened the TCGplayer Pro store).
# Whether we stock a product comes straight from the store's database, which this container
# sees through the shared data folder. It is opened read-only, and only the products table is
# read: visible products in stock (or not stock-tracked) whose `tcgplayer_product_ids` list
# ('|'-separated) holds this TCGplayer product id. No store, no button.
OUR_STORE_URL = os.getenv("POKE6S_STORE_URL", "https://poke6s.com").rstrip("/")


STORE_DB = Path(os.getenv("POKE6S_STORE_DB", str(SCRIPT_DIR.parents[1] / "data" / "storefront" / "store.db")))


CARD_NUMBER_MATCH_BONUS = 350  # see card_number_score_expr in search()


def _normalize_search_text(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (value or "").lower())


def _normalize_browse_set_filters(filters: str | None) -> list[str]:
    """Parse and validate the dashboard's Browse Set filter tokens."""
    tokens: list[str] = []
    seen: set[str] = set()
    for token in str(filters or "").split("|"):
        normalized = str(token or "").strip().lower()
        if not normalized or normalized not in _BROWSE_SET_FILTER_IDS or normalized in seen:
            continue
        seen.add(normalized)
        tokens.append(normalized)
    if not tokens or "all" in tokens:
        return []
    return tokens


def _browse_set_filter_text(row: dict) -> str:
    return " ".join(
        [
            str(row.get("productName") or ""),
            str(row.get("subTypeName") or ""),
            str(row.get("rarity") or ""),
        ]
    ).lower()


def _browse_set_rarity_includes(row: dict, needle: str) -> bool:
    return str(needle or "").lower() in str(row.get("rarity") or "").lower()


def _browse_set_group_name(row: dict) -> str:
    return str(row.get("groupName") or "").lower()


def _matches_browse_set_filter(row: dict, filter_id: str) -> bool:
    """Mirror the browser's rarity/variant buckets so the server can filter first."""
    current = str(filter_id or "all").strip().lower()
    if not current or current == "all":
        return True
    text = _browse_set_filter_text(row)
    group_name = _browse_set_group_name(row)
    if current == "common":
        return _browse_set_rarity_includes(row, "common") and not _browse_set_rarity_includes(row, "uncommon")
    if current == "uncommon":
        return _browse_set_rarity_includes(row, "uncommon")
    if current == "rare":
        return str(row.get("rarity") or "").strip().lower() == "rare"
    if current == "holo_rare":
        return _browse_set_rarity_includes(row, "holo rare")
    if current == "double_rare":
        return _browse_set_rarity_includes(row, "double rare")
    if current == "illustration_rare":
        return _browse_set_rarity_includes(row, "illustration rare") and not _browse_set_rarity_includes(row, "special illustration rare")
    if current == "special_illustration_rare":
        return _browse_set_rarity_includes(row, "special illustration rare")
    if current == "ultra_rare":
        return _browse_set_rarity_includes(row, "ultra rare")
    if current == "hyper_rare":
        return _browse_set_rarity_includes(row, "hyper rare")
    if current == "secret_rare":
        return _browse_set_rarity_includes(row, "secret rare")
    if current == "promo":
        return "promo" in text
    if current == "stamped":
        return "stamp" in text
    if current == "reverse_holo":
        return "reverse holo" in text
    if current == "pokeball_holo":
        if "black bolt" in group_name or "white flare" in group_name or "prismatic evolutions" in group_name:
            return "poke ball" in text
        if "ascended heroes" in group_name:
            return "ball" in text
        return "poke ball" in text
    if current == "masterball_holo":
        return "master ball" in text
    if current == "ball_pattern":
        return "ball pattern" in text
    if current == "energy_symbol_pattern":
        return "energy symbol pattern" in text
    if current == "ir_plus":
        return any(
            _matches_browse_set_filter(row, nested)
            for nested in ("illustration_rare", "special_illustration_rare", "ultra_rare", "hyper_rare", "secret_rare")
        )
    if current == "hits":
        return any(
            _matches_browse_set_filter(row, nested)
            for nested in ("double_rare", "ir_plus")
        ) or _browse_set_rarity_includes(row, "shiny holo rare")
    if current == "bulk":
        return any(
            _matches_browse_set_filter(row, nested)
            for nested in (
                "common",
                "uncommon",
                "rare",
                "holo_rare",
                "reverse_holo",
                "pokeball_holo",
                "masterball_holo",
                "ball_pattern",
                "energy_symbol_pattern",
            )
        )
    return False


def _filter_browse_set_rows(cols: list[str], rows: list[tuple], filters: str | None) -> tuple[list[tuple], list[str]]:
    """Filter set-browser rows server-side and advertise which filters are available."""
    row_dicts = [dict(zip(cols, row)) for row in rows]
    available_filters = ["all"]
    for filter_id in _BROWSE_SET_FILTER_IDS:
        if filter_id == "all":
            continue
        if any(_matches_browse_set_filter(row, filter_id) for row in row_dicts):
            available_filters.append(filter_id)
    active_filters = _normalize_browse_set_filters(filters)
    if not active_filters:
        return rows, available_filters
    filtered_rows = [
        row
        for row, row_dict in zip(rows, row_dicts)
        if any(_matches_browse_set_filter(row_dict, filter_id) for filter_id in active_filters)
    ]
    return filtered_rows, available_filters


def _format_tracked_tag_label(tag: str) -> str:
    normalized = str(tag or "").strip().lower()
    if normalized == "owned":
        return "Buy List"
    if normalized == "favorite":
        return "Favorite"
    if normalized == "watchlist":
        return "Watchlist"
    if normalized == "research":
        return "Research"
    return str(tag or "")


def _tracking_sort_key(row: dict, tracked_sort: str) -> tuple:
    """Sort key for one tracked-card row, for the Track page's sort menu (`tracked_sort`).

    Every column compares as case-insensitive text (so card numbers sort as text), with the
    product name as tie-breaker. The default sorts by tags, then set, then name.
    """
    def text(value) -> str:
        return str(value or "").casefold()

    if tracked_sort == "productName":
        return (text(row.get("productName")), text(row.get("subTypeName")))
    if tracked_sort == "groupName":
        return (text(row.get("groupName")), text(row.get("productName")))
    if tracked_sort == "rarity":
        return (text(row.get("rarity")), text(row.get("productName")))
    if tracked_sort == "number":
        return (text(row.get("number")), text(row.get("productName")))
    if tracked_sort == "subTypeName":
        return (text(row.get("subTypeName")), text(row.get("productName")))
    return (
        text(row.get("tags")),
        text(row.get("groupName")),
        text(row.get("productName")),
    )


def _normalize_species_query(value: str) -> str:
    return " ".join(str(value or "").strip().lower().split())


def _derive_species_query_from_name(name: str) -> str:
    raw = str(name or "").strip()
    if not raw:
        return ""
    return (
        re.sub(r"\s+(ex|gx|vmax|vstar|v-union|v)\b.*$", "", re.sub(r"^mega\s+", "", re.sub(r"\s*\([^)]*\)\s*$", "", re.sub(r"\s*-\s*[^-]+$", "", raw, flags=re.IGNORECASE)), flags=re.IGNORECASE), flags=re.IGNORECASE)
        .strip()
    )


def _matches_species_query(product_name: str, query: str) -> bool:
    species_query = _normalize_species_query(_derive_species_query_from_name(query))
    if not species_query:
        return False
    product_species = _normalize_species_query(_derive_species_query_from_name(product_name))
    return bool(product_species) and species_query in product_species


def _parse_card_number_parts(value: str) -> tuple[int, str, str]:
    raw = str(value or "").strip()
    if not raw:
        return (10**9, "", "")
    match = re.match(r"^(\d+)(.*)$", raw)
    if not match:
        return (10**9, raw.casefold(), raw)
    return (int(match.group(1)), str(match.group(2) or "").casefold(), raw)


def _browse_species_sort_key(row: dict) -> tuple:
    number_primary, number_suffix, number_raw = _parse_card_number_parts(str(row.get("number") or ""))
    return (
        number_primary,
        number_suffix,
        str(row.get("groupName") or "").casefold(),
        str(row.get("subTypeName") or "").casefold(),
        str(row.get("productName") or "").casefold(),
        number_raw.casefold(),
    )


@router.post("/tracking/items/resolve")
def tracking_items_resolve(payload: dict | None = None):
    """Resolve tracked tag rows into display-ready dashboard items on the server."""
    body = payload if isinstance(payload, dict) else {}
    category_id = int(body.get("category_id", 3) or 3)
    segment = str(body.get("segment") or "cards").strip().lower()
    tracked_tag = str(body.get("tracked_tag") or "all").strip()
    tracked_sort = str(body.get("tracked_sort") or "tags").strip()
    raw_items = body.get("items") or []
    if not isinstance(raw_items, list):
        raise HTTPException(status_code=400, detail="items must be a list")
    if len(raw_items) > TRACKED_ITEMS_LIMIT:
        raise HTTPException(status_code=400, detail=f"At most {TRACKED_ITEMS_LIMIT} saved items per request")

    tags_by_key: dict[tuple[int, str], set[str]] = {}
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        try:
            item_category_id = int(item.get("category_id", category_id) or category_id)
            product_id = int(item.get("product_id"))
        except (TypeError, ValueError):
            continue
        if item_category_id != category_id:
            continue
        tag = str(item.get("tag") or "").strip()
        if not tag:
            continue
        sub_type_name = str(item.get("sub_type_name") or "")
        tags_by_key.setdefault((product_id, sub_type_name), set()).add(tag)

    columns = [
        "productId",
        "groupId",
        "productName",
        "groupName",
        "imageUrl",
        "number",
        "rarity",
        "subTypeName",
        "latest_price",
        "latest_date",
        "productClass",
        "productKind",
        "tags",
    ]
    if not tags_by_key:
        return {"columns": columns, "rows": []}

    key_expr = ",".join(f"{product_id}||{sub_type_name}" for product_id, sub_type_name in tags_by_key.keys())
    universe_payload = universe(limit=max(1, len(tags_by_key)), category_id=category_id, keys=key_expr)
    universe_cols = universe_payload.get("columns") or []
    universe_rows = universe_payload.get("rows") or []

    resolved_rows: list[dict] = []
    for row in universe_rows:
        item = dict(zip(universe_cols, row))
        row_key = (int(item.get("productId")), str(item.get("subTypeName") or ""))
        tags = sorted(tags_by_key.get(row_key, set()))
        if not tags:
            continue
        product_kind = str(item.get("productKind") or "").strip().lower()
        row_segment = "sealed" if product_kind == "sealed" else "cards"
        if segment in {"cards", "sealed"} and row_segment != segment:
            continue
        if tracked_tag != "all" and tracked_tag not in tags:
            continue
        resolved_rows.append(
            {
                "productId": int(item.get("productId")),
                "groupId": item.get("groupId"),
                "productName": item.get("productName"),
                "groupName": item.get("groupName"),
                "imageUrl": item.get("imageUrl"),
                "number": item.get("number"),
                "rarity": item.get("rarity"),
                "subTypeName": item.get("subTypeName"),
                "latest_price": item.get("latest_price"),
                "latest_date": item.get("latest_date"),
                "productClass": item.get("productClass"),
                "productKind": item.get("productKind"),
                "tags": ", ".join(_format_tracked_tag_label(tag) for tag in tags),
            }
        )

    resolved_rows.sort(key=lambda row: _tracking_sort_key(row, tracked_sort))
    return {
        "columns": columns,
        "rows": [[row.get(col) for col in columns] for row in resolved_rows],
    }


@router.get("/universe")
def universe(limit: int = 5000, category_id: int = 3, product_id: int | None = None, sub_type_name: str | None = None, keys: str | None = None):
    """The tradable card list for a market: one row per printing from the product signal snapshot.

    The desktop app loads it once to drive search and the card picker. Narrow it with
    product_id + sub_type_name (one printing) or keys ("productId||subTypeName" pairs, comma
    separated). Metadata (names, images, rarity, card/sealed) comes from build_metadata_cte.
    """
    limit = max(1, min(limit, 50000))
    category = category_config(category_id)
    product_signal_source = product_signal_from(category.category_id)
    metadata_cte = build_metadata_cte(category.category_id, include_classification=True, cte_name="metadata")
    filters: list[str] = []
    if product_id is not None:
        filters.append(f"s.productId = {int(product_id)}")
    if sub_type_name is not None:
        safe_sub_type_name = str(sub_type_name).replace("'", "''")
        filters.append(f"COALESCE(s.subTypeName, '') = '{safe_sub_type_name}'")
    if keys:
        key_filters: list[str] = []
        for raw_key in str(keys).split(","):
            product_part, _, subtype_part = raw_key.partition("||")
            try:
                parsed_product_id = int(product_part)
            except (TypeError, ValueError):
                continue
            safe_subtype = subtype_part.replace("'", "''")
            key_filters.append(
                f"(s.productId = {parsed_product_id} AND COALESCE(s.subTypeName, '') = '{safe_subtype}')"
            )
        if key_filters:
            filters.append(f"({' OR '.join(key_filters)})")
    where_clause = f"WHERE {' AND '.join(filters)}" if filters else ""

    sql = f"""
    WITH
    {metadata_cte}
    SELECT
      s.productId,
      s.subTypeName,
      COALESCE(m.groupId, s.groupId) AS groupId,
      COALESCE(NULLIF(trim(m.groupName), ''), s.groupName) AS groupName,
      COALESCE(
        CASE
          WHEN lower(trim(COALESCE(m.productName, ''))) IN (
            lower('product ' || CAST(s.productId AS VARCHAR)),
            lower('productid ' || CAST(s.productId AS VARCHAR))
          ) THEN NULL
          ELSE NULLIF(trim(m.productName), '')
        END,
        CASE
          WHEN lower(trim(COALESCE(s.productName, ''))) IN (
            lower('product ' || CAST(s.productId AS VARCHAR)),
            lower('productid ' || CAST(s.productId AS VARCHAR))
          ) THEN NULL
          ELSE NULLIF(trim(s.productName), '')
        END,
        'productId ' || CAST(s.productId AS VARCHAR)
      ) AS productName,
      COALESCE(NULLIF(trim(m.imageUrl), ''), NULLIF(trim(s.imageUrl), '')) AS imageUrl,
      COALESCE(NULLIF(trim(m.rarity), ''), s.rarity) AS rarity,
      COALESCE(NULLIF(trim(m.number), ''), s.number) AS number,
      COALESCE(NULLIF(trim(m.productClass), ''), s.productClass) AS productClass,
      COALESCE(NULLIF(trim(m.productKind), ''), s.productKind) AS productKind,
      s.latest_price,
      s.latest_date
    FROM {product_signal_source} s
    LEFT JOIN metadata m
      ON m.productId = s.productId
     AND m.groupId = s.groupId
    {where_clause}
    LIMIT {limit}
    """
    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


@router.get("/product_picker")
def product_picker(limit: int = 250, offset: int = 0, category_id: int = 3):
    """Return one catalog page; full-catalog lookup belongs on `/search`."""
    limit = max(1, min(limit, 5000))
    offset = max(0, offset)
    category = category_config(category_id)
    product_signal_source = product_signal_from(category.category_id)
    metadata_cte = build_metadata_cte(category.category_id, include_classification=False, cte_name="metadata")

    sql = f"""
    WITH
    {metadata_cte}
    SELECT
      s.productId,
      s.subTypeName,
      COALESCE(m.groupId, s.groupId) AS groupId,
      COALESCE(NULLIF(trim(m.groupName), ''), s.groupName) AS groupName,
      COALESCE(
        CASE
          WHEN lower(trim(COALESCE(m.productName, ''))) IN (
            lower('product ' || CAST(s.productId AS VARCHAR)),
            lower('productid ' || CAST(s.productId AS VARCHAR))
          ) THEN NULL
          ELSE NULLIF(trim(m.productName), '')
        END,
        CASE
          WHEN lower(trim(COALESCE(s.productName, ''))) IN (
            lower('product ' || CAST(s.productId AS VARCHAR)),
            lower('productid ' || CAST(s.productId AS VARCHAR))
          ) THEN NULL
          ELSE NULLIF(trim(s.productName), '')
        END,
        'productId ' || CAST(s.productId AS VARCHAR)
      ) AS productName
    FROM {product_signal_source} s
    LEFT JOIN metadata m
      ON m.productId = s.productId
     AND m.groupId = s.groupId
    ORDER BY lower(COALESCE(NULLIF(trim(m.groupName), ''), s.groupName)),
             lower(
               COALESCE(
                 CASE
                   WHEN lower(trim(COALESCE(m.productName, ''))) IN (
                     lower('product ' || CAST(s.productId AS VARCHAR)),
                     lower('productid ' || CAST(s.productId AS VARCHAR))
                   ) THEN NULL
                   ELSE NULLIF(trim(m.productName), '')
                 END,
                 CASE
                   WHEN lower(trim(COALESCE(s.productName, ''))) IN (
                     lower('product ' || CAST(s.productId AS VARCHAR)),
                     lower('productid ' || CAST(s.productId AS VARCHAR))
                   ) THEN NULL
                   ELSE NULLIF(trim(s.productName), '')
                 END,
                 'productId ' || CAST(s.productId AS VARCHAR)
               )
             ),
             lower(COALESCE(s.subTypeName, ''))
    OFFSET {offset}
    LIMIT {limit}
    """
    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


@router.get("/groups")
def groups(limit: int = 1000, offset: int = 0, category_id: int = 3):
    """Sets that have products in the signal snapshot, by name, with their product counts. Used by set pickers."""
    limit = max(1, min(limit, 5000))
    offset = max(0, offset)
    category = category_config(category_id)
    product_signal_source = product_signal_from(category.category_id)

    sql = f"""
    WITH active_groups AS (
      SELECT
        groupId,
        COUNT(DISTINCT productId) AS productCount,
        MAX(latest_date) AS latestDate
      FROM {product_signal_source}
      WHERE categoryId = {category.category_id}
        AND latest_date = (
          SELECT MAX(latest_date)
          FROM {product_signal_source}
          WHERE categoryId = {category.category_id}
        )
      GROUP BY groupId
    )
    SELECT
      ag.groupId,
      COALESCE(g.name, 'Unknown Group') AS groupName,
      g.abbreviation,
      ag.productCount,
      ag.latestDate
    FROM active_groups ag
    LEFT JOIN {groups_from(category.category_id)} g
      ON g.groupId = ag.groupId
    ORDER BY groupName
    OFFSET {offset}
    LIMIT {limit}
    """
    cols, rows = q(sql)
    return {"columns": cols, "rows": rows}


def find_store_listing(product_id: int) -> dict | None:
    """The store's in-stock listing for a TCGplayer product id: {sku, title, url}, or None."""
    if not STORE_DB.exists():
        return None
    needle = str(int(product_id))
    try:
        conn = sqlite3.connect(f"file:{STORE_DB}?mode=ro", uri=True, timeout=2)
        try:
            rows = conn.execute(
                """SELECT sku, title, slug, tcgplayer_product_ids FROM products
                   WHERE visible = 1 AND (track_stock = 0 OR stock > 0)
                     AND ('|' || tcgplayer_product_ids || '|') LIKE ?
                   ORDER BY price_cents""",
                (f"%|{needle}|%",)).fetchall()
        finally:
            conn.close()
    except sqlite3.Error:
        return None   # store database busy or being replaced: just no button this time
    for sku, title, slug, ids in rows:
        if needle in [part.strip() for part in (ids or "").split("|")]:
            return {"sku": sku, "title": title, "url": f"{OUR_STORE_URL}/p/{slug}"}
    return None


@router.get("/store_link")
def store_link(product_id: int, category_id: int = 3):
    """Return the "Our store" link for a product we stock (listed and in stock).

    category_id is accepted for older pages but not needed: TCGplayer product ids are unique
    across games, and the store lists them per product.
    """
    listing = find_store_listing(product_id)
    return {"listed": True, **listing} if listing else {"listed": False}


@router.get("/search")
def search(query: str, limit: int = 12, category_id: int = 3):
    """Search active sets/cards without forcing the client to preload the full universe.

    A collector nickname ("moonbreon") is searched as the card it means
    (scripts/common/card_nicknames.py); the response then carries `nickname` with the
    original text so the page can say what was searched.
    """
    term = " ".join(str(query or "").strip().split())
    nickname = None
    expanded = expand_nickname(term)
    if expanded:
        nickname, term = term, expanded
    if len(term) < 2:
        return {"items": [], "query": term, "limit": limit, "total_count": 0}

    def fuzzy_score(needle: str, haystack: str) -> float:
        if not needle or not haystack:
            return 0.0
        return difflib.SequenceMatcher(None, needle, haystack).ratio()

    def collapse_repeats(value: str) -> str:
        if not value:
            return ""
        return re.sub(r"(.)\1+", r"\1", value)

    def fold_expr(expr: str) -> str:
        return (
            "lower("
            f"replace(replace(replace(replace(replace(replace(replace({expr}, '''', ''), '’', ''), ' ', ''), '-', ''), '.', ''), ':', ''), '/', '')"
            ")"
        )

    def fuzzy_prefixes(normalized_term: str) -> list[str]:
        if not normalized_term:
            return []
        collapsed = collapse_repeats(normalized_term)
        prefixes: set[str] = set()
        for token in (normalized_term, collapsed):
            if not token:
                continue
            for length in (2, 3, 4):
                if len(token) >= length:
                    prefixes.add(token[:length])
        return sorted(prefixes)

    def fuzzy_candidate_rows(normalized_term: str) -> list[dict]:
        """Search fallback for typos: products whose name, set or number contains a 2-4 letter prefix of the term.

        The rows are then scored with fuzzy_row_score; terms under 3 characters return nothing.
        """
        if len(normalized_term) < 3:
            return []
        category = category_config(category_id)
        product_signal_source = product_signal_from(category.category_id)
        metadata_cte = build_metadata_cte(category.category_id, include_classification=True, cte_name="metadata")
        prefixes = fuzzy_prefixes(normalized_term)
        if not prefixes:
            return []
        product_fold_expr = fold_expr(
            "CONCAT_WS(' ', COALESCE(m.productName, ''), COALESCE(m.groupName, ''), "
            "COALESCE(m.groupAbbreviation, ''), COALESCE(m.number, ''), COALESCE(ap.subTypeName, ''))"
        )
        prefix_filter = " OR ".join(
            f"{product_fold_expr} LIKE '%{prefix}%'"
            for prefix in prefixes
        )
        sql = f"""
        WITH
        {metadata_cte}
        SELECT
          ap.productId,
          ap.subTypeName,
          ap.groupId,
          m.groupName,
          m.groupAbbreviation,
          m.productName,
          m.imageUrl,
          m.rarity,
          m.number,
          m.productClass,
          m.productKind,
          ap.latest_price,
          ap.latest_date
        FROM {product_signal_source} ap
        LEFT JOIN metadata m
          ON m.productId = ap.productId
         AND m.groupId = ap.groupId
        WHERE {prefix_filter}
          AND COALESCE(m.productKind, '') <> 'excluded'
        LIMIT 2000
        """
        cols, rows = q(sql)
        items = [dict(zip(cols, row)) for row in rows]
        return items

    def fuzzy_group_rows(normalized_term: str) -> list[dict]:
        """Search fallback for typos in set names: sets whose name or abbreviation contains a prefix of the term."""
        if len(normalized_term) < 3:
            return []
        category = category_config(category_id)
        prefixes = fuzzy_prefixes(normalized_term)
        if not prefixes:
            return []
        group_fold_expr = fold_expr("CONCAT_WS(' ', COALESCE(g.name, ''), COALESCE(g.abbreviation, ''))")
        prefix_filter = " OR ".join(
            f"{group_fold_expr} LIKE '%{prefix}%'"
            for prefix in prefixes
        )
        sql = f"""
        SELECT
          g.groupId,
          COALESCE(g.name, 'Unknown Group') AS groupName,
          COALESCE(g.abbreviation, '') AS groupAbbreviation
        FROM {groups_from(category.category_id)} g
        WHERE {prefix_filter}
        LIMIT 800
        """
        cols, rows = q(sql)
        return [dict(zip(cols, row)) for row in rows]

    safe_term = term.replace("'", "''")
    limit = max(1, min(limit, 500))
    category = category_config(category_id)
    product_signal_source = product_signal_from(category.category_id)
    metadata_cte = build_metadata_cte(category.category_id, include_classification=True, cte_name="metadata")
    normalized_term = "".join(ch.lower() for ch in term if ch.isalnum())
    safe_normalized_term = normalized_term.replace("'", "''")
    raw_tokens = [token for token in re.split(r"\s+", term.lower()) if token]
    normalized_tokens = ["".join(ch for ch in token if ch.isalnum()) for token in raw_tokens]

    def _safe_token(token: str) -> str:
        return token.replace("'", "''")

    def _raw_or_normalized_like(raw_expr: str, normalized_expr: str, raw_token: str, normalized_token: str) -> str:
        clauses = [f"{raw_expr} LIKE '%' || lower('{_safe_token(raw_token)}') || '%'"]
        if normalized_token:
            clauses.append(f"{normalized_expr} LIKE '%' || lower('{_safe_token(normalized_token)}') || '%'")
        return "(" + " OR ".join(clauses) + ")"

    def _all_token_matches(raw_expr: str, normalized_expr: str) -> str:
        if not raw_tokens:
            return "TRUE"
        clauses = [
            _raw_or_normalized_like(raw_expr, normalized_expr, raw_token, normalized_token)
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
        return "(" + " AND ".join(clauses) + ")"

    # Number words in the search ("199", "4/102"): see card_number_score_expr below.
    card_number_words = {token for token in raw_tokens if re.fullmatch(r"\d{1,4}(?:/\d+)?", token)}

    def _set_token_like(raw_expr: str, normalized_expr: str, raw_token: str, normalized_token: str) -> str:
        """Token match against a set name or code. A number word must stand alone there
        ("151" in "SV: Scarlet & Violet 151"), not sit inside a code ("4" in "SWSH04")."""
        if raw_token in card_number_words:
            return f"regexp_matches({raw_expr}, '(^|[^0-9a-z]){re.escape(raw_token)}([^0-9]|$)')"
        return _raw_or_normalized_like(raw_expr, normalized_expr, raw_token, normalized_token)

    def _any_token_matches(raw_expr: str, normalized_expr: str, set_field: bool = False) -> str:
        if not raw_tokens:
            return "FALSE"
        like = _set_token_like if set_field else _raw_or_normalized_like
        clauses = [
            like(raw_expr, normalized_expr, raw_token, normalized_token)
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
        return "(" + " OR ".join(clauses) + ")"

    product_token_match_expr = _all_token_matches(
        "lower(CONCAT_WS(' ', COALESCE(m.productName, ''), COALESCE(m.groupName, ''), COALESCE(m.groupAbbreviation, ''), COALESCE(m.number, ''), COALESCE(ap.subTypeName, '')))",
        fold_expr("CONCAT_WS(' ', COALESCE(m.productName, ''), COALESCE(m.groupName, ''), COALESCE(m.groupAbbreviation, ''), COALESCE(m.number, ''), COALESCE(ap.subTypeName, ''))"),
    )
    group_token_match_expr = _all_token_matches(
        "lower(CONCAT_WS(' ', COALESCE(g.name, ''), COALESCE(g.abbreviation, '')))",
        fold_expr("CONCAT_WS(' ', COALESCE(g.name, ''), COALESCE(g.abbreviation, ''))"),
    )
    product_name_token_expr = _any_token_matches(
        "lower(COALESCE(m.productName, ''))",
        fold_expr("COALESCE(m.productName, '')"),
    )
    product_group_token_expr = _any_token_matches(
        "lower(COALESCE(m.groupName, ''))",
        fold_expr("COALESCE(m.groupName, '')"),
        set_field=True,
    )
    product_group_abbrev_token_expr = _any_token_matches(
        "lower(COALESCE(m.groupAbbreviation, ''))",
        fold_expr("COALESCE(m.groupAbbreviation, '')"),
        set_field=True,
    )
    product_number_token_expr = _any_token_matches(
        "lower(COALESCE(m.number, ''))",
        fold_expr("COALESCE(m.number, '')"),
    )
    product_subtype_token_expr = _any_token_matches(
        "lower(COALESCE(ap.subTypeName, ''))",
        fold_expr("COALESCE(ap.subTypeName, '')"),
    )
    group_name_token_expr = _any_token_matches(
        "lower(COALESCE(g.name, ''))",
        fold_expr("COALESCE(g.name, '')"),
    )
    group_abbrev_token_expr = _any_token_matches(
        "lower(COALESCE(g.abbreviation, ''))",
        fold_expr("COALESCE(g.abbreviation, '')"),
    )
    product_name_raw_expr = "lower(COALESCE(m.productName, ''))"
    product_name_normalized_expr = fold_expr("COALESCE(m.productName, '')")
    product_group_raw_expr = "lower(COALESCE(m.groupName, ''))"
    product_group_normalized_expr = fold_expr("COALESCE(m.groupName, '')")
    product_group_abbrev_raw_expr = "lower(COALESCE(m.groupAbbreviation, ''))"
    product_group_abbrev_normalized_expr = fold_expr("COALESCE(m.groupAbbreviation, '')")
    product_number_raw_expr = "lower(COALESCE(m.number, ''))"
    product_number_normalized_expr = fold_expr("COALESCE(m.number, '')")
    product_subtype_raw_expr = "lower(COALESCE(ap.subTypeName, ''))"
    product_subtype_normalized_expr = fold_expr("COALESCE(ap.subTypeName, '')")
    group_name_raw_expr = "lower(COALESCE(g.name, ''))"
    group_name_normalized_expr = fold_expr("COALESCE(g.name, '')")
    group_abbrev_raw_expr = "lower(COALESCE(g.abbreviation, ''))"
    group_abbrev_normalized_expr = fold_expr("COALESCE(g.abbreviation, '')")
    # A number in the search ("charizard 199", "charizard 4/102") most likely means the card
    # number. Folding drops spaces and slashes, so on the name it matched the wrong cards:
    # "Charizard - 1/99 (Cracked Ice Holo)" folds to "charizard199..." and outranked
    # Charizard ex 199/165, and promos with the number in their name ("Charizard - 4/102
    # (CoroCoro Promo)") beat the main printing. So when the search has a number:
    # - a card whose number starts with exactly it (199/165, 004/102; leading zeros ignored)
    #   gets CARD_NUMBER_MATCH_BONUS;
    # - number words don't score as name words, and the folded-name rules (name equals / starts
    #   with the whole folded search) are off;
    # - ties go to the non-promo printing (ORDER BY below).
    card_number_tokens = sorted({int(token.split("/", 1)[0]) for token in card_number_words})
    card_number_score_expr = " + ".join(
        f"CASE WHEN TRY_CAST(regexp_extract(COALESCE(m.number, ''), '^0*(\\d+)', 1) AS BIGINT) = {number} "
        f"THEN {CARD_NUMBER_MATCH_BONUS} ELSE 0 END"
        for number in card_number_tokens
    ) or "0"
    folded_name_rules = "FALSE" if card_number_tokens else "TRUE"
    product_token_score_expr = " + ".join(
        [
            f"CASE WHEN {_raw_or_normalized_like(product_name_raw_expr, product_name_normalized_expr, raw_token, normalized_token)} THEN 70 ELSE 0 END"
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
            if raw_token not in card_number_words
        ]
        + [
            f"CASE WHEN {_set_token_like(product_group_raw_expr, product_group_normalized_expr, raw_token, normalized_token)} THEN 55 ELSE 0 END"
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
        + [
            f"CASE WHEN {_set_token_like(product_group_abbrev_raw_expr, product_group_abbrev_normalized_expr, raw_token, normalized_token)} THEN 62 ELSE 0 END"
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
        + [
            f"CASE WHEN {_raw_or_normalized_like(product_number_raw_expr, product_number_normalized_expr, raw_token, normalized_token)} THEN 45 ELSE 0 END"
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
        + [
            f"CASE WHEN {_raw_or_normalized_like(product_subtype_raw_expr, product_subtype_normalized_expr, raw_token, normalized_token)} THEN 30 ELSE 0 END"
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
    ) or "0"
    group_token_score_expr = " + ".join(
        [
            f"CASE WHEN {_raw_or_normalized_like(group_name_raw_expr, group_name_normalized_expr, raw_token, normalized_token)} THEN 60 ELSE 0 END"
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
        + [
            f"CASE WHEN {_raw_or_normalized_like(group_abbrev_raw_expr, group_abbrev_normalized_expr, raw_token, normalized_token)} THEN 42 ELSE 0 END"
            for raw_token, normalized_token in zip(raw_tokens, normalized_tokens)
        ]
    ) or "0"

    sql = f"""
    WITH active_products AS (
      SELECT
        productId,
        subTypeName,
        groupId,
        latest_price,
        latest_date
      FROM {product_signal_source}
    ),
    active_groups AS (
      SELECT
        groupId,
        COUNT(DISTINCT productId) AS productCount
      FROM {product_signal_source}
      GROUP BY groupId
    ),
    {metadata_cte},
    product_matches AS (
      SELECT
        'product' AS kind,
        0 AS set_focus_rank,
        m.productName AS title,
        CONCAT_WS(' | ', m.groupName, NULLIF(m.number, ''), NULLIF(ap.subTypeName, '')) AS meta,
        ap.productId,
        ap.subTypeName,
        ap.groupId,
        m.groupName,
        m.groupAbbreviation,
        m.productName,
        m.imageUrl,
        m.rarity,
        m.number,
        m.productClass,
        m.productKind,
        ap.latest_price,
        ap.latest_date,
        CASE
          WHEN {product_token_match_expr} AND {product_name_token_expr} AND ({product_group_token_expr} OR {product_group_abbrev_token_expr}) THEN 470
          WHEN {folded_name_rules} AND {product_name_normalized_expr} = lower('{safe_normalized_term}') THEN 520
          WHEN {product_number_normalized_expr} = lower('{safe_normalized_term}') THEN 500
          WHEN lower(m.productName) = lower('{safe_term}') THEN 400
          WHEN lower(m.number) = lower('{safe_term}') THEN 340
          WHEN {folded_name_rules} AND {product_name_normalized_expr} LIKE lower('{safe_normalized_term}') || '%' THEN 330
          WHEN lower(m.productName) LIKE lower('{safe_term}') || '%' THEN 300
          WHEN lower(m.number) LIKE lower('{safe_term}') || '%' THEN 260
          WHEN lower(m.productName) LIKE '%' || lower('{safe_term}') || '%' THEN 220
          WHEN lower(m.groupName) LIKE lower('{safe_term}') || '%' THEN 180
          WHEN lower(m.groupName) LIKE '%' || lower('{safe_term}') || '%' THEN 150
          WHEN lower(COALESCE(ap.subTypeName, '')) LIKE '%' || lower('{safe_term}') || '%' THEN 140
          ELSE 0
        END + ({product_token_score_expr}) + ({card_number_score_expr}) AS score
      FROM active_products ap
      LEFT JOIN metadata m
        ON m.productId = ap.productId
       AND m.groupId = ap.groupId
      WHERE (
        lower(COALESCE(m.productName, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {product_name_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR lower(COALESCE(m.number, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {product_number_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR lower(COALESCE(m.groupName, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR lower(COALESCE(ap.subTypeName, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {product_token_match_expr}
      )
        AND COALESCE(m.productKind, '') <> 'excluded'
    ),
    group_matches AS (
      SELECT
        'set' AS kind,
        CASE
          -- When every query token matches the set name/abbreviation, treat the
          -- set row as the primary result and let the individual cards follow it.
          WHEN {group_token_match_expr} THEN 1
          ELSE 0
        END AS set_focus_rank,
        COALESCE(g.name, 'Unknown Group') AS title,
        CONCAT(CAST(ag.productCount AS VARCHAR), ' tracked products') AS meta,
        NULL AS productId,
        '' AS subTypeName,
        ag.groupId,
        COALESCE(g.name, 'Unknown Group') AS groupName,
        COALESCE(g.abbreviation, '') AS groupAbbreviation,
        NULL AS productName,
        NULL AS imageUrl,
        NULL AS rarity,
        NULL AS number,
        NULL AS productClass,
        'set' AS productKind,
        NULL AS latest_price,
        NULL AS latest_date,
        CASE
          WHEN {group_token_match_expr} AND {group_name_token_expr} THEN 300
          WHEN {group_name_normalized_expr} = lower('{safe_normalized_term}') THEN 560
          WHEN {group_abbrev_normalized_expr} = lower('{safe_normalized_term}') THEN 540
          WHEN lower(COALESCE(g.name, '')) = lower('{safe_term}') THEN 360
          WHEN lower(COALESCE(g.abbreviation, '')) = lower('{safe_term}') THEN 340
          WHEN {group_name_normalized_expr} LIKE lower('{safe_normalized_term}') || '%' THEN 320
          WHEN lower(COALESCE(g.name, '')) LIKE lower('{safe_term}') || '%' THEN 280
          WHEN lower(COALESCE(g.name, '')) LIKE '%' || lower('{safe_term}') || '%' THEN 200
          WHEN lower(COALESCE(g.abbreviation, '')) LIKE '%' || lower('{safe_term}') || '%' THEN 180
          ELSE 0
        END + ({group_token_score_expr}) AS score
      FROM active_groups ag
      LEFT JOIN {groups_from(category.category_id)} g
        ON g.groupId = ag.groupId
      WHERE (
        lower(COALESCE(g.name, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {group_name_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR lower(COALESCE(g.abbreviation, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {group_abbrev_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR {group_token_match_expr}
      )
    ),
    scored AS (
      SELECT * FROM group_matches
      UNION ALL
      SELECT * FROM product_matches
    )
    SELECT *
    FROM scored
    WHERE score > 0
    -- On a tie, the main printing before a promo (rarity Promo, or a promo/jumbo set).
    ORDER BY set_focus_rank DESC, score DESC, kind ASC,
      CASE WHEN rarity = 'Promo' OR regexp_matches(lower(COALESCE(groupName, '')), 'promo|jumbo') THEN 1 ELSE 0 END,
      lower(title) ASC
    LIMIT {limit}
    """
    cols, rows = q(sql)
    count_sql = f"""
    WITH active_products AS (
      SELECT
        productId,
        subTypeName,
        groupId
      FROM {product_signal_source}
    ),
    active_groups AS (
      SELECT
        groupId,
        COUNT(DISTINCT productId) AS productCount
      FROM {product_signal_source}
      GROUP BY groupId
    ),
    {metadata_cte},
    product_matches AS (
      SELECT 1 AS marker
      FROM active_products ap
      LEFT JOIN metadata m
        ON m.productId = ap.productId
       AND m.groupId = ap.groupId
      WHERE (
        lower(COALESCE(m.productName, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {product_name_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR lower(COALESCE(m.number, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {product_number_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR lower(COALESCE(m.groupName, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR lower(COALESCE(ap.subTypeName, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {product_token_match_expr}
      )
        AND COALESCE(m.productKind, '') <> 'excluded'
    ),
    group_matches AS (
      SELECT 1 AS marker
      FROM active_groups ag
      LEFT JOIN {groups_from(category.category_id)} g
        ON g.groupId = ag.groupId
      WHERE (
        lower(COALESCE(g.name, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {group_name_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR lower(COALESCE(g.abbreviation, '')) LIKE '%' || lower('{safe_term}') || '%'
        OR {group_abbrev_normalized_expr} LIKE '%' || lower('{safe_normalized_term}') || '%'
        OR {group_token_match_expr}
      )
    )
    SELECT COUNT(*)
    FROM (
      SELECT * FROM group_matches
      UNION ALL
      SELECT * FROM product_matches
    )
    """
    _, count_rows = q(count_sql)
    total_count = int(count_rows[0][0]) if count_rows else 0
    items = [dict(zip(cols, row)) for row in rows]
    used_fuzzy = False
    did_you_mean: list[str] = []
    if total_count == 0:
        normalized_term = _normalize_search_text(term)
        normalized_variants = {normalized_term}
        collapsed_variant = collapse_repeats(normalized_term)
        if collapsed_variant:
            normalized_variants.add(collapsed_variant)
        fuzzy_candidates = fuzzy_candidate_rows(normalized_term)
        fuzzy_groups = fuzzy_group_rows(normalized_term)
        scored = []

        def token_candidates(text: str) -> list[str]:
            return [
                _normalize_search_text(token)
                for token in re.split(r"\s+", text or "")
                if _normalize_search_text(token)
            ]

        def fuzzy_row_score(needle_variants: set[str], *values: str) -> float:
            """Best similarity (0-1, difflib ratio) between any variant of the search term and any word of the given fields. Used to rank fuzzy matches."""
            tokens: list[str] = []
            for value in values:
                tokens.extend(token_candidates(value))
                normalized_value = _normalize_search_text(value)
                if normalized_value:
                    tokens.append(normalized_value)
            best = 0.0
            for needle in needle_variants:
                for token in tokens:
                    if not token:
                        continue
                    if needle in token:
                        best = max(best, 0.98)
                        continue
                    score = fuzzy_score(needle, token)
                    if score > best:
                        best = score
            return best

        for row in fuzzy_groups:
            score = fuzzy_row_score(
                normalized_variants,
                str(row.get("groupName") or ""),
                str(row.get("groupAbbreviation") or ""),
            )
            if score >= 0.58:
                scored.append(
                    {
                        "kind": "set",
                        "set_focus_rank": 1,
                        "title": row.get("groupName"),
                        "meta": "",
                        "productId": None,
                        "subTypeName": "",
                        "groupId": row.get("groupId"),
                        "groupName": row.get("groupName"),
                        "groupAbbreviation": row.get("groupAbbreviation"),
                        "productName": None,
                        "imageUrl": None,
                        "rarity": None,
                        "number": None,
                        "productClass": None,
                        "productKind": "set",
                        "latest_price": None,
                        "latest_date": None,
                        "score": round(score * 1000, 2),
                    }
                )
        for row in fuzzy_candidates:
            score = fuzzy_row_score(
                normalized_variants,
                str(row.get("productName") or ""),
                str(row.get("groupName") or ""),
                str(row.get("groupAbbreviation") or ""),
                str(row.get("number") or ""),
                str(row.get("subTypeName") or ""),
            )
            if score < 0.55:
                continue
            scored.append(
                {
                    "kind": "product",
                    "set_focus_rank": 0,
                    "title": row.get("productName"),
                    "meta": " | ".join(
                        [
                            str(row.get("groupName") or "").strip(),
                            str(row.get("number") or "").strip(),
                            str(row.get("subTypeName") or "").strip(),
                        ]
                    ).strip(" |"),
                    "productId": row.get("productId"),
                    "subTypeName": row.get("subTypeName") or "",
                    "groupId": row.get("groupId"),
                    "groupName": row.get("groupName"),
                    "groupAbbreviation": row.get("groupAbbreviation"),
                    "productName": row.get("productName"),
                    "imageUrl": row.get("imageUrl"),
                    "rarity": row.get("rarity"),
                    "number": row.get("number"),
                    "productClass": row.get("productClass"),
                    "productKind": row.get("productKind"),
                    "latest_price": row.get("latest_price"),
                    "latest_date": row.get("latest_date"),
                    "score": round(score * 1000, 2),
                }
            )
        if scored:
            scored.sort(key=lambda item: (-float(item.get("score") or 0), item.get("kind", ""), str(item.get("title") or "")))
            items = scored[:limit]
            total_count = len(items)
            used_fuzzy = True
            did_you_mean = [
                str(item.get("title") or "").strip()
                for item in items[:3]
                if str(item.get("title") or "").strip()
            ]
    return {
        "items": items,
        "query": term,
        "limit": limit,
        "total_count": total_count,
        "fuzzy": used_fuzzy,
        "did_you_mean": did_you_mean,
        "nickname": nickname,
    }


@router.get("/browse_species")
def browse_species(query: str, limit: int = 500, category_id: int = 3):
    """Return a cross-set species view that is already filtered and sorted server-side."""
    resolved_query = _normalize_species_query(_derive_species_query_from_name(query)) or _normalize_species_query(query)
    columns = [
        "productId",
        "groupId",
        "groupName",
        "productName",
        "imageUrl",
        "rarity",
        "number",
        "productClass",
        "productKind",
        "subTypeName",
        "latest_price",
        "latest_date",
    ]
    if len(resolved_query) < 2:
        return {
            "columns": columns,
            "rows": [],
            "species_query": resolved_query,
            "label": "Search for a card name to browse matching listings across sets.",
        }

    payload = search(query=resolved_query, limit=max(1, min(limit, 500)), category_id=category_id)
    items = []
    for result in payload.get("items", []):
        if str(result.get("kind") or "") == "set":
            continue
        product_id = result.get("productId")
        if product_id is None:
            continue
        product_name = str(result.get("productName") or result.get("title") or f"productId {product_id}")
        if not _matches_species_query(product_name, resolved_query):
            continue
        items.append(
            {
                "productId": product_id,
                "groupId": result.get("groupId"),
                "groupName": result.get("groupName") or "",
                "productName": product_name,
                "imageUrl": result.get("imageUrl") or "",
                "rarity": result.get("rarity") or "",
                "number": result.get("number") or "",
                "productClass": result.get("productClass"),
                "productKind": result.get("productKind"),
                "subTypeName": result.get("subTypeName") or "",
                "latest_price": result.get("latest_price"),
                "latest_date": result.get("latest_date") or "",
            }
        )
    items.sort(key=_browse_species_sort_key)
    rows = [[item.get(col) for col in columns] for item in items[: max(1, min(limit, 500))]]
    return {
        "columns": columns,
        "rows": rows,
        "species_query": resolved_query,
        "label": f'Showing {len(rows)} matching listings for "{resolved_query}".' if rows else f'No matching listings found for "{resolved_query}".',
    }


@router.get("/group_products")
def group_products(
    groupId: int,
    limit: int = 2000,
    product_kind: str | None = None,
    filters: str | None = None,
    category_id: int = 3,
):
    """Every card (and sealed product) in one set with its latest price and signals: the Browse a Set view.

    Joins the product signal snapshot with metadata; `filters` narrows to rarity/variant groups,
    product_kind to "card" or "sealed". Capped at `limit` rows (max 10,000).
    """
    limit = max(1, min(limit, 10000))
    category = category_config(category_id)
    price_source = prices_from(category.category_id)
    signal_source = product_signal_from(category.category_id)
    metadata_cte = build_metadata_cte(category.category_id, include_classification=True, cte_name="metadata")
    product_kind_filter = ""
    if product_kind in {"card", "sealed"}:
        product_kind_filter = f"AND m.productKind = '{product_kind}'"

    sql = f"""
    WITH latest_date AS (
      SELECT MAX(date) AS latestDate
      FROM {price_source}
      WHERE categoryId = {category.category_id}
        AND groupId = {groupId}
    ),
    latest_prices AS (
      SELECT
        productId,
        groupId,
        subTypeName,
        marketPrice AS latest_price,
        date AS latest_date
      FROM {price_source}
      WHERE categoryId = {category.category_id}
        AND groupId = {groupId}
        AND date = (SELECT latestDate FROM latest_date)
        AND marketPrice IS NOT NULL
    ),
    signal_names AS (
      SELECT
        productId,
        groupId,
        subTypeName,
        productName
      FROM {signal_source}
    ),
    {metadata_cte}
    SELECT
      lp.productId,
      lp.groupId,
      m.groupName,
      COALESCE(
        -- Prefer metadata names when they are real names, but drop known placeholders so
        -- we can fall back to fresher signal snapshot naming when available.
        CASE
          WHEN lower(trim(COALESCE(m.productName, ''))) IN (
            lower('product ' || CAST(lp.productId AS VARCHAR)),
            lower('productid ' || CAST(lp.productId AS VARCHAR))
          ) THEN NULL
          ELSE NULLIF(trim(m.productName), '')
        END,
        CASE
          WHEN lower(trim(COALESCE(sn.productName, ''))) IN (
            lower('product ' || CAST(lp.productId AS VARCHAR)),
            lower('productid ' || CAST(lp.productId AS VARCHAR))
          ) THEN NULL
          ELSE NULLIF(trim(sn.productName), '')
        END,
        'productId ' || CAST(lp.productId AS VARCHAR)
      ) AS productName,
      m.imageUrl,
      m.rarity,
      m.number,
      m.productClass,
      m.productKind,
      lp.subTypeName,
      lp.latest_price,
      lp.latest_date
    FROM latest_prices lp
    LEFT JOIN metadata m
      ON m.productId = lp.productId
     AND m.groupId = lp.groupId
    LEFT JOIN signal_names sn
      ON sn.productId = lp.productId
     AND sn.groupId = lp.groupId
     AND COALESCE(sn.subTypeName, '') = COALESCE(lp.subTypeName, '')
    WHERE 1 = 1
      {product_kind_filter}
    ORDER BY
      CASE WHEN m.number IS NULL OR m.number = '' THEN 1 ELSE 0 END,
      m.number,
      productName,
      lp.subTypeName
    LIMIT {limit}
    """
    cols, rows = q(sql)
    available_filters = ["all"]
    if product_kind == "sealed":
        return {"columns": cols, "rows": rows, "available_filters": available_filters}
    if category.category_id == LORCANA_CATEGORY_ID:
        # Lorcana rarities don't fit the Pokemon menu ("rare" would also catch Super Rare), so a
        # Lorcana set gets its own menu (scripts/common/lorcana_rarity.py); the labels ride
        # along because the pages hold only the Pokemon labels.
        row_dicts = [dict(zip(cols, row)) for row in rows]
        kept, available_filters = lorcana_rarity.filter_set_rows(row_dicts, filters)
        labels = lorcana_rarity.set_filter_labels()
        return {"columns": cols, "rows": [tuple(r[c] for c in cols) for r in kept],
                "available_filters": available_filters,
                "filter_labels": {fid: labels[fid] for fid in available_filters if fid in labels}}
    rows, available_filters = _filter_browse_set_rows(cols, rows, filters)
    return {"columns": cols, "rows": rows, "available_filters": available_filters}
