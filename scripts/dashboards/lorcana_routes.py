"""Lorcana-only routes for the market apps' Lorcana mode (docs/lorcana_market_plan.md, Phase 1).

Every route here is admin-only while Lorcana is internal, like /lorcana/images.json in api.py. They
take no ?category_id=, so the INTERNAL_CATEGORY_IDS gate in api.py doesn't cover them: each
calls require_admin_user itself.

- /lorcana/attributes.json: film, inks and rarity tier for every Lorcana card, keyed by
  productId. The pages load it once and filter any card list by film or ink in the browser, so
  the shared price routes need no Lorcana-only parameters.
- /lorcana/rankings?by=film|ink: Research → Films and Research → Inks, one row per film or ink
  ranked by the same breadth score as Research → Sets (build_group_signal_snapshot.py).
- /lorcana/cards?by=film|ink&name=...: one film's or ink's cards (every printing), with the
  same fields as a set's card list (/group_products), for the page a ranking row opens.
- /lorcana/graded_prices?productId=&subTypeName=: PriceCharting's graded prices for one
  Lorcana printing, the same answer as the Pokemon /graded_prices, from
  pricecharting_lorcana_prices (collected since 2026-12-26). /graded_prices itself is public and
  cached as public data, so Lorcana's go through this admin-only route. Every price shown links
  back to PriceCharting (`url`), the condition of their permission.

Ink rows (owner's choice, 2026-12-14): a two-ink card counts under each of its inks, there is
also a "Dual-ink" row holding just the two-ink cards, and cards with no ink (some promos and
Illumineer's Quest cards) are in a "No ink" row, so every card is reachable.

Both read lorcana_card_attributes, rebuilt nightly by
scripts/indicators/build_lorcana_card_attributes.py (cards only; sealed products have none of
these fields), and the rankings join it to the nightly product signal snapshot.
"""

from __future__ import annotations

from fastapi import APIRouter, Cookie, Header, HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from scripts.common.category_config import LORCANA_CATEGORY_ID
from scripts.dashboards.market_data_routes import graded_payload
from scripts.dashboards.query_support import EXTRACTED_DIR, db_has_table, product_signal_from, q
from scripts.dashboards.tracking_routes import require_admin_user

router = APIRouter()

ATTRIBUTES_TABLE = "lorcana_card_attributes"
ATTRIBUTES_CSV = EXTRACTED_DIR / "lorcana_card_attributes.csv"

# Names of the two ink rows that aren't an ink. The pages match on these strings too.
DUAL_INK = "Dual-ink"
NO_INK = "No ink"


def _attributes_source() -> str:
    """The attribute table, or its CSV copy when the database doesn't have it (as the other
    snapshot helpers in query_support.py fall back)."""
    if db_has_table(ATTRIBUTES_TABLE):
        return ATTRIBUTES_TABLE
    if ATTRIBUTES_CSV.exists():
        return f"read_csv_auto('{ATTRIBUTES_CSV}')"
    raise HTTPException(status_code=500, detail=f"{ATTRIBUTES_TABLE} not built yet")


@router.get("/lorcana/attributes.json")
def lorcana_attributes(
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """{"fields": [...], "cards": {productId: [film, inks, tier]}}: inks is "Amber;Steel" for a
    two-ink card and "" when there's none. About 3,700 cards, so a compact list per card."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    _cols, rows = q(f"""
        SELECT productId, COALESCE(property, ''), COALESCE(inks, ''), COALESCE(rarity_tier, '')
        FROM {_attributes_source()}
        WHERE productId IS NOT NULL
    """)
    cards = {str(int(pid)): [film, inks, tier] for pid, film, inks, tier in rows}
    return JSONResponse({"fields": ["film", "inks", "tier"], "cards": cards},
                        headers={"Cache-Control": "private, max-age=3600"})


def _keyed_sql(by: str) -> str:
    """productId, name pairs: a card's film, or each of its ink rows (see the module docstring)."""
    attributes = _attributes_source()
    if by == "film":
        return f"SELECT productId, COALESCE(NULLIF(trim(property), ''), 'Unknown') AS name FROM {attributes}"
    return f"""
        SELECT productId, trim(ink_name) AS name
        FROM {attributes}, UNNEST(string_split(inks, ';')) AS t(ink_name)
        WHERE COALESCE(inks, '') <> ''
        UNION ALL
        SELECT productId, '{DUAL_INK}' FROM {attributes} WHERE inks LIKE '%;%'
        UNION ALL
        SELECT productId, '{NO_INK}' FROM {attributes} WHERE COALESCE(inks, '') = ''
    """


def _rankings_sql(by: str) -> str:
    """One row per film or ink, ranked like the Sets view. Each printing (Normal, Cold Foil) is
    an item, as in the set rankings; card_count counts distinct cards."""
    keyed = _keyed_sql(by)
    signals = product_signal_from(LORCANA_CATEGORY_ID)
    return f"""
    WITH keyed AS ({keyed}),
    latest AS (
      SELECT * FROM {signals}
      WHERE latest_date = (SELECT MAX(latest_date) FROM {signals})
        AND categoryId = {LORCANA_CATEGORY_ID}
    ),
    joined AS (
      SELECT k.name, s.*
      FROM keyed k JOIN latest s ON s.productId = k.productId
    ),
    grouped AS (
      SELECT
        name,
        MAX(latest_date) AS latest_date,
        COUNT(*) AS item_count,
        COUNT(DISTINCT productId) AS card_count,
        AVG(roc_30d_pct) AS avg_30d_pct,
        AVG(roc_90d_pct) AS avg_90d_pct,
        AVG(CASE WHEN latest_price > sma_30 AND sma_30 IS NOT NULL THEN 1.0 ELSE 0.0 END) * 100 AS pct_above_sma30,
        AVG(CASE WHEN breakout_90d_flag = 1 THEN 1.0 ELSE 0.0 END) * 100 AS pct_at_90d_high,
        -- The most valuable printing, shown as the row's top card.
        arg_max(productId, latest_price) AS top_productId,
        arg_max(subTypeName, latest_price) AS top_subTypeName,
        arg_max(productName, latest_price) AS top_name,
        arg_max(rarity, latest_price) AS top_rarity,
        MAX(latest_price) AS top_price
      FROM joined
      GROUP BY name
    )
    SELECT *,
      -- Same weights as breadth_score in build_group_signal_snapshot.py.
      0.35 * COALESCE(LEAST(GREATEST(avg_30d_pct, -100), 200), 0) +
      0.2 * COALESCE(LEAST(GREATEST(avg_90d_pct, -100), 200), 0) +
      0.25 * COALESCE(pct_above_sma30, 0) +
      0.2 * COALESCE(pct_at_90d_high, 0) AS breadth_score
    FROM grouped
    ORDER BY breadth_score DESC, avg_30d_pct DESC, name
    """


@router.get("/lorcana/rankings")
def lorcana_rankings(
    by: str = "film",
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """Research → Films (by=film) or Research → Inks (by=ink): {columns, rows}, like /group_signals."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    if by not in ("film", "ink"):
        raise HTTPException(status_code=422, detail="by must be film or ink")
    cols, rows = q(_rankings_sql(by))
    return JSONResponse(jsonable_encoder({"columns": cols, "rows": [list(r) for r in rows]}),
                        headers={"Cache-Control": "private, max-age=3600"})


# Fields of each row, matching /group_products so the pages draw both with the same code.
CARD_FIELDS = ("productId", "groupId", "groupName", "productName", "imageUrl", "rarity", "number",
               "productKind", "subTypeName", "latest_price", "roc_30d_pct", "roc_90d_pct")


@router.get("/lorcana/cards")
def lorcana_cards(
    by: str,
    name: str,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """Every printing of one film's (by=film) or one ink's (by=ink) cards, priciest first:
    {columns, rows}. name is a row name from /lorcana/rankings ("Frozen", "Dual-ink")."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    if by not in ("film", "ink"):
        raise HTTPException(status_code=422, detail="by must be film or ink")
    signals = product_signal_from(LORCANA_CATEGORY_ID)
    fields = ", ".join(f"s.{f}" for f in CARD_FIELDS)
    cols, rows = q(f"""
        WITH keyed AS ({_keyed_sql(by)})
        SELECT {fields}
        FROM keyed k
        JOIN {signals} s ON s.productId = k.productId
        WHERE k.name = ?
          AND s.categoryId = {LORCANA_CATEGORY_ID}
          AND s.latest_date = (SELECT MAX(latest_date) FROM {signals})
        ORDER BY s.latest_price DESC NULLS LAST, s.productName, s.subTypeName
    """, [name])
    return JSONResponse(jsonable_encoder({"columns": cols, "rows": [list(r) for r in rows]}),
                        headers={"Cache-Control": "private, max-age=3600"})


GRADED_TABLE = "pricecharting_lorcana_prices"


@router.get("/lorcana/graded_prices")
def lorcana_graded_prices(
    productId: int,
    subTypeName: str,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """PriceCharting graded prices for one Lorcana printing (see the module docstring). Private
    cache: the answer needs an admin sign-in, so shared caches must not keep it."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    payload = graded_payload(GRADED_TABLE, productId, subTypeName)
    return JSONResponse(jsonable_encoder(payload), headers={"Cache-Control": "private, max-age=600"})
