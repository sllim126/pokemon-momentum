"""Market insights: Market mood, Track record and recent releases.

Moved out of api.py unchanged on 2026-12-13 (api.py split, stage 7); api.py registers `router`.
Added 2026-11-06 after a look at similar sites. The heavy parts are prepared once a day: the
mood comes from a nightly snapshot table (scripts/indicators/build_market_mood_snapshot.py),
and the Track record's picks are recorded when the site starts (after every nightly update):
api.py's startup jobs call record_daily_picks and market_mood_rows.

- /market_mood: how the market moved, per day.
- /track_record: how the lists' past picks did since (TRACKED_LISTS, built on
  market_data_routes.series).
- /releases: sets released recently, plus the hand-entered upcoming ones.
"""

import json
import pandas as pd
import threading
from datetime import date
from pathlib import Path

from fastapi import APIRouter

from scripts.common import market_mood
from scripts.dashboards import pick_tracker
from scripts.dashboards.market_data_routes import series
from scripts.dashboards.query_support import (
    category_config,
    db_has_table,
    get_con,
    groups_from,
    product_signal_from,
    q,
    series_snapshot_from,
    set_release_dates,
    to_jsonable,
)
from scripts.dashboards.screener_routes import (
    breakouts,
    confirmed_uptrends,
    early_uptrends,
    good_buys,
    set_dips,
    sma30_holds,
    small_dips,
    top_movers,
    under_the_radar,
)
from scripts.dashboards.tracking_store import (
    load_budget_picks,
    load_list_picks,
    record_list_picks,
    recorded_pick_dates,
)

# The repository root, as in api.py: the hand-entered upcoming sets file is found from it.
SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
router = APIRouter()


# The lists the Track record follows: (key, label shown, route function, field with the price
# the list showed). Singles only; each list's own default settings, as a visitor first sees it.
TRACKED_LISTS = (
    ("top_movers", "Top Movers", top_movers, "p_now"),
    ("confirmed_uptrends", "Confirmed Movers", confirmed_uptrends, "latest_price"),
    ("sma30_holds", "Consistent Movers", sma30_holds, "latest_price"),
    ("early_uptrends", "Early Movers", early_uptrends, "latest_price"),
    ("under_the_radar", "Under the Radar", under_the_radar, "latest_price"),
    ("breakouts", "Breakouts", breakouts, "latest_price"),
    ("good_buys", "Pullbacks", good_buys, "latest_price"),
    ("small_dips", "Small Dips", small_dips, "latest_price"),
    ("set_dips", "Whole-set Dips", set_dips, "latest_price"),
)


TRACK_RECORD_LABELS = {key: label for key, label, _, _ in TRACKED_LISTS} | {"budget": "Budget Builder"}


INSIGHT_CATEGORIES = (3, 85)  # English and Japanese


# Market mood rows: from the nightly table when it exists, else computed here once per price
# date (about 30 s, so only in the background) and kept in memory.
_mood_cache: dict[int, tuple[str, list[dict]]] = {}


_mood_lock = threading.Lock()


_track_record_cache: dict[tuple, dict] = {}


# Upcoming sets are entered by hand (TCGCSV only lists a set once it's on sale).
UPCOMING_SETS_JSON = REPO_ROOT / "scripts" / "common" / "upcoming_sets.json"


RECENT_RELEASE_DAYS = 120


def _signal_latest_date(category_id: int) -> str | None:
    """The price date of the product signal snapshot the lists are built from."""
    source = product_signal_from(category_id)
    _, rows = q(f"SELECT MAX(latest_date) FROM {source} WHERE categoryId = ?", [category_id])
    return str(rows[0][0])[:10] if rows and rows[0][0] else None


def record_daily_picks(category_id: int = 3) -> int:
    """Store today's top picks from every list in TRACKED_LISTS, once per price date.

    Returns the number of picks added (0 when the date was already recorded). A list that
    fails is skipped and logged; the others are still recorded.
    """
    price_date = _signal_latest_date(category_id)
    if not price_date or price_date in recorded_pick_dates(category_id):
        return 0
    picks = []
    for key, _label, route, price_field in TRACKED_LISTS:
        try:
            payload = route(product_kind="card", category_id=category_id)
        except Exception as exc:  # one broken list must not stop the rest being recorded
            print(f"Track record: {key} (category {category_id}) failed: {exc}", flush=True)
            continue
        cols = payload.get("columns") or []
        for rank, raw in enumerate((payload.get("rows") or [])[: pick_tracker.PICKS_PER_LIST], 1):
            row = dict(zip(cols, raw))
            price = row.get(price_field) or row.get("latest_price")
            if row.get("productId") is None or not row.get("subTypeName") or not price:
                continue
            picks.append({"list_key": key, "rank": rank, "product_id": row["productId"],
                          "sub_type_name": row["subTypeName"], "entry_price": float(price)})
    added = record_list_picks(category_id, price_date, picks)
    print(f"Track record: recorded {added} picks for {price_date} (category {category_id})", flush=True)
    return added


def _series_latest_date(category_id: int) -> str | None:
    source = series_snapshot_from(category_id)
    _, rows = q(f"SELECT MAX(latest_date) FROM {source} WHERE categoryId = ?", [category_id])
    return str(rows[0][0])[:10] if rows and rows[0][0] else None


def market_mood_rows(category_id: int, compute_if_missing: bool = True) -> list[dict] | None:
    """The daily breadth counts behind the Market mood (and the Track record's baseline).

    None when there's no table and compute_if_missing is False and nothing is cached yet.
    """
    table = category_config(category_id).market_mood_snapshot_table
    if db_has_table(table):
        cols, rows = q(f"SELECT * FROM {table} ORDER BY date")
        return [dict(zip(cols, row)) for row in rows]
    latest = _series_latest_date(category_id)
    cached = _mood_cache.get(category_id)
    if cached and cached[0] == latest:
        return cached[1]
    if not compute_if_missing:
        return None
    with _mood_lock:
        cached = _mood_cache.get(category_id)
        if cached and cached[0] == latest:
            return cached[1]
        cols, rows = q(market_mood.mood_sql(series_snapshot_from(category_id), product_signal_from(category_id), category_id))
        result = [dict(zip(cols, row)) for row in rows]
        _mood_cache[category_id] = (latest, result)
        return result


def _in_background(name: str, target, *args) -> None:
    """Run target(*args) on a daemon thread, logging (not raising) any failure."""
    def run():
        try:
            target(*args)
        except Exception as exc:
            print(f"Background job {name} failed: {exc}", flush=True)
    threading.Thread(target=run, name=name, daemon=True).start()


@router.get("/market_mood")
def market_mood_route(category_id: int = 3):
    """Market mood: today's 0-100 breadth reading, its band, a week and a month ago, and the
    daily history (scripts/common/market_mood.py explains the three parts)."""
    category = category_config(category_id)
    rows = market_mood_rows(category.category_id, compute_if_missing=False)
    if rows is None:
        if not _mood_lock.locked():
            _in_background(f"mood-{category.category_id}", market_mood_rows, category.category_id)
        return {"available": False, "computing": True}
    return to_jsonable(market_mood.mood_summary(market_mood.score_rows(rows)))


def _series_for_keys(category_id: int, keys: set[tuple[int, str]]) -> tuple[dict, str | None]:
    """{(productId, subTypeName): (dates, prices)} from the series snapshot, and its latest date."""
    if not keys:
        return {}, None
    source = series_snapshot_from(category_id)
    frame = pd.DataFrame(sorted(keys), columns=["productId", "subTypeName"])
    con = get_con()
    try:
        con.register("track_keys", frame)
        rows = con.execute(
            f"""
            SELECT s.productId, s.subTypeName, s.dates_json, s.prices_json, s.latest_date
            FROM {source} s
            JOIN track_keys k ON k.productId = s.productId AND k.subTypeName = s.subTypeName
            WHERE s.categoryId = ? AND s.latest_date = (SELECT MAX(latest_date) FROM {source} WHERE categoryId = ?)
            """,
            [category_id, category_id],
        ).fetchall()
    finally:
        con.close()
    series = {(int(r[0]), str(r[1])): (json.loads(r[2] or "[]"), json.loads(r[3] or "[]")) for r in rows}
    latest = max((str(r[4])[:10] for r in rows), default=None) or _series_latest_date(category_id)
    return series, latest


@router.get("/track_record")
def track_record(category_id: int = 3):
    """How each list's picks did 7, 14 and 30 days later, against the whole market.

    See scripts/dashboards/pick_tracker.py for the rules. Cached until the price date or the
    number of recorded picks changes.
    """
    category = category_config(category_id)
    cid = category.category_id
    signal_date = _signal_latest_date(cid)
    if signal_date and signal_date not in recorded_pick_dates(cid):
        # The site normally records at start-up; this catches a start before the snapshot was ready.
        _in_background(f"record-picks-{cid}", record_daily_picks, cid)
    picks = load_list_picks(cid) + load_budget_picks("raw", cid)
    keys = {(int(p["product_id"]), str(p["sub_type_name"])) for p in picks}
    cache_key = (cid, signal_date, len(picks))
    if cache_key in _track_record_cache:
        return _track_record_cache[cache_key]
    series, latest = _series_for_keys(cid, keys)
    mood_rows = market_mood_rows(cid, compute_if_missing=False) or []
    payload = pick_tracker.build_track_record(
        picks,
        series,
        date.fromisoformat(latest) if latest else date.today(),
        market_mood.baseline_by_date(mood_rows),
        TRACK_RECORD_LABELS,
    )
    payload["baseline_ready"] = bool(mood_rows)
    # Names and pictures for the recent picks.
    recent_keys = {(r["product_id"], r["sub_type_name"]) for r in payload["recent"]}
    if recent_keys:
        frame = pd.DataFrame(sorted(recent_keys), columns=["productId", "subTypeName"])
        con = get_con()
        try:
            con.register("recent_keys", frame)
            rows = con.execute(
                f"""
                SELECT s.productId, s.subTypeName, s.productName, s.groupName, s.imageUrl, s.number, s.rarity
                FROM {product_signal_from(cid)} s
                JOIN recent_keys k ON k.productId = s.productId AND k.subTypeName = s.subTypeName
                WHERE s.categoryId = ? AND s.latest_date = (SELECT MAX(latest_date) FROM {product_signal_from(cid)} WHERE categoryId = ?)
                """,
                [cid, cid],
            ).fetchall()
        finally:
            con.close()
        names = {(int(r[0]), str(r[1])): r[2:] for r in rows}
        for row in payload["recent"]:
            name, group, image, number, rarity = names.get((row["product_id"], row["sub_type_name"]), (None,) * 5)
            row.update({"productName": name, "groupName": group, "imageUrl": image, "number": number,
                        "rarity": rarity, "list_label": TRACK_RECORD_LABELS.get(row["list_key"], row["list_key"])})
    payload = to_jsonable(payload)
    _track_record_cache.clear()  # only the newest is worth keeping
    _track_record_cache[cache_key] = payload
    return payload


@router.get("/releases")
def releases(category_id: int = 3, days: int = RECENT_RELEASE_DAYS):
    """Release calendar: sets out in the last `days` days, with their top card, how many
    cards they have, what the singles add up to and their average 7- and 30-day move; plus
    upcoming sets from scripts/common/upcoming_sets.json for this market.
    """
    category = category_config(category_id)
    cid = category.category_id
    days = max(14, min(days, 400))
    latest = _signal_latest_date(cid)
    today = date.fromisoformat(latest) if latest else date.today()
    release = set_release_dates(cid)
    recent_ids = {
        gid: info["release_date"] for gid, info in release.items()
        if info.get("release_date") and (today - date.fromisoformat(info["release_date"])).days <= days
        and date.fromisoformat(info["release_date"]) <= today
    }
    recent = []
    if recent_ids:
        id_list = ", ".join(str(int(g)) for g in recent_ids)
        source = product_signal_from(cid)
        cols, rows = q(
            f"""
            WITH s AS (
                SELECT * FROM {source}
                WHERE categoryId = ? AND groupId IN ({id_list}) AND productKind = 'card'
                  AND latest_date = (SELECT MAX(latest_date) FROM {source} WHERE categoryId = ?)
            ), top AS (
                SELECT groupId, productId, subTypeName, productName, imageUrl, latest_price, rarity,
                       ROW_NUMBER() OVER (PARTITION BY groupId ORDER BY latest_price DESC NULLS LAST) AS rn
                FROM s
            )
            SELECT s.groupId, ANY_VALUE(s.groupName) AS groupName, COUNT(DISTINCT s.productId) AS cards,
                   SUM(s.latest_price) AS singles_total,
                   AVG(s.roc_7d_pct) FILTER (WHERE s.latest_price >= 5) AS avg_7d_pct,
                   AVG(s.roc_30d_pct) FILTER (WHERE s.latest_price >= 5) AS avg_30d_pct,
                   ANY_VALUE(t.productId) AS top_productId, ANY_VALUE(t.subTypeName) AS top_subTypeName,
                   ANY_VALUE(t.productName) AS top_name, ANY_VALUE(t.imageUrl) AS top_image,
                   ANY_VALUE(t.latest_price) AS top_price, ANY_VALUE(t.rarity) AS top_rarity
            FROM s
            LEFT JOIN top t ON t.groupId = s.groupId AND t.rn = 1
            GROUP BY s.groupId
            """,
            [cid, cid],
        )
        for row in rows:
            item = dict(zip(cols, row))
            item["release_date"] = recent_ids.get(int(item["groupId"]))
            recent.append(item)
        recent.sort(key=lambda r: r["release_date"] or "", reverse=True)
    # Upcoming: sets TCGCSV already lists with a later date (pre-orders), then the hand-kept
    # file for sets that aren't listed yet. A hand entry with the same name as a listed set is
    # dropped, since the listed one has the real date.
    upcoming = []
    groups_by_id = {}
    future_ids = [gid for gid, info in release.items()
                  if info.get("release_date") and date.fromisoformat(info["release_date"]) > today]
    if future_ids:
        _, rows = q(f"SELECT groupId, name FROM {groups_from(cid)} WHERE groupId IN ({', '.join(str(int(g)) for g in future_ids)})")
        groups_by_id = {int(r[0]): r[1] for r in rows}
    for gid in future_ids:
        when = release[gid]["release_date"]
        upcoming.append({"name": groups_by_id.get(int(gid), f"Set {gid}"), "groupId": int(gid), "release_date": when,
                         "status": "listed", "note": "", "days_away": (date.fromisoformat(when) - today).days})
    try:
        entries = json.loads(UPCOMING_SETS_JSON.read_text())
    except (OSError, ValueError):
        entries = {}
    market = "JP" if cid == 85 else "EN"
    listed_names = " | ".join(str(u["name"]).lower() for u in upcoming)
    for entry in entries.get("sets", []):
        when = entry.get("release_date")
        if entry.get("market", "EN") != market or not when or when <= today.isoformat():
            continue
        if str(entry.get("name", "")).lower() in listed_names:
            continue
        upcoming.append({**entry, "days_away": (date.fromisoformat(when) - today).days})
    upcoming.sort(key=lambda e: e["release_date"])
    return to_jsonable({
        "as_of": today.isoformat(),
        "days": days,
        "recent": recent,
        "upcoming": upcoming,
        "upcoming_checked": entries.get("checked"),
    })
