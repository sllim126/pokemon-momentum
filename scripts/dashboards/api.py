"""Pokemon Momentum web server: every page and JSON route of the research site (FastAPI).

Run by the `pokemon-momentum` container (uvicorn on port 8001; see docker-compose.yml). Every
route, its page and who may call it is listed in docs/api_routes.md, which a test keeps in
step with this file. Desktop app guide: docs/desktop_app.md; phone app: docs/mobile_app_plan.md.

Where the data comes from
- The nightly update (02:00 UTC, scripts/pipeline/run_daily_update.py) writes everything into
  data/processed/prices_db.duckdb. This server only reads it, through one shared read-only
  connection (query_support.get_con / q). Table names come from scripts/common/category_config
  (`pokemon_*` for English, category 3; `pokemon_jp_*` for Japanese, category 85).
- Most lists read a nightly snapshot table (product signal, screener, series, sparkline...)
  and answer in milliseconds. Many routes also have a slower fallback that computes the same
  thing from raw prices: it runs when a caller asks for non-default parameters, or when a
  snapshot is missing. If a list is slow, check which path it took first.
- The *_from() helpers in query_support pick the table (or a CSV fallback) for a category.
- PriceCharting graded prices: table pricecharting_prices; every price shown must link back to
  PriceCharting (AGENTS.md).

What is here, and where the rest went
This file sets up the app (middleware, caching headers, phone/desktop switch) and registers the
route files; the routes themselves were split out 2026-12-12 to 2026-12-13 (docs/api_routes.md
lists every route and its file). Here:
- page routes (HTML files, redirects, phone/desktop switch): `@app.get("/")` onwards.
  Supplier Pricing and Supplier Profitability moved to the store admin (2026-11-22 and
  2026-11-21); /supplier-pricing and /supplier-profitability only forward there. The
  Squarespace export upload and singles intake were retired 2026-11-20, D11; so were the End
  of Day and Embed research views, owner 2026-11-20
- images, set logos, Lorcana card pictures, /health, /categories, the PSA cert lookup
- /list_counts (menu counts for the desktop app) and the start-up jobs (Track record picks,
  mood warm-up, and again after the nightly data swap)
Route files (all in scripts/dashboards/):
- tracking_routes.py: sign-in, accounts, saved tags/views (data in tracking_store.py), and
  the sign-in and admin checks
- feedback_routes.py: bug reports and the owner's review notes
- catalog_routes.py: search and catalog, including /tracking/items/resolve
- screener_routes.py: the Discover lists
- budget_builders.py: Budget Builder and Graded Budget Builder
- market_data_routes.py: set, card and sealed data, including Sealed Deals (whose pack logic
  is in sealed_packs.py)
- market_indexes.py: the Market Stats indexes
- insights_routes.py: Market mood, Track record, Releases

Safety notes
- SQL is built with f-strings. Every value put into SQL is either cast (int/float), clamped,
  or has single quotes doubled first; keep doing that for any new parameter.
- Signed-in routes call require_tracking_user / require_admin_user before anything else.
- Graded prices don't rise steadily with grade (PSA 1s can sell above mid grades): never add
  checks that assume they do.
"""

import logging
import mimetypes
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, unquote, urlencode
import sys
import time
from contextlib import asynccontextmanager

from fastapi import Cookie, FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from scripts.dashboards import search_index
from scripts.dashboards.query_support import (
    category_config,
    health_snapshot_from,
    prices_from,
    q,
    on_data_swap,
)
# Market insights (insights_routes.py; moved 2026-12-13); the startup jobs below record the
# day's Track record picks and warm the mood with them.
from scripts.dashboards.insights_routes import router as insights_routes_router
from scripts.dashboards.insights_routes import (
    INSIGHT_CATEGORIES,
    market_mood_rows,
    record_daily_picks,
)
# Set, card and sealed data (market_data_routes.py; moved 2026-12-13).
from scripts.dashboards.market_data_routes import router as market_data_routes_router
from scripts.dashboards.market_data_routes import (
    group_signals,
    sealed_deals,
    set_baskets,
)
# Discover lists (screener_routes.py; moved 2026-12-13). list_counts() below finds the nine
# list routes by name in this module's globals(), so they are imported here by name.
from scripts.dashboards.screener_routes import router as screener_routes_router
from scripts.dashboards.screener_routes import (  # noqa: F401 (used through globals())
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
# Search and catalog (catalog_routes.py; moved 2026-12-13).
from scripts.dashboards.catalog_routes import router as catalog_routes_router
# Budget Builder and Graded Budget Builder (budget_builders.py; moved 2026-12-13).
from scripts.dashboards.budget_builders import router as budget_builders_router
# Market Stats indexes, built nightly and served at /index-overview-data (market_indexes.py;
# moved 2026-12-12).
from scripts.dashboards.market_indexes import router as market_indexes_router
from scripts.dashboards.market_indexes import (
    _INDEX_OVERVIEW_CACHE,
)
# Bug reports and review notes (feedback_routes.py; moved 2026-12-12).
from scripts.dashboards.feedback_routes import router as feedback_router
from scripts.dashboards.lorcana_routes import router as lorcana_router
# Sign-in, admin checks and saved lists (tracking_routes.py; moved 2026-12-12).
from scripts.dashboards.tracking_routes import router as tracking_router
from scripts.dashboards.tracking_routes import (
    _is_admin_request,
    require_admin_user,
)
# Sealed-product pack counts, mixes and product types (sealed_packs.py; moved 2026-12-12).
from scripts.dashboards.metrics import install_metrics
from scripts.dashboards.visitors import install_visitor_counting, list_keys_from
from scripts.dashboards.query_support import PROCESSED_DIR as _PROCESSED_DIR
from prometheus_client import Gauge
from scripts.dashboards.psa_service import (
    fetch_psa_cert_from_upstream,
    normalize_psa_lookup,
    psa_cache_is_fresh,
    psa_lookup_response,
    utcnow as psa_utcnow,
    validate_psa_cert_number,
)
from scripts.dashboards.tracking_store import (
    ensure_tracking_schema,
    get_psa_certification,
    upsert_psa_certification,
)
import threading

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
# Binder Art Maker, Collector Hub and Placeholder Library moved to the store on 2026-11-20
# (docs/market_inventory.md, option B).
SHOP_BINDER_ART_URL = "https://poke6s.com/binder-art"
SHOP_COLLECTOR_HUB_URL = "https://poke6s.com/collector-hub"
SHOP_PLACEHOLDERS_URL = "https://poke6s.com/placeholders"
ACCOUNT_SETTINGS_HTML = SCRIPT_DIR / "account_settings.html"
# The store admin (storefront/admin/, home network only), where the owner tools are moving.
STORE_ADMIN_URL = os.getenv("POKEMON_MOMENTUM_STORE_ADMIN_URL", "http://192.168.1.240:8011").rstrip("/")
# The mobile app (plan: docs/mobile_app_plan.md). Phones get it at /, /mobile and /dashboard
# since the owner switched it on early, 2026-10-31; /m-next stays as an address for it.
MOBILE_APP_HTML = SCRIPT_DIR / "mobile_app.html"
SITE_SHELL_JS = SCRIPT_DIR / "site_shell.js"
APP_COMMON_JS = SCRIPT_DIR / "app_common.js"
DESKTOP_THEME_CSS = SCRIPT_DIR / "desktop_theme.css"
ADMIN_HUB_HTML = SCRIPT_DIR / "admin_hub.html"
DESKTOP_HOME_HTML = SCRIPT_DIR / "desktop_home.html"
IMAGE_DIR_CANDIDATES = [
    SCRIPT_DIR.parents[2] / "images",
    Path("/app/images"),
    Path("/opt/pokemon-momentum/images"),
    Path.cwd() / "images",
]


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    """Runs once when the site starts: kicks off the start-up jobs (_start_background_jobs,
    near the end of this file) and serves until shutdown. Replaced the deprecated
    @app.on_event("startup") hook on 2026-12-26; the name resolves when the site starts,
    after the whole module has loaded."""
    _start_background_jobs()
    yield


app = FastAPI(lifespan=_lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)
# Compress answers for browsers that accept gzip (all of them). Nothing in front of uvicorn
# compressed before 2026-12-12, so the desktop app's first load moved about 4.6 MB of JSON;
# JSON shrinks about 10x (Sealed Deals: 1,010 KB -> about 100 KB). Small answers are left alone.
app.add_middleware(GZipMiddleware, minimum_size=1000)

ensure_tracking_schema()

# --- Monitoring (scripts/dashboards/metrics.py; dashboards in deploy/grafana/) -----------
# How old the Pokemon price history is. The nightly update should keep this under ~1.2
# days; Grafana turns the panel red past 2. Read from the same health snapshot as /health,
# at most every 5 minutes, so scrapes every 15 s cost almost nothing.
MARKET_LATEST_DATA = Gauge(
    "market_latest_data_timestamp_seconds",
    "Midnight UTC of the newest price date in the history (Pokemon, category 3)",
)
_market_freshness_checked = {"at": 0.0}


def _refresh_market_freshness() -> None:
    now = time.time()
    if now - _market_freshness_checked["at"] < 300:
        return
    _market_freshness_checked["at"] = now
    try:
        latest = health(3)["latest"]
        day = datetime.strptime(latest[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        MARKET_LATEST_DATA.set(day.timestamp())
    except Exception:  # a failed read must not break the scrape; the gauge keeps its last value
        pass


install_metrics(app, "market", refresh=_refresh_market_freshness)
# Visitors and page views per day (no cookies; see scripts/dashboards/visitors.py). The
# counts live in data/processed/visitors.sqlite3, which is never committed. The list keys turn on
# the per-list counts of the phone and desktop apps (people per ?list=, for docs/market_inventory.md).
install_visitor_counting(app, "market", _PROCESSED_DIR / "visitors.sqlite3", list_keys_from(APP_COMMON_JS))


def is_mobile_request(request: Request) -> bool:
    """Route phone and tablet browsers to the mobile-first decision page."""
    user_agent = request.headers.get("user-agent", "").lower()
    mobile_markers = (
        "android",
        "iphone",
        "ipad",
        "ipod",
        "mobile",
        "tablet",
        "silk/",
        "kindle",
    )
    return any(marker in user_agent for marker in mobile_markers)


def mobile_app_response() -> FileResponse:
    response = FileResponse(MOBILE_APP_HTML)
    response.headers["Cache-Control"] = "no-cache"
    return response


def dashboard_response_for_request(request: Request) -> FileResponse:
    """Phones get the mobile app, including old Browse Set / Browse Pokemon / Set Strength
    links (?tab=group_products&group_id=..., browse_species, group_signals), which the app
    opens in its own Sets and Pokémon views since step 1.4 (2026-10-31).

    Desktop visitors are normally forwarded to the desktop app before they get here
    (forward_desktop_to_app); any that aren't get the desktop app directly. The older research
    dashboard (dashboard.html) was deleted in the mobile clean-up, 2026-10-31.
    """
    if is_mobile_request(request):
        return mobile_app_response()
    return FileResponse(DESKTOP_HOME_HTML)


# ---- Desktop app as the desktop home page --------------------------------------------
#
# Desktop visitors get the single-page desktop app (desktop_home.html) at /. Every older
# desktop address forwards to the matching view in the app, so bookmarks, shared links and
# the shared header's menu links keep working. Phones and tablets are never forwarded:
# they keep the mobile page and the older pages exactly as before.
#
# The older research dashboard was retired for desktop on 2026-10-16: its addresses
# (/dashboard, /dashboard-classic, /dashboard-dev) forward to the app like the rest.
# dashboard.html itself was deleted in the mobile clean-up (2026-10-31).

# Old dashboard ?tab= values -> desktop app ?list= views.
OLD_TAB_TO_APP_LIST = {
    "top_movers": "top_movers",
    "confirmed_uptrends": "confirmed_uptrends",
    "sma30_holds": "sma30_holds",
    "early_uptrends": "early_uptrends",
    "under_the_radar": "under_the_radar",
    "breakouts": "breakouts",
    "good_buys": "good_buys",
    "group_products": "sets",  # becomes "set" when a group_id is given
    "group_signals": "sets",
    "time_to_buy": "sets",  # Time to Buy was left out of the app on purpose
    "browse_species": "species",
}
# Standalone pages and area landing pages -> desktop app views.
OLD_PAGE_TO_APP_LIST = {
    "/sealed-deals": "sealed_deals",
    "/budget-builder": "budget",
    "/set-explorer": "set_values",
    "/index-overview": "indexes",
    "/buy": "sealed_deals",
    "/discover": "sma30_holds",  # the desktop default list (DEFAULT_LIST in desktop_home.html)
    "/research": "sets",
    "/track": "track_all",
    "/learn": "guide",
}
# Old index detail pages, e.g. /index-overview-sv100 or /index-overview-jp-pokemon100.
OLD_INDEX_PAGE = re.compile(r"/index-overview-((?:jp-)?[a-z]+\d+)")
# Addresses of the older research dashboard.
OLD_DASHBOARD_PATHS = {"/dashboard", "/dashboard-classic", "/dashboard-dev"}
# Query parameters only the old dashboard uses; on / they mean an old-style link.
OLD_DASHBOARD_PARAMS = {"tab", "segment", "group_id", "category_id", "chart_mode", "days", "mode"}


def _app_url(list_key: str | None = None, **params) -> str:
    """Desktop app URL for a view; empty values are left out."""
    query = {"list": list_key, **params}
    query = {k: v for k, v in query.items() if v not in (None, "")}
    return "/" + (f"?{urlencode(query)}" if query else "")


def desktop_app_redirect(request: Request) -> str | None:
    """Where a request for an older page should go in the app, or None.

    The standalone pages (Sealed Deals, Budget Builder, Set Explorer, the index pages) go to
    the matching list for everyone: "/" is the desktop app on a computer and the phone app on
    a phone, and both read the same ?list= keys. Those pages were never laid out for phones
    (Sealed Deals was 1,644 px wide at 390 px), so phones are forwarded too (2026-12-02).
    The rest (old dashboard links, /home-preview, /mobile?mode=tracked) is desktop only:
    phones have their own handling for those (dashboard_response_for_request).

    Carries over the market (category_id=85 -> market=JP), Singles/Sealed
    (segment=sealed -> kind=sealed), the selected product and the set.
    """
    if request.method != "GET":
        return None
    path = request.url.path.rstrip("/") or "/"
    params = request.query_params
    market = "JP" if params.get("category_id") == "85" or params.get("market") == "JP" else None
    kind = "sealed" if params.get("segment") == "sealed" or params.get("kind") == "sealed" else None

    if path in OLD_PAGE_TO_APP_LIST:
        return _app_url(OLD_PAGE_TO_APP_LIST[path], market=market, kind=kind)
    index_page = OLD_INDEX_PAGE.fullmatch(path)
    if index_page:
        # /index-overview-sv100 -> sv100; /index-overview-jp-sv100 -> jp_sv100 (Japanese).
        # Only page addresses match: /index-overview-data is the app's own data source.
        index_key = index_page.group(1).replace("-", "_")
        return _app_url("index", index=index_key, market="JP" if index_key.startswith("jp_") else market)
    if is_mobile_request(request):
        return None
    if path == "/home-preview":
        return "/" + (f"?{request.url.query}" if request.url.query else "")
    if path == "/mobile" and params.get("mode") == "tracked":
        tag = params.get("tracked_tag") or "all"
        return _app_url(f"track_{tag}", market=market)
    # "/" with an old dashboard parameter is an old dashboard link, unless it names a list: the
    # app's own links always do, and its index pages use ?tab= too (Method, Breadth...).
    if path in OLD_DASHBOARD_PATHS or (path == "/" and "list" not in params and OLD_DASHBOARD_PARAMS & set(params)):
        tab = params.get("tab", "")
        list_key = OLD_TAB_TO_APP_LIST.get(tab)
        group_id = params.get("group_id")
        if tab == "group_products" and group_id:
            list_key = "set"
        return _app_url(list_key, market=market, kind=kind, product=params.get("product"),
                        set=group_id if list_key == "set" else None)
    return None


# Games whose data is loaded but not published yet (Lorcana: docs/lorcana_market_plan.md).
# Every market-data route takes ?category_id=, so without this gate anyone could read them at
# market.poke6s.com. Signed-in admins get the data; everyone else gets the same 404 as an
# unknown route. Remove a game from this set when the owner publishes it.
INTERNAL_CATEGORY_IDS = frozenset({"71"})


@app.middleware("http")
async def hide_internal_categories(request: Request, call_next):
    """404 for ?category_id=<an unpublished game> unless an admin is signed in."""
    requested = (request.query_params.get("category_id") or "").strip()
    if requested in INTERNAL_CATEGORY_IDS and not _is_admin_request(request):
        return JSONResponse({"detail": "Not Found"}, status_code=404)
    return await call_next(request)


@app.middleware("http")
async def forward_desktop_to_app(request: Request, call_next):
    """Send visitors on an older page to the app (see desktop_app_redirect; the standalone
    pages forward phones too)."""
    target = desktop_app_redirect(request)
    if target:
        return RedirectResponse(target, status_code=302)
    return await call_next(request)


# ---- Browser caching for public market data --------------------------------------------
#
# These answers come from data rebuilt once a night, are the same for every visitor and
# never depend on who is signed in, so browsers may reuse them for a few minutes (going
# back to a card or list then needs no request at all). Kept short so a visitor sees the
# new day's prices soon after the nightly update. Account, tracking and admin answers are
# never on this list.
PUBLIC_DATA_CACHE_SECONDS = 600
PUBLIC_DATA_PATHS = frozenset({
    "/health", "/categories", "/universe", "/groups", "/search", "/store_link",
    "/series", "/hold_check", "/graded_prices", "/card_details", "/index-overview-data",
    "/browse_species", "/group_products", "/group_signals", "/group_series", "/group_sparklines", "/sparklines", "/set_baskets",
    "/product_signals", "/sealed_deals", "/budget_builder", "/list_counts",
    "/top_movers", "/confirmed_uptrends", "/sma30_holds", "/early_uptrends",
    "/under_the_radar", "/breakouts", "/good_buys", "/set_dips", "/small_dips", "/time_to_buy",
})


@app.middleware("http")
async def cache_public_market_data(request: Request, call_next):
    """Let browsers reuse public market data for a while (PUBLIC_DATA_PATHS), and make them
    re-check pages, scripts and stylesheets on every visit."""
    response = await call_next(request)
    if (
        request.method == "GET"
        and request.url.path in PUBLIC_DATA_PATHS
        and response.status_code == 200
        and "cache-control" not in response.headers
    ):
        response.headers["Cache-Control"] = f"public, max-age={PUBLIC_DATA_CACHE_SECONDS}"
    elif (
        request.method == "GET"
        and response.status_code == 200
        and "cache-control" not in response.headers
        and (
            response.headers.get("content-type", "").startswith("text/html")
            or request.url.path.endswith((".js", ".css"))
        )
    ):
        # Pages, scripts and stylesheets: the browser must check for a newer copy every time
        # (cheap: an unchanged file answers 304 thanks to its ETag). Without this, browsers
        # guess a freshness period and can show an outdated page for hours after a change.
        response.headers["Cache-Control"] = "no-cache"
    return response


@app.get("/")
def dashboard(request: Request):
    """Home: the desktop app on desktop, the mobile page on phones and tablets."""
    if is_mobile_request(request):
        return dashboard_response_for_request(request)
    return FileResponse(DESKTOP_HOME_HTML)


@app.get("/dashboard")
def dashboard_alias(request: Request):
    """Phones: the mobile page. Desktop visitors never get here (forwarded to the app)."""
    return dashboard_response_for_request(request)


@app.get("/dashboard-classic")
def dashboard_classic(request: Request):
    """Retired 2026-10-16; kept so old links work. Phones: as /dashboard. Desktop: forwarded."""
    return dashboard_response_for_request(request)


@app.get("/mobile")
def mobile_dashboard_page():
    """The mobile app, on any device (switched from the old phone page 2026-10-31)."""
    return mobile_app_response()


@app.get("/mobile-classic")
@app.get("/mobile-rebuild")
def retired_mobile_pages():
    """The old phone page and the old mobile concept page were deleted in the mobile clean-up
    (2026-10-31; restore from the git tag backup/before-mobile-cleanup-2026-10-31 if ever
    needed). Their addresses forward to the mobile app so saved links keep working."""
    return RedirectResponse("/mobile", status_code=301)


@app.get("/dashboard-lab")
def retired_dashboard_lab():
    """The desktop layout prototype was deleted on 2026-11-20 once the desktop app replaced it
    (restore from the git tag backup/before-dashboard-lab-removal-2026-11-20 if ever needed).
    The address forwards to the home page so saved links keep working."""
    return RedirectResponse("/", status_code=301)


@app.get("/collector-hub")
def collector_hub():
    """Collector Hub lives on the shop now (poke6s.com/collector-hub, moved 2026-11-20;
    storefront/app/collector_hub.py)."""
    return RedirectResponse(SHOP_COLLECTOR_HUB_URL, status_code=301)


@app.get("/placeholders")
def placeholder_library():
    """The Placeholder Library lives on the shop now (poke6s.com/placeholders, moved
    2026-11-20; storefront/app/placeholder_library.py), and so do its files: the routes below
    forward the old file addresses there. The files are still generated in this checkout's
    "TCG Placeholders" folder by the nightly sync (scripts/utilities/sync_placeholder_library.py),
    which the shop reads through a read-only mount."""
    return RedirectResponse(SHOP_PLACEHOLDERS_URL, status_code=301)


@app.get("/binder-art")
def binder_art():
    """The free Binder Art Maker lives on the shop now (poke6s.com/binder-art, moved
    2026-11-20; code in storefront/app/binder_art.py and its template). Old links and search
    results follow this permanent redirect. Its logo list moved with it."""
    return RedirectResponse(SHOP_BINDER_ART_URL, status_code=301)


@app.get("/placeholder-downloads/{asset_id}")
def placeholder_download(asset_id: str):
    """Old download address: the shop uses the same ids (placeholder_library.DOWNLOADS)."""
    return RedirectResponse(f"{SHOP_PLACEHOLDERS_URL}/download/{quote(asset_id, safe='')}", status_code=301)


@app.get("/collector-assets/{bucket}/{asset_path:path}")
def collector_asset(bucket: str, asset_path: str):
    """Old page and file address: the shop uses the same bucket names (placeholder_library.BUCKETS)."""
    target = f"{SHOP_PLACEHOLDERS_URL}/files/{quote(bucket, safe='')}/{quote(asset_path, safe='/')}"
    return RedirectResponse(target, status_code=301)


@app.get("/account-settings")
def account_settings():
    return FileResponse(ACCOUNT_SETTINGS_HTML)


@app.get("/dashboard-dev")
def dashboard_dev(request: Request):
    """Retired 2026-10-16; kept so old links work. Phones: as /dashboard. Desktop: forwarded."""
    return dashboard_response_for_request(request)


# Retired 2026-11-20 (storefront plan D11): the Squarespace Export Upload and Singles Listing
# Intake. poke6s.com runs on its own store now (products and prices in its admin, home network
# only) and singles stay on TCGplayer (D10). Old bookmarks land on the Admin page instead.
#
# Also retired 2026-11-20 (owner): End of Day (/eod-dashboard, a stock-market-style index view
# over the same prices the Index Overview and Set Explorer show) and Embed (/embed, a small
# trend box for iframes on the old Squarespace site). Both were admin-only, so no visitor
# loses anything; their JSON routes (/eod/*) are gone too.
@app.get("/pricing-upload")
@app.get("/single-listings-upload")
@app.get("/eod-dashboard")
@app.get("/embed")
@app.head("/embed")
def retired_admin_pages():
    return RedirectResponse("/admin", status_code=301)


@app.get("/supplier-pricing")
@app.get("/supplier-profitability")
def supplier_pages_moved(request: Request, authorization: str | None = Header(default=None), tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token")):
    """Both supplier pages moved to the store admin (docs/market_inventory.md, option B):
    Supplier Profitability on 2026-11-21 (storefront/admin/supplier_profit.py), Supplier Pricing
    on 2026-11-22 (storefront/admin/supplier_quotes.py, with the quote ledger now at
    data/storefront/supplier_quotes.csv). The admin is on the home network only, so this forwards
    signed-in admins there; 302, not 301, because the admin's address is a setting."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    return RedirectResponse(f"{STORE_ADMIN_URL}{request.url.path}", status_code=302)


@app.get("/m-next")
def mobile_app_preview():
    """The mobile app's address while it was built (docs/mobile_app_plan.md); kept so links
    and the owner's review notes (/m-next/review-notes) keep working. Opens on any device."""
    return mobile_app_response()


# The old standalone pages (Set Explorer, Budget Builder, Sealed Deals, the index pages and
# the five area landing pages /buy ... /learn) were deleted on 2026-12-12: since 2026-12-02
# forward_desktop_to_app sends every visitor to their addresses to the matching app view
# (OLD_PAGE_TO_APP_LIST, OLD_INDEX_PAGE), so no route of their own is needed. The last copies
# are in git tag backup/before-old-pages-cleanup-2026-12-12.


@app.get("/site-shell.js")
def site_shell_js():
    """Shared site header (logo, Buy/Discover/Research/Track/Learn, Account) used by every page."""
    return FileResponse(SITE_SHELL_JS, media_type="application/javascript")


@app.get("/app-common.js")
def app_common_js():
    """List definitions, help text and helpers shared by the desktop app and the phone app."""
    return FileResponse(APP_COMMON_JS, media_type="application/javascript")


@app.get("/desktop-theme.css")
def desktop_theme_css():
    """Shared colors, panels and buttons for desktop pages outside the main desktop app."""
    return FileResponse(DESKTOP_THEME_CSS, media_type="text/css")


@app.get("/home-preview")
def desktop_home_preview():
    """The desktop app's former preview address. Desktop visitors are forwarded to /;
    phones (which the forward skips) get the app here too, as before."""
    return FileResponse(DESKTOP_HOME_HTML)


@app.get("/admin")
def admin_hub(authorization: str | None = Header(default=None), tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token")):
    """Links to the admin-only tools; 401/403 for anyone who isn't a signed-in admin."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    return FileResponse(ADMIN_HUB_HTML)


# Lorcana card images downloaded once from Lorcast (scripts/download/fetch_lorcast_images.py),
# named by TCGplayer productId. Lorcana is internal until the owner publishes it
# (docs/lorcana_market_plan.md), so this route is admin-only like the rest of Lorcana.
LORCANA_IMAGE_DIR = SCRIPT_DIR.parents[1] / "data" / "lorcana_images" / "large"
LORCANA_IMAGE_CACHE_SECONDS = 7 * 24 * 3600


@app.get("/lorcana/images.json")
def lorcana_card_image_ids(
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """The productIds that have a Lorcana image, so pages only ask for images that exist
    (a 404 per missing card would show as a console error). Admin-only like the images."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    ids = sorted(int(p.stem) for p in LORCANA_IMAGE_DIR.glob("*.avif") if p.stem.isdigit()) if LORCANA_IMAGE_DIR.is_dir() else []
    return JSONResponse({"ids": ids}, headers={"Cache-Control": "private, max-age=3600"})


@app.get("/lorcana/images/{product_id}.avif")
def lorcana_card_image(
    product_id: int,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """One Lorcana card image (674x940 AVIF). 404 when Lorcast has none: pages then use
    TCGplayer's imageUrl. product_id is an int, so the path can't leave the folder."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    path = LORCANA_IMAGE_DIR / f"{product_id}.avif"
    if not path.is_file():
        raise HTTPException(status_code=404, detail="No Lorcana image for this product")
    response = FileResponse(path, media_type="image/avif")
    # private: the route needs a sign-in, so shared caches must not keep a copy.
    response.headers["Cache-Control"] = f"private, max-age={LORCANA_IMAGE_CACHE_SECONDS}"
    return response


# Python 3.12's type table has no .webp; without this the small set-logo copies
# (images/logos/small/*.webp) would be served without an image content type.
mimetypes.add_type("image/webp", ".webp")


def resolve_image_path(filename: str) -> Path | None:
    relative = Path(unquote(filename))
    if relative.is_absolute() or ".." in relative.parts:
        return None
    for directory in IMAGE_DIR_CANDIDATES:
        path = (directory / relative).resolve()
        try:
            path.relative_to(directory.resolve())
        except ValueError:
            continue
        if path.exists() and path.is_file():
            return path
    return None


_SET_LOGO_CACHE: dict[str, object] = {"mtime": None, "ids": []}


@app.get("/set-logos.json")
def set_logos():
    """Group IDs that have an uploaded set logo, so pages only request logos that exist."""
    logo_dir = next((d / "logos" for d in IMAGE_DIR_CANDIDATES if (d / "logos").is_dir()), None)
    if logo_dir is None:
        return {"groupIds": []}
    mtime = logo_dir.stat().st_mtime
    if _SET_LOGO_CACHE["mtime"] != mtime:
        _SET_LOGO_CACHE["ids"] = sorted(int(f.stem) for f in logo_dir.glob("*.png") if f.stem.isdigit())
        _SET_LOGO_CACHE["mtime"] = mtime
    return {"groupIds": _SET_LOGO_CACHE["ids"]}


@app.get("/images/{filename:path}")
def image_asset(filename: str):
    path = resolve_image_path(filename)
    if path is None:
        raise HTTPException(status_code=404, detail="Image not found")
    return FileResponse(path)


@app.head("/images/{filename:path}")
def image_asset_head(filename: str):
    path = resolve_image_path(filename)
    if path is None:
        raise HTTPException(status_code=404, detail="Image not found")
    return FileResponse(path)


@app.get("/health")
def health(category_id: int = 3):
    """Report the active history source and latest available date for a category."""
    category = category_config(category_id)
    price_source = prices_from(category.category_id)
    cols, rows = q(
        f"""
        SELECT rows, latest
        FROM {health_snapshot_from(category.category_id)}
        """
    )
    r = dict(zip(cols, rows[0]))
    r["latest"] = str(r["latest"])
    r["source"] = "parquet" if price_source.startswith("read_parquet(") else "duckdb"
    r["category_id"] = category.category_id
    r["category"] = category.label
    return r


@app.get("/api/psa/cert/{cert_number}")
def psa_cert_lookup(
    cert_number: str,
    refresh: bool = False,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """PSA cert details. Fresh cached results are public; anything that would call PSA
    (a new or stale cert, or refresh=true) is admin-only, because it uses our PSA account
    and its daily allowance. No public page calls this yet (see docs/todo.txt, PSA)."""
    normalized_cert = validate_psa_cert_number(cert_number)
    cached_row = get_psa_certification(normalized_cert)
    if cached_row is not None and not refresh and psa_cache_is_fresh(cached_row):
        return psa_lookup_response(cached_row, source="cache")
    require_admin_user(authorization=authorization, tracking_token=tracking_token)

    payload = fetch_psa_cert_from_upstream(normalized_cert)
    normalized = normalize_psa_lookup(normalized_cert, payload)
    stored_row = upsert_psa_certification(
        normalized_cert,
        is_valid_request=normalized["is_valid_request"],
        server_message=normalized["server_message"] or None,
        raw_response_json=payload,
        normalized_card_name=normalized["normalized_card_name"],
        normalized_set_name=normalized["normalized_set_name"],
        normalized_grade=normalized["normalized_grade"],
        lookup_status=normalized["lookup_status"],
        last_checked_at=psa_utcnow().replace(microsecond=0).isoformat(),
    )
    return psa_lookup_response(stored_row, source="psa")


@app.get("/categories")
def categories():
    """Expose the market/category choices used by the dashboard selectors."""
    return {
        "items": [
            {"category_id": 3, "label": "Pokemon", "slug": "pokemon"},
            {"category_id": 85, "label": "Pokemon Japanese", "slug": "pokemon_jp"},
        ]
    }


# Market Stats indexes: /index-overview-data (market_indexes.py).
app.include_router(market_indexes_router)


# Sign-in, accounts and saved tags/views: /tracking/* and /account/* (tracking_routes.py).
app.include_router(tracking_router)


# Lorcana mode's film / ink data, admin-only: /lorcana/attributes.json, /lorcana/rankings
# (lorcana_routes.py). The Lorcana image routes are above, next to the other file routes.
app.include_router(lorcana_router)


# Bug reports and the owner's review notes: /bug_reports, /bug-reports, /m-next/review-*
# (feedback_routes.py).
app.include_router(feedback_router)


# Search and catalog: /tracking/items/resolve, /universe, /product_picker, /groups, /store_link,
# /search, /browse_species, /group_products (catalog_routes.py).
app.include_router(catalog_routes_router)


# Discover lists (screeners): /product_signals, /good_buys, /small_dips, /set_dips, /time_to_buy,
# /top_movers, /breakouts, /sma30_holds, /confirmed_uptrends, /under_the_radar, /early_uptrends
# (screener_routes.py).
app.include_router(screener_routes_router)


# Budget Builder and Graded Budget Builder: /budget_builder, /graded_budget_builder
# (budget_builders.py).
app.include_router(budget_builders_router)


# Set, card and sealed data: /group_signals, /group_series, /group_sparklines, /set_baskets,
# /sealed_deals, /series, /card_details, /hold_check, /graded_prices, /sparklines
# (market_data_routes.py).
app.include_router(market_data_routes_router)


# ---- Menu counts for the desktop app ------------------------------------------------------
#
# The desktop app shows how many items each list holds beside its menu entry. Until 2026-12-12
# it downloaded every list in full just to count them (Sealed Deals alone is 1 MB). Each count
# here is the length of the same route's answer with the parameters the app uses, so it matches
# what opening the list shows. Computing them all takes a few seconds (Top Movers, Sets and
# Sealed Deals are the slow ones), so the answer is kept for 10 minutes per market and kind.
LIST_COUNT_ROUTES = (
    "top_movers", "confirmed_uptrends", "sma30_holds", "early_uptrends", "under_the_radar",
    "breakouts", "good_buys", "small_dips", "set_dips",
)
LIST_COUNTS_CACHE_SECONDS = 600
_list_counts_cache: dict[tuple[int, str], tuple[float, dict]] = {}


@app.get("/list_counts")
def list_counts(product_kind: str = "card", category_id: int = 3):
    """How many rows each desktop list has: {"counts": {list key: n}}.

    Covers the market lists (for Singles or Sealed, as `product_kind`), Sets, Set values and
    Sealed Deals. Market Stats and My lists are counted in the browser (from its index list and
    the visitor's own saved items). A list whose route fails, such as a Pokémon-only list asked
    for another game, is left out, and the app shows no count for it.
    """
    kind = "sealed" if product_kind == "sealed" else "card"
    key = (int(category_id), kind)
    cached_entry = _list_counts_cache.get(key)
    if cached_entry and time.monotonic() - cached_entry[0] < LIST_COUNTS_CACHE_SECONDS:
        return cached_entry[1]
    # The route functions are called directly with the same values the desktop app sends
    # (desktop_home.html: fetchList, fetchSets, fetchSetValues, fetchSealedDeals).
    # globals(): the nine list routes live in screener_routes.py and are imported into this
    # module by name at the top; an import that looks unused there is used here.
    calls = {name: (lambda name=name: globals()[name](product_kind=kind, category_id=key[0])["rows"])
             for name in LIST_COUNT_ROUTES}
    calls["sets"] = lambda: group_signals(limit=1000, category_id=key[0])["rows"]
    calls["set_values"] = lambda: set_baskets(limit=2000, category_id=key[0])["rows"]
    calls["sealed_deals"] = lambda: sealed_deals(category_id=key[0], limit=2000, min_price=0.0, max_price=100000.0)["items"]
    counts = {}
    for name, call in calls.items():
        try:
            counts[name] = len(call())
        except Exception as exc:  # one broken list must not hide every other count
            logging.getLogger(__name__).info("list_counts: %s failed for %s: %s", name, key, exc)
    payload = {"counts": counts}
    _list_counts_cache[key] = (time.monotonic(), payload)
    return payload


# Market insights: /market_mood, /track_record, /releases (insights_routes.py).
app.include_router(insights_routes_router)


def _startup_jobs() -> None:
    """After a (re)start: prepare the search tables, record the day's Track record picks and warm
    the mood fallback.

    The nightly update restarts the site, so this runs once per new price date. Skipped under
    tests and when PM_SKIP_STARTUP_JOBS is set.
    """
    for cid in INSIGHT_CATEGORIES:
        try:
            search_index.warm(cid)   # first: it is quick, and visitors notice it most
        except Exception as exc:
            print(f"Search tables: warm-up failed (category {cid}): {exc}", flush=True)
    for cid in INSIGHT_CATEGORIES:
        try:
            record_daily_picks(cid)
        except Exception as exc:
            print(f"Track record: recording failed (category {cid}): {exc}", flush=True)
    for cid in INSIGHT_CATEGORIES:
        try:
            market_mood_rows(cid)
        except Exception as exc:
            print(f"Market mood: warm-up failed (category {cid}): {exc}", flush=True)


def _start_background_jobs() -> None:
    """Warm the search tables, record the Track record picks and warm Market mood in a
    background thread, so the site answers at once. Called by _lifespan at start-up; skipped
    in tests and when PM_SKIP_STARTUP_JOBS is set."""
    if os.environ.get("PM_SKIP_STARTUP_JOBS") or "pytest" in sys.modules:
        return
    threading.Thread(target=_startup_jobs, name="startup-jobs", daemon=True).start()


def _after_data_swap() -> None:
    """The nightly update swapped in a new database without restarting the site (2026-11-19):
    do what a restart used to do. Caches keyed by the latest price date refresh by themselves;
    the index overview cache is time-based, so it is emptied here."""
    _INDEX_OVERVIEW_CACHE.clear()
    if os.environ.get("PM_SKIP_STARTUP_JOBS") or "pytest" in sys.modules:
        return
    _startup_jobs()


on_data_swap(_after_data_swap)
