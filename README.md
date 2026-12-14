# Pokemon Momentum

Pokemon Momentum is a market research and screening project for Pokemon TCG data.

It combines:
- a daily TCGCSV-backed pipeline, with Discord alerts
- DuckDB and Parquet storage
- a desktop app (Buy, Discover, Research, Track, Learn in one page) and a mobile page
- set, sealed-product, and budget research tools
- a 6-month "hold check" and PriceCharting graded prices on every card
- a family of English and Japanese market indexes
- collector placeholder/checklist resources
- Google-based synced tracking auth
- our own live storefront on poke6s.com (separate container, self-hosted through a Cloudflare
  Tunnel; `storefront/README.md`) and its LAN-only operations admin

The goal is simple: make it easier to spot what is moving, what may be starting to move, and which sets or products deserve attention.


## Public Pages

- `/`
  - desktop: the desktop app, every Buy, Discover, Research, Track and Learn view in one
    three-column page (see `docs/desktop_app.md`); phones and tablets: the mobile app
    (`mobile_app.html`, see `docs/mobile_app_plan.md`)
  - older desktop addresses (`/dashboard`, `/sealed-deals`, `/index-overview-*`, the area
    pages, `/home-preview`...) forward to the matching view; phones are never forwarded
- `/dashboard`
  - phones: the mobile app; desktop: forwards to the desktop app
- `/dashboard-classic`, `/dashboard-dev`
  - the older research dashboard's former desktop addresses (retired 2026-10-16); they forward
    like `/dashboard`. `dashboard.html` itself was deleted on 2026-10-31 (the mobile app covers it)
- `/mobile`
  - the mobile app on any device (`/mobile-classic` and `/mobile-rebuild` forward here)
- `/buy`, `/discover`, `/research`, `/track`, `/learn`
  - the header's area links; the server forwards each to its app view (their landing pages
    were deleted on 2026-12-12)
- `/collector-hub`, `/placeholders`
  - moved to poke6s.com on 2026-11-20 (the store); these addresses redirect there
- `/dashboard-dev`
  - desktop dashboard alias retained for development compatibility
- `/set-explorer`
  - set-cost, concentration, depth, generation, and rarity/variant browsing
- `/budget-builder`
  - budget-based card recommendation and diversification tool
- `/sealed-deals`
  - a sealed-product screening page focused on pack-value and product-level deal math
- `/account-settings`
  - lightweight synced tracking account management
- `/index-overview`
  - hub for the English/Japanese and era-specific market indexes
- `/index-overview-{index}`
  - individual index pages; see `docs/project_status.md` for the current route list

`/set-explorer`, `/budget-builder`, `/sealed-deals` and the index pages are covered by views
in the desktop app and are planned to forward there once it becomes the main page.


## Protected Operator Pages

These routes require a Google sign-in whose email is listed in
`POKEMON_MOMENTUM_ADMIN_USERS` (exact match):

- `/admin` (index of the tools below)
- `/bug-reports`
- `/supplier-pricing` (forwards to the store admin since 2026-11-22)
- `/supplier-profitability` (forwards to the store admin since 2026-11-21)


## What The Project Does

- tracks historical Pokemon price data
- serves screener views such as:
  - `Top Movers`
  - `Breakouts`
  - `Good Buys`
  - `Consistent Movers`
  - `Early Movers`
  - `Confirmed Movers`
  - `Set Strength`
- judges whether a card is likely to sell at a profit in six months after fees and
  shipping through `/hold_check` (`scripts/dashboards/hold_check.py`)
- shows PriceCharting graded prices (PSA 9/10, CGC 10) with a nightly history through
  `/graded_prices`; every price links back to PriceCharting, as its license requires
- compares sealed products with buying their booster packs loose (desktop app)
- supports set-level history through `/group_series`
- supports set-cost and concentration browsing through `/set_baskets`
- supports sealed deal screening through `/sealed_deals`
- supports budget-based recommendations through `/budget_builder`
- publishes prebuilt market-index snapshots through `/index-overview-data`
- publishes collector/checklist resources at poke6s.com/placeholders
- supports lightweight synced tags such as:
  - `Favorite`
  - `Watchlist`
  - `Research`
  - `Buy List`
- supports Google sign-in for synced tracking accounts
- routes dashboard TCGplayer outbound links through the configured affiliate link
- resolves in-stock poke6s.com listings for dashboard storefront links
- supports store-admin workflows for products, orders, shipping, pricing, refunds, reports,
  supplier quotes and supplier economics


## Storage

The project currently uses:

- DuckDB
  - working analytics database
  - metadata and snapshot tables
- Parquet
  - partitioned historical fact store
- CSV
  - metadata/intermediate fallback layer in some parts of the pipeline

In practice:
- historical price reads prefer Parquet when available
- the app falls back to DuckDB when needed


## Run With Docker

Build:

```bash
docker compose build
```

Start:

```bash
docker compose up -d
```

App URL:

```text
http://localhost:8001
```

Settings live in `.env` (never commit it). How each one reaches the code matters:

| Setting | Used for | Read by |
| --- | --- | --- |
| `POKEMON_MOMENTUM_GOOGLE_CLIENT_ID` | Google sign-in button | Website, via the `environment:` list in `docker-compose.yml` |
| `POKEMON_MOMENTUM_ADMIN_USERS` | Comma-separated admin emails (exact match). No default since 2026-12-12: unset means no admins | Website environment; set in `.env`, passed in by `docker-compose.yml`. Recreate the container after changing it: `deploy/update_market.sh` |
| `PRICECHARTING_API_TOKEN` | Nightly PriceCharting graded-price CSV | `fetch_pricecharting.py`, which reads `.env` itself |
| `POKE6S_DISCORD_WEBHOOK_URL`, `POKE6S_DISCORD_MENTION` | Pipeline alerts (mention defaults to `@everyone`; `none` disables) | `notify_discord.py` on the host, which reads `.env` itself |
| `POKE6S_DISCORD_BOT_TOKEN` | "Poke6s Control" bot that copies #bug-reports messages into the admin bug list | `import_discord_bug_reports.py` (runs in the container, reads `.env` itself) |
| `POKE6S_TCGCSV_USER_AGENT` | Optional override of the `Poke6sMarket/1.0.0` User-Agent | Pipeline runs (`docker-compose run`), via the `environment:` list in `docker-compose.yml`; blank means the default |
| `SQUARESPACE_*` | Retired/legacy Squarespace scripts only | The scripts read `.env` themselves; no live scheduled sync remains |

The website only sees the variables listed under `environment:` in `docker-compose.yml`;
add a setting there (and restart) before relying on it inside the app.

PSA cert lookup:

- set `POKEMON_MOMENTUM_PSA_ACCESS_TOKEN` in `.env` for server-side PSA cert verification
- optional: set `POKEMON_MOMENTUM_PSA_CACHE_TTL_DAYS` to override the default 30-day cache window


## Daily Pipeline

The nightly run is `scripts/pipeline/run_daily_update_host.sh`, started at 02:00 UTC by
the `pokemon-momentum-daily-update` systemd timer. DuckDB has one writer and the site keeps
the database open, so it copies the database, runs the pipeline for English, Japanese and
Lorcana against the copy, then swaps the copy in with one rename; the site notices and
reopens it without going down. It posts a summary to Discord. Details and rollback:
`docs/operator_runbook.txt`, "Nightly update: copy and swap".

Run the pipeline for one market manually (inside the container):

```bash
python scripts/pipeline/run_daily_update.py --category-id 3
```

Validate outputs:

```bash
python scripts/pipeline/validate_pipeline.py
```

### Other games: collect-only archive

This started while TCGCSV's daily archive was offline (2026-09-16 to 2026-10-31). The archive
is back and `data/raw` now holds every game's prices for every day, so this nightly
collection overlaps it; it is kept running for now. `scripts/pipeline/run_tcgcsv_collect_host.sh` (systemd timer, 03:30 UTC, user `adam`) saves
Magic (1), Yu-Gi-Oh (2) and One Piece (68) every night (Lorcana (71) until 2026-11-14,
when it moved into the nightly update; see `docs/lorcana_market_plan.md`), one
`data/tcgcsv_archive/<date>/tcgcsv-<date>-<categoryId>.tar.gz` per game, with the files
exactly as TCGCSV served them (product lists on Sundays). Nothing is loaded into DuckDB and
the website keeps running. The games and details are in
`scripts/download/collect_tcgcsv_categories.py`; the log is `logs/tcgcsv_collect.log`.

The current daily flow is:
1. download today's prices from TCGCSV, one request per set (TCGCSV's daily archive is
   also kept in `data/raw` by a nightly backfill; see `docs/operator_runbook.txt`)
2. load price history into DuckDB
3. refresh group metadata
4. refresh product metadata (only sets whose product file changed)
5. rebuild joined/named exports
6. build product signal snapshot
7. build group signal snapshot
8. build screener, sparkline, series, and health snapshots
9. download PriceCharting graded prices (English pass)
10. export parquet history
11. build index-overview snapshots (they read parquet, so they run last)

All TCGCSV requests go through `scripts/utilities/tcgcsv_client.py`, which follows TCGCSV's
usage guidelines (one request at a time, spaced out, stop on 403/429).

The host automation runs the flow for both English (`category_id=3`) and Japanese
(`category_id=85`) market data. See `docs/data_flow.txt` for the detailed source and
fallback rules.


## Testing

The repo now includes a lightweight test harness for:

- backend API route coverage
- frontend dashboard contract checks
- shared dashboard/query helper logic

Python app and test dependencies such as `fastapi` and `pytest` are installed in the
Docker image from `requirements.txt`, at exact versions, with everything underneath pinned in
`constraints.txt` (upgrade steps: `docs/operator_runbook.txt`, "Upgrading Python packages").
You do not need to install them on the Linux host unless you intentionally want a separate
non-Docker Python workflow.

The tests need the site's image to exist (it does once the site has been deployed with
`deploy/update_market.sh`), not a running container.

Run the suite (with coverage). It runs this folder's code in a throwaway container from the
site's image, not inside the live container, which runs the deployed copy (see "Deploying"
in `docs/operator_runbook.txt`):

```bash
make test
```

Run every discovered test with plain `pytest`:

```bash
make test-all
```

Run just the API route module:

```bash
make test-api
```

Current expectations:

- all tests pass
- target-module coverage stays at or above `90%`

The coverage gate currently measures the shared dashboard logic modules:

- `scripts/common/category_config.py`
- `scripts/common/product_classification.py`
- `scripts/dashboards/query_support.py`

This keeps the threshold honest without pretending the entire large dashboard API file
is already unit-test-shaped.


## Set Logos

Uploaded source logos can live in:

- `/opt/pokemon-momentum/images/set logos`

Sync them into the runtime logo folder with:

```bash
python3 scripts/utilities/sync_set_logos.py
```

The same run makes small copies for the apps (since 2026-12-14):

- `/opt/pokemon-momentum/images/logos/<groupId>.png`: the full-size logo (the store's Binder
  Art Maker uses these)
- `/opt/pokemon-momentum/images/logos/small/<groupId>.webp`: at most 200 x 120 px, a few KB;
  the desktop and phone apps show these (`setLogoImg` in `app_common.js`)

Commit both after adding a logo; `tests/test_set_logo_thumbs.py` fails if a logo has no small
copy. To remake only the small copies: `python3 scripts/utilities/sync_set_logos.py --thumbs`.


## Documentation

Start with [AGENTS.md](/opt/pokemon-momentum/AGENTS.md) (rules for anyone changing the
repo, and the "milestone" wrap-up routine) and [docs/todo.txt](/opt/pokemon-momentum/docs/todo.txt)
(the work list). Detailed docs live here:

- [docs/project_status.md](/opt/pokemon-momentum/docs/project_status.md)
- [docs/desktop_app.md](/opt/pokemon-momentum/docs/desktop_app.md)
- [docs/dashboard_how_to.txt](/opt/pokemon-momentum/docs/dashboard_how_to.txt)
- [docs/data_flow.txt](/opt/pokemon-momentum/docs/data_flow.txt)
- [docs/index_overview_maintenance.md](/opt/pokemon-momentum/docs/index_overview_maintenance.md)
- [docs/operator_runbook.txt](/opt/pokemon-momentum/docs/operator_runbook.txt) (includes Monitoring: the Grafana dashboards at http://192.168.1.240:3000)
- [docs/responsive_qa.md](/opt/pokemon-momentum/docs/responsive_qa.md)
- [docs/todo.txt](/opt/pokemon-momentum/docs/todo.txt)


## Notes

- The old `top200` prototype scripts and tables were removed on 2026-11-05 (still in git history).
- The application currently spans market research, collector tools, and protected
  Squarespace/store operations; `docs/project_status.md` is the concise project map.
- Generated-artifact handling is defined in `docs/project_status.md`; runtime outputs stay
  ignored while published Collector Hub assets remain versioned until deployment builds them.
