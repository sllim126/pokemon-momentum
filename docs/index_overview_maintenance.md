# Index Overview Maintenance Guide

This document explains how the desktop Index Overview pages are wired and how to safely extend them.

## Architecture

The index experience has two layers:

1. Static page routes:
- `/index-overview` (hub page)
- `/index-overview-<key>` (all detail routes serve one shared template)

2. Shared data API:
- `/index-overview-data?index=<key>`

Every page pulls data from `/index-overview-data`, then renders:
- stat cards
- Plotly chart (index level / aggregate value)
- included set grid
- top-N holdings based on each index definition's `constituent_limit`

The desktop app (`/`, Research → Market Stats → Indexes) reads the same
`/index-overview-data` payload and shows the level chart with set-release markers, the
top cards, included sets, reshuffles and a method summary. Its list of indexes per market
is `INDEXES` (eras) and `MARKET_INDEXES` (markets) in `scripts/dashboards/desktop_home.html`,
and the same two lists in `scripts/dashboards/mobile_app.html`; add a new key there too.
Market Stats → Indexes shows two groups: **Markets** first, then **Eras**.

## Snapshots and the nightly order

`/index-overview-data` normally serves a JSON snapshot built nightly by
`scripts/indicators/build_index_overview_snapshot.py`. Indexes read the parquet price
history, so the nightly update builds them **after** the parquet export
(`scripts/pipeline/run_daily_update.py`). Until 2026-10-10 the step ran before the export
and every index lagged one night behind; after the September 2026 data gap that left them
showing 2026-09-15. If an index's "as of" date trails the site's "Prices as of" date,
rebuild the snapshots by hand:

```bash
docker-compose exec -T pokemon-momentum python scripts/indicators/build_index_overview_snapshot.py --category-id 3
docker-compose exec -T pokemon-momentum python scripts/indicators/build_index_overview_snapshot.py --category-id 85
```

The API also keeps each payload in memory for a while; restart the app to pick up new
snapshots immediately.

## Source Files

- Backend/API: `scripts/dashboards/api.py`
- Definitions and membership exclusions: `scripts/dashboards/index_config.py`
- Era-classification rules: `scripts/dashboards/query_support.py`
- Hub page: `scripts/dashboards/index_overview_hub.html`
- Shared detail page: `scripts/dashboards/index_overview_detail.html`
- Snapshot validator: `scripts/validate_index_overviews.py`
- Contract tests: `tests/test_secondary_pages.py`

## Current Index Keys

Configured in `INDEX_DEFINITIONS` inside `index_config.py`.

- `pokemon100`: all active English groups
- `sv100`: explicit Scarlet & Violet group list
- `mega100`: generation bucket `MEG`
- `swsh100`: generation bucket `SWSH`
- `sm100`: generation bucket `SM`
- `xy100`: generation bucket `XY`
- `bw100`: generation bucket `BW`
- `dp100`: generation bucket `DP/HGSS`
- `ex100`: generation bucket `EX`
- `wotc100`: explicit WOTC groups (Base Set through Gym Challenge)
- `neo100`: explicit Neo groups (Genesis through Destiny)
- `ecard100`: explicit e-Card groups (Expedition through Skyridge)
- `jp_pokemon100`: all active Japanese groups, top 151
- `jp_sv100`: Japanese generation bucket `SV`

Market indexes (`MARKET_INDEX_DEFINITIONS`, `group: "markets"`, `method: "equal_weight"`;
added 2026-12-03, one set per market as the owner chose):

- `market_all`, `market_singles`, `market_sealed`: English, every single and sealed product,
  singles only, sealed only
- `jp_market_all`, `jp_market_singles`, `jp_market_sealed`: the same for Japanese

## Market indexes (equal-weighted)

Built by `_build_market_index_payload` in `api.py`, not the top-N method below:

- Every product of the index's `kinds` (productKind `card` and/or `sealed`) counts equally.
  Each day the index moves by the average of every product's own price ratio
  (price / previous price), chained from 1,000. A product counts on a day when its previous
  price was $2 or more (`MARKET_INDEX_MIN_PRICE`) and at most 14 days old
  (`MARKET_INDEX_MAX_GAP_DAYS`), so new products join the day after their first price.
- Prices are the cleaned ones: the nightly odd-sale overrides (`<slug>_odd_sale_overrides`)
  are joined in, so single odd sales don't move the market. Each ratio is also clipped to
  0.5-2.0 (`MARKET_INDEX_RATIO_CLIP`).
- The series starts the day before the first day with 1,000 counted moves (or a quarter of
  the latest day's count): English 2024-02-08, Japanese 2024-12-11.
- Each series row has `breadth_pct`: of the products priced $2+ that day and not exactly at
  their 30-day average, the share above it (as Market mood counts it). The desktop app
  charts it on the index's Breadth tab; the phone shows today's number.
- `holdings` are the 100 most valuable products on the latest day (the "Most valuable" tab).
  There are no included sets, reshuffles or unstable-card exclusions: every product is in.
- Checked 2026-12-03 on real data: the English whole market rose 180% from 2025-01-02 to
  2026-12-02, where products priced $2+ on 2025-01-02 rose 172-182% (geometric mean,
  median, total value). Adding up the daily moves tracks what products really did; no single
  day moved any market index more than 0.8%. Build time: about 60 s English, 20 s Japanese,
  peak memory about 4 GB.
- Later (todo): a graded market, and weighting by price x PriceCharting sales volume once a
  few months of volume exist (volume starts 2026-10-09).

## How Membership Is Computed

For each era index key:

1. Resolve included sets using one of:
- explicit `group_ids`
- `generation` via `build_generation_case(...)`
- `all_active_groups` (Pokemon Top 151)

Then remove every configured `exclude_group_ids` entry. These exclusions are the audited
boundary for preconstructed, reprint, catch-all, or otherwise misassigned groups. Prefer an
exact group override or exclusion over making the date heuristic broader.

2. For each date:
- rank cards by `marketPrice` descending
- keep the top rows for the index definition's `constituent_limit`
- compute aggregate market value for that day

3. Build index series:
- normalize first day to base level (typically 1000)
- track day-to-day constituent turnover
- if turnover exceeds 10%, trigger reconstitution and adjust divisor

4. Build latest-day holdings:
- top cards for that index limit (rank, set, image, number, rarity, subtype, price)

## Release Marker Toggle Rules

`release_markers_enabled` is returned by backend and used by frontend to show or hide the "Set Releases" toggle.

Current policy:
- Enabled: `sv100`, `mega100`
- Disabled: all older eras and `pokemon100`

## Adding a New Index

1. Add route in `api.py`:
- `/index-overview-<newkey>`

2. Add `INDEX_DEFINITIONS["<newkey>"]` in `index_config.py`:
- choose `group_ids` for strict set ranges, or `generation` for broad eras
- set `release_markers_enabled` appropriately

3. Add the route path, index key, and category ID to `indexRouteConfig` in
`index_overview_detail.html`. Titles, counts, methodology text, and data come from the API.

4. Update hub card:
- add/adjust link and status in `index_overview_hub.html`
- add the key to `INDEXES` in `desktop_home.html` so the desktop app lists it

5. Update the shared-template contract in `tests/test_secondary_pages.py`.

6. Validate:
- `python3 -m py_compile scripts/dashboards/api.py`
- rebuild English and/or Japanese index snapshots
- `python scripts/validate_index_overviews.py`
- `python tests/run_with_coverage.py`

## Known UX Behavior

- Chart defaults to `All` range and `Index Level`.
- Holdings are capped to each index definition's constituent limit; the all-English Pokemon index uses 151 while era-specific indexes generally use 100.
- Card title dedupe handles number formatting differences like `48/108` vs `048/108`.
