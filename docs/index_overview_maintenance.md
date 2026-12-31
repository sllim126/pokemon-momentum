# Index Overview Maintenance Guide

Last reviewed: 2026-12-31 (Lorcana indexes)

This document explains how the market indexes are built and shown, and how to add one.

## Architecture

The indexes are shown in both apps under Research → Market Stats → Indexes (desktop:
`desktop_home.html`, phone: `mobile_app.html`). Both read one data route:

- `/index-overview-data?index=<key>&category_id=<3|85|71>` (71 = Lorcana, admin-only)

The desktop app shows the level chart with set-release markers, the top cards, included
sets, reshuffles and a method summary; the phone shows the same in its own layout. The
list of indexes per market is `INDEXES` (eras), `MARKET_INDEXES` (markets) and
`GRADED_INDEXES` (admin-only) in `scripts/dashboards/app_common.js`, shared by both apps.
Market Stats → Indexes shows two groups: **Markets** first, then **Eras**.

The old standalone index pages (`/index-overview` and `/index-overview-<key>`) were deleted
on 2026-12-12; their addresses forward to Market Stats or to that index in the app
(`OLD_INDEX_PAGE` in `api.py`), so old links still work without a route per index.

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
docker-compose exec -T pokemon-momentum python scripts/indicators/build_index_overview_snapshot.py --category-id 71
```

The API also keeps each payload in memory for a while; restart the app to pick up new
snapshots immediately.

## Source Files

- Building and serving (/index-overview-data): `scripts/dashboards/market_indexes.py` (moved
  out of `api.py` 2026-12-12)
- Nightly snapshots: `scripts/indicators/build_index_overview_snapshot.py`
- Definitions and membership exclusions: `scripts/dashboards/index_config.py`
- Era-classification rules: `scripts/dashboards/query_support.py`
- Index lists shown by the apps: `scripts/dashboards/app_common.js`
- Snapshot validator: `scripts/validate_index_overviews.py`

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

Built by `_build_market_index_payload` in `market_indexes.py`, not the top-N method below:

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
- Later (todo): weighting by price x PriceCharting sales volume once a few months of volume
  exist (volume starts 2026-10-09).

## Graded market indexes (admin-only)

`GRADED_INDEX_DEFINITIONS` (`group: "graded"`, `internal: True`), built by
`_build_graded_index_payload` in `market_indexes.py` with the same equal-weighted chain:

- `graded_psa10`, `graded_9` (English) and `jp_graded_psa10`, `jp_graded_9` (Japanese): every
  PriceCharting card (`pc_id`) with that grade's price (`psa10`, or `grade9` = PriceCharting's
  graded 9 price) of $10 or more (`GRADED_INDEX_MIN_PRICE`). Japanese = set name starting
  "Pokemon Japanese". History from 2026-10-09 (the first PriceCharting download).
- Bad data guard: a card whose price stepped 3x or more up or down in one go in the last 365
  days is left out for its whole history (`GRADED_INDEX_JUMP_RATIO`). On 2026-12-03 that was
  1,840 of 35,017 English PSA 10 cards (Garchomp LV.X: $3,367 to $900,000); without the rule
  the English PSA 10 index read +17% over 8 weeks, with it +11.6%.
- Half of PriceCharting's graded prices didn't change at all in those 8 weeks (estimates for
  cards that rarely sell). They count, so they damp the index but don't push it either way.
- No holdings and no average price: PriceCharting prices on the site must link back to
  PriceCharting, and the index level is our own number. The Method tab credits and links
  PriceCharting and lists the left-out cards by name.
- Admin-only: `/index-overview-data` answers 404 to anyone but a signed-in admin (and marks
  the admin's answer `Cache-Control: private, no-store`); both apps list the "Graded (admin
  only)" group only after confirming an admin. To publish: remove `internal` from the
  definitions and check the PriceCharting link-back rule still holds for whatever is shown.
- If the PriceCharting plan ends, delete these snapshots with its other data
  (docs/operator_runbook.txt, PriceCharting).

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

1. Add `INDEX_DEFINITIONS["<newkey>"]` in `index_config.py`:
- choose `group_ids` for strict set ranges, or `generation` for broad eras
- set `release_markers_enabled` appropriately

2. Add the key to `INDEXES` (or `MARKET_INDEXES`) in `app_common.js`, so both apps list it.
Titles, counts, methodology text and data come from the API.

3. Validate:
- `python3 -m py_compile scripts/dashboards/market_indexes.py`
- rebuild English and/or Japanese index snapshots
- `python scripts/validate_index_overviews.py`
- `python tests/run_with_coverage.py`

## Known UX Behavior

- Holdings are capped to each index definition's constituent limit; the all-English Pokemon index uses 151 while era-specific indexes generally use 100.
- Card title dedupe handles number formatting differences like `48/108` vs `048/108`.

## Lorcana indexes (admin-only, since 2026-12-31)

`LORCANA_INDEX_DEFINITIONS` in `index_config.py` (category 71, all `internal: True`; the
`INTERNAL_CATEGORY_IDS` gate in `api.py` also answers 404 to anyone else asking for category
71). The nightly Lorcana pass builds them (`INDEX_CATEGORY_IDS` in `run_daily_update.py`), in
about 40 s. Both apps list them in Lorcana mode, where Market Stats shows only its Indexes tab;
the key prefix `lorcana` tells the apps to ask for category 71.

- **Years** (the era group, headed "Years" in Lorcana mode): `lorcana100` (top 100 cards across
  every set and promo) and `lorcana_2023` to `lorcana_2026` (`release_year`: the main sets,
  abbreviation a set number, whose `publishedOn` falls in that year; promo groups and
  Illumineer's Quest are left out). The same top-N method as the Pokemon eras, flip-flop rule
  included. A year index starts on its first set's release date: before that only presale
  listings have prices, and Lorcana 2025 climbed from 1,000 to about 3,000 on presale alone
  (first day: 4 cards, $22 in all). Into the Inkdark (set 15) is dated 2027 and joins a
  `lorcana_2027` index once one is added (config, `INDEXES.LOR` in `app_common.js`, the test).
- **Markets**: `lorcana_chase`, every Enchanted, Iconic and Epic card priced $2+, equal-weighted
  (`rarities`; owner, 2026-12-31: a top-100 chase index would repeat Lorcana 100, whose top 100
  were 79 Enchanted or Iconic), and `lorcana_sealed`, each set's booster box equal-weighted
  (`name_suffix: " Booster Box"`, which leaves out "Booster Box Case"; 15 boxes on 2026-12-29).
  Added-up box prices would be mostly Fabled's (about $800), and each new box would jump the line.
- Known weakness: the year indexes add up only $10k to $27k, so one odd TCGplayer price moves
  them 20-30% for a day or two (for example 2026-05-19 in Lorcana 2025), and Lorcana 100 has
  days of up to 27% from bad prices more than a year back (Captain Hook - Forceful Duelist
  Holofoil, $0.25 to $650 in December 2025), outside the flip-flop rule's 365-day window.
  Using the cleaned prices (odd-sale overrides) in the top-N method would help; see todo.
- Readings on 2026-12-29: Lorcana 100 3,995 (+300% since 2024-02-08), 2023 818, 2024 351,
  2025 3,555, 2026 3,182, Chase 411 (-59% since 2024-11-14: new chase cards fall after
  release), Sealed 1,044.
- To publish: remove `internal` from these definitions with the rest of Phase 3 (take 71 out
  of `INTERNAL_CATEGORY_IDS`).
