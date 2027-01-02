# Pokemon Momentum Project Status

Last reviewed: 2027-01-02 (monthly torrents from our own downloads; app list views counted; collect-only job: 35 card games)

This is the concise map of what exists, what is operational, and what was in progress
when development paused. Detailed implementation and operating instructions remain in
the other files under `docs/`: every server route is in `docs/api_routes.md`, and the job
schedule opens `docs/operator_runbook.txt`. Start with `AGENTS.md` and `docs/todo.txt`.

## Current state

- Production entry point: `https://market.poke6s.com/`
- Store: `https://poke6s.com/` is our own storefront, self-hosted on this server since
  2026-11-11 (Cloudflare DNS and Tunnel, free plan). Checkout live with Stripe since
  2026-11-13 (Utah sales tax through Stripe Tax). Hosting and recovery steps:
  runbook "poke6s.com hosting"
- Primary branch: `main`
- Market data: daily English and Japanese TCGCSV-backed updates, fetched per set. TCGCSV's
  daily archive was offline 2026-09-16 to 2026-10-31; it returned on 2026-11-01 and the
  nightly backfill (21:30 UTC) filled the gap, so `data/raw` holds every day from 2024-02-08
- TCGCSV catalogue: set and product lists for all ~94 games, crawled at up to 4,000 requests
  a day (12:00 UTC) into `data/tcgcsv_catalogue/`; games with no product lists (Marvel
  Comics) are skipped after 25 not-founds, and 404s aren't re-asked until due
- Archive torrents: 2024, 2025 and 2026 (TCGCSV's own archive files, complete to 2026-12-31)
  seed from the owner's qBittorrent and are shared in TCGCSV's Discord with CptSpaceToaster's
  approval. From January 2027 the monthly torrents (`tcgcsv-snapshots-<month>`) carry our own
  nightly downloads of 38 card games, packed one archive-style file per day (runbook "TCGCSV
  archive torrents")
- Nightly update (02:00 UTC) keeps market.poke6s.com up since 2026-11-19: it updates a copy
  of the price database and swaps it in with one rename; the site reopens the new file on its
  next request. Last night's file stays in `data/processed_prev/` (runbook "Nightly update:
  copy and swap")
- Store admin (LAN only, http://192.168.1.240:8011): Overview and Orders (mark shipped with
  tracking, resend emails, notes, address correction, packing and gift slip PDFs, refunds and
  returns); Shipping
  (Pirate Ship file out, tracking file back); Products (price, stock, visibility, details,
  photos, packed size, adding products, every change logged); Pricing (repricing with a preview);
  refunds and returns; monthly sales/Stripe/tax/TCGplayer reports; Supplier Pricing (pasted shop
  pages or screenshots), Supplier Profitability and Best buys (where to buy each box and where to
  sell it, fast sellers first; `docs/storefront_plan.md` Phase 3)
- Nightly pipeline memory: snapshot scripts cap DuckDB at 10 GB and 4 threads
  (`scripts/common/duckdb_settings.py`) after an out-of-memory kill on 2026-11-02
- Graded data: nightly PriceCharting snapshot, kept as our own history (Chinese cards too,
  in their own table since 2026-12-13, for research only)
- Monitoring: Grafana on this host (http://192.168.1.240:3000, since 2026-11-05) shows the
  website, jobs, data downloads, server, containers, todo list and bug reports; Prometheus
  collects it. Also the Proxmox cluster, the UniFi network, visitors per day for each site
  (counted by the apps themselves, no cookies; on the market also which app lists people open), and a Store dashboard for the new storefront's
  orders, sales and stock (live orders only by default), with poke6s.com's Google search numbers
  from Search Console (clicks, searches, pages indexed). The Proxmox, network and server
  dashboards sit in a separate "Home lab" folder, which also covers the backup server and its
  backups, the OpenMediaVault storage server and its ZFS pool (scrubs and disk errors), SMART
  disk health, internet uptime (this server's own probes), Plex (streams and libraries), a
  Synology NAS (SNMP) and the Valheim servers on Slowheim (read from that machine's own
  Prometheus and Loki). Runbook section "Monitoring"; files in
  `deploy/monitoring/`, `scripts/monitoring/`
- Alerts: the nightly update, other-games archive and catalogue crawl post summaries to
  Discord
- Other games: Magic, Yu-Gi-Oh and One Piece prices are archived nightly (collect only, since
  2026-10-12; no site yet) in `data/tcgcsv_archive/`, and since 2027-01-02 32 more card games
  (35 in all), after TCGCSV removed its all-games archive
- Lorcana research site (`docs/lorcana_market_plan.md`, internal first, research only):
  Phase 0 data foundation and Phase 1 admin-only desktop mode built 2026-11-14/15 (nightly
  Lorcana pass, history from 2024-02-08, card attributes and 3,369 Lorcast images); Phase 2's
  indexes (Lorcana 100, release years, Chase, Sealed) built 2026-12-31, admin-only
- Storage: DuckDB working database, partitioned Parquet history, and generated snapshots
- Frontend: static HTML/CSS/JavaScript pages served by FastAPI; a new single-page desktop
  app (`/` on desktop, `docs/desktop_app.md`) covers Buy, Discover, Research, Track and Learn;
  it and the phone app take their list definitions, shared help text and helpers from one
  file, `scripts/dashboards/app_common.js`
- Accounts: Google-backed lightweight tracking accounts with saved tags and views
- Commerce: the live store admin owns product intake/editing, pricing, supplier quotes and
  profitability; retired market-side Squarespace tools redirect to the appropriate admin page
- Own storefront (poke6s.com, live since 2026-11-11, checkout live since 2026-11-13): separate `storefront`
  container on port 8010, published through the Cloudflare Tunnel (container `cloudflared`),
  code from its own clone `~/poke6s-store`. Phase 1 (catalog, browse, SEO, redirects) since 2026-10-31.
  Phase 2 (cart and Stripe Checkout, test mode; orders in `store.db`) merged 2026-11-05; checkout
  stays off without `STRIPE_SECRET_KEY` and refuses live keys unless `STOREFRONT_ALLOW_LIVE=1`.
  Articles at `/articles`. Free Binder Art Maker at `/binder-art` (can fill just the pockets you
  pick), Collector Hub at `/collector-hub`, and Placeholder Library at `/placeholders` (moved
  from the market site 2026-11-20). Marketing emails to the email list (`orders_cli mailing`,
  with unsubscribe links) since 2026-11-14. Guide: `storefront/README.md`
- Collector resources: nightly-generated placeholder libraries, checklists, print pages, review
  queues and downloads, served through poke6s.com/placeholders
- Standalone binder planners: ATLA and KPDH are served by separate read-only nginx
  containers at `/atla/` and `/kpdh/`; collection state stays in each visitor's browser.
  KPDH includes owner-scanned fronts and backs for all eight known Series 1 promos; the
  portrait promo scans use measured perspective correction so complete card/sleeve edges
  remain visible in the detail viewer.

At the 2026-10-12 review, the health snapshot reported 39,285,648 English and 13,660,254
Japanese price rows, both with latest data dated 2026-10-11. The daily pipeline,
PriceCharting download and Squarespace price sync were running.

## Public page map

| Route | Purpose | Status |
| --- | --- | --- |
| `/` | Desktop: the desktop app (all five areas in one page). Phones: the mobile page | Live; desktop app since 2026-10-12 |
| `/dashboard` | Phones: the mobile page. Desktop: forwards to the desktop app | Live |
| `/dashboard-classic`, `/dashboard-dev` | The older research dashboard's desktop addresses | Retired 2026-10-16; forward like `/dashboard` |
| `/home-preview` | The desktop app's former preview address | Forwards to `/` on desktop |
| `/buy`, `/discover`, `/research`, `/track`, `/learn` | The header's area links | Forward to the matching app view (landing pages deleted 2026-12-12) |
| `/mobile` | The mobile app (`mobile_app.html`), also what phones get at `/` | Live since 2026-10-31 (steps 1.1-1.5 done) |
| `/mobile-classic`, `/mobile-rebuild` | Forward to `/mobile` | The old phone page and the mobile concept page were deleted on 2026-10-31 |
| `/m-next` | The mobile app's build-time address (plan in `docs/mobile_app_plan.md`) | Same page as `/mobile`; kept for links and review notes |
| `/dashboard-lab` | Former desktop prototype | Deleted 2026-11-20 (the desktop app replaced it); tag `backup/before-dashboard-lab-removal-2026-11-20` keeps a copy |
| `/set-explorer` | Set cost, concentration, and depth | Forwards to the app (desktop and phone) since 2026-12-02; see the app's Market Stats → Set values |
| `/budget-builder` | Budget-based recommendation builder | Forwards to the app (desktop and phone) since 2026-12-02; see the app's Budget Builder |
| `/sealed-deals` | Sealed price-per-pack/value screening | Forwards to the app (desktop and phone) since 2026-12-02; see the app's Sealed Deals |
| `/account-settings` | Google sign-in, synced lists, saved views, account deletion | Live; restyled 2026-10 |
| `/collector-hub` | Redirects to poke6s.com/collector-hub (moved to the store) | Live; moved 2026-11-20 |
| `/placeholders` | Redirects to poke6s.com/placeholders (moved to the store), as do the old `/collector-assets/...` and `/placeholder-downloads/...` file addresses | Live; moved 2026-11-20 |
| `/binder-art` | Redirects to poke6s.com/binder-art: the Binder Art Maker (free tool, one image cut into card-size pieces for a binder page) moved to the store | Live 2026-10-21; moved 2026-11-20 |
| `/index-overview` | Market-index hub | Live; covered by desktop app Market Stats → Indexes |
| `/index-overview-*` | English/Japanese and era index detail pages | Live; all routes use one configured detail template |
| `/atla/` | Static ATLA binder layout, collection tracking and browser-side valuation | Live; separate nginx container, unlisted/noindex |
| `/kpdh/` | Static Kayou KPop Demon Hunters master-binder planner | Live; separate nginx container, unlisted/noindex |

Current index detail routes are:

- `/index-overview-pokemon100`
- `/index-overview-sv100`
- `/index-overview-mega100`
- `/index-overview-wotc100`
- `/index-overview-neo100`
- `/index-overview-ecard100`
- `/index-overview-ex100`
- `/index-overview-dp100`
- `/index-overview-bw100`
- `/index-overview-xy100`
- `/index-overview-sm100`
- `/index-overview-swsh100`
- `/index-overview-jp-pokemon100`
- `/index-overview-jp-sv100`

## Protected operator pages

The following pages require a Google sign-in listed in `POKEMON_MOMENTUM_ADMIN_USERS`
(exact match; the old PIN sign-in is retired):

| Route | Purpose |
| --- | --- |
| `/admin` | Index of the admin tools |
| `/bug-reports` | Internal feedback and bug queue |
| `/supplier-pricing` | Forwards to the store admin's Supplier Pricing (moved 2026-11-22) |
| `/supplier-profitability` | Forwards to the store admin's Supplier Profitability (moved 2026-11-21) |

## Major completed work

- Daily English and Japanese ingestion and snapshot pipeline
- Desktop screening dashboard and mobile decision dashboard
- Server-side search, paged pickers, product/set history, and saved URL state
- Screeners for movers, pullbacks, breakouts, trend confirmation, early movement, set strength, and budget/value research
- Google sign-in, synced tracking tags and saved views. Public bug reports go to Discord; the
  signed-in owner has a private floating review-note tool on the `/m-next` preview.
- English/Japanese market index family
- Missing product pictures (2026-11-20): about 60 products have no TCGplayer picture; 53 show a
  stand-in (`scripts/dashboards/product_image_standins.csv`) and our own files in
  `images/products/` win over those (`scripts/utilities/apply_product_image_overrides.py`,
  run after the nightly product refresh)
- Squarespace price sync, inventory audit and singles listing workflow: deleted 2026-12-01 with
  the rest of the Squarespace scripts (git history keeps them); poke6s.com's own store replaced them
- Clean-up and code review (2026-11-05): the price database was compacted from 13.9 GB to
  8.0 GB after dropping the old pre-March tables, and 29 unused scripts were removed
  (`scripts/utilities/compact_duckdb.py` does future compactions; runbook "Compacting the price
  database"). Every file the site and the nightly run now has a header and documented
  functions; `scripts/dashboards/api.py`'s header maps its routes and data paths.
- Deploys (2026-12-14): the live market site runs from its own clone, `~/poke6s-market`
  (`main` only), put live with `deploy/update_market.sh` (rollback: `... <commit>`, log in
  `logs/market_deploys.log`); branches can be previewed on the LAN with
  `deploy/preview_branch.sh`. Data, logs and `.env` stay in /opt/pokemon-momentum. The store
  already worked this way (`~/poke6s-store`). Runbook: "Deploying the market site".
- api.py split (2026-12-12 to 2026-12-13, code review item 2): the web server's 7,311-line
  `api.py` became a setup file of about 850 lines plus route files by area (sign-in, feedback,
  catalog, screeners, budget builders, set/card/sealed data, indexes, insights) and
  `sealed_packs.py`. A move only: same routes, same answers. Which file holds which route:
  `docs/api_routes.md`.
- Set logos (2026-12-14): the apps show small WebP copies (`images/logos/small/`, made by
  `scripts/utilities/sync_set_logos.py`) instead of the full-size PNGs; a cold desktop Sets view
  went from 40.8 MB of logos to 1.2 MB. The originals stay for the Binder Art Maker.
- Collector Hub and generated placeholder/checklist workflow

- Odd sales taken out of the signals (2026-12-01): a nightly step finds days whose market price
  is a single junk sale (`scripts/common/odd_sales.py`) and the snapshots use the last good price
  for changes, lists, scores, the 6-Month Hold and price records. Card pages and charts still
  show TCGplayer's own price. Runbook "Odd sales (cleaned prices)".

Added 2026-10:

- Per-set TCGCSV download that follows TCGCSV's usage guidelines, replacing the retired archive
- Discord pass/fail alerts for the nightly update and the other host jobs
- PriceCharting graded prices with a nightly history (shown with a required link back)
- 6-Month Hold check (break-even after fees and shipping, trend, past track record)
- Shared site header and five area pages
- Desktop app with Buy (Sealed Deals with loose-pack comparison, card-art Budget Builder with
  Keep and New picks, Graded Budget Builder from PriceCharting),
  Discover, Track (saved lists with price targets), Research (Sets, Pokémon, Market Stats)
  and Learn (How it works), plus a legal footer
- Collector Hub, Placeholder Library and Account restyled on a shared desktop stylesheet
- Index snapshots now build after the parquet export, so indexes are no longer a day behind
- Market indexes (2026-12-03, desktop and phone): Market Stats → Indexes has two groups,
  Markets (whole market, singles, sealed: every product priced $2+, equal-weighted, from the
  cleaned prices, with a breadth line) and Eras (the top-N indexes, Top 151 first). English
  and Japanese each have their own three. Details: docs/index_overview_maintenance.md
- Graded market indexes (2026-12-03, admin-only, not public yet): PSA 10 and grade 9 markets
  for English and Japanese from PriceCharting's daily graded prices, same equal-weighted
  method, cards with a 3x price jump left out as bad data
- Market Stats additions (2026-11-06, desktop and phone): Market mood (0-100 breadth gauge
  with two years of history, nightly `<slug>_market_mood_snapshot`), Track record (each
  Discover list's daily top 25 scored after 7/14/30 days against the whole market) and
  Releases (upcoming and recent sets); on cards, a "See all grades" dropdown on the Graded tab and price records;
  collector nicknames in search
- The desktop app is the desktop home page at `/`; older desktop addresses forward to it
  (phones unchanged); the older research dashboard is retired on desktop (2026-10-16) and
  `dashboard.html` was deleted on 2026-10-31 once the mobile app covered its last views
- Card views answer in about 0.01-0.05 s: cached table checks, one shared DuckDB
  connection, a weekly long-history snapshot for "All" and the 6-Month Hold, browser caching
- Discover lists scale their activity thresholds to feed gaps
- Nightly collect-only archive of 35 other card games' prices (Magic, Yu-Gi-Oh, One Piece and more)
- Sign-in sessions expire and are stored hashed; public endpoints that cost money or
  rebuild data are admin-only or rate-limited
- Full card page in the desktop app (`&card=1`), release-date sorting for sets, 29 more
  set logos, rebuilt Collector Hub and Placeholder Library
- Sealed Deals pack counts corrected for cases, UPCs and Super-Premium Collections
- Nightly jobs wait for DNS after a reboot; runbook covers recovering from a power cut
- Pullbacks redefined (2026-10-17, trial week): cards 10%+ below their 90-day high for a week,
  well behind cards of a similar price and their own set, still up over the year; cards whose
  whole set is falling are listed as Whole-set Dips (`/set_dips`). Since 2026-10-29 cards under a
  year old skip the "up over the year" test (they had been left out entirely)
  and Japanese cards need 3 price changes in 30 days instead of 6
- Pullbacks relabelled a warning list (2026-12-05): a backtest found its cards kept falling
  more often than a random card; Budget Builder no longer gives them a bonus
- Whole-set Dips relabelled a look-only list (2026-12-07), "which sets are cooling off":
  its cards kept falling in a backtest; the list is grouped by set, biggest group first
- Graded tab (2026-10-29): "Ungraded" is the TCGplayer market price; PriceCharting's ungraded
  price moved to the note
- Discord #bug-reports messages are copied into the admin bug list every 15 minutes by the
  "Poke6s Control" bot (marked ✅); the admin bug page escapes report text
- Small Dips list (2026-10-21): strong cards (+15% over 90 days) pausing 3-12% below their high
- Weekly Discord posts (Fridays): buy picks, market snapshot, set of the week, card of the week
- Japanese Sealed Deals box sizes confirmed with the owner (specialty sets 10 packs, 151 / Black
  Bolt / White Flare / 30th Celebration / Dark Phantasma / Pokemon GO 20, 25th Anniversary 16)
- Sealed Deals reads the owner's checked pack counts and pack mixes from
  `scripts/dashboards/sealed_pack_overrides.csv` and prices collections by the packs inside
- TCGCSV's 2024 and 2025 daily price archives are shared as owner-seeded torrents with
  CptSpaceToaster's permission, and 2026 as a whole year. TCGCSV removed the archive on
  2026-12-31; from January 2027 the monthly torrents, built on the second day of the following
  month, hold our own nightly downloads instead (38 card games, same file format). See the
  operator runbook for the sharing and withdrawal rules.
- `data/sealed_pack_checklist.csv` lists every sealed product whose pack count is still a guess;
  `scripts/utilities/sealed_checklist_server.py` serves a one-item-at-a-time page (port 8099) to fill it in
- ATLA Binder planner at `/atla/`, isolated in a read-only nginx container on host port
  8090 and reached through the Caddy proxy on `192.168.1.30`
- ATLA follow-up: generated local-scan manifest avoids failed image probes, mixed-category
  ranges name both categories, missing foil quotes stay unpriced, Scryfall refreshes are
  daily and paced, collection JSON can be exported/imported, destructive page clears ask
  first, and Caddy compresses the public page with zstd/gzip
- KPDH Binder planner at `/kpdh/`, isolated in a read-only nginx container on host port
  8091 and reached through the same Caddy proxy. Energy and Classic Series 2 are live;
  the planner preserves Series 1 collection IDs, offers premium-first or base-first binder
  order, uses the confirmed continuous Series 2 CR numbering, and outlines the nine
  Energy CR cards in lime while physical-card confirmation is pending. All eight known
  Series 1 promos have physically verified two-digit codes and owner-supplied 600 DPI
  front/back scans; catalog v5 migrates their former provisional IDs without losing counts
- Confirmed and Consistent Movers show how many days each card has been in the list (sortable);
  Set values' top-hit card opens in the side pane; browser Back closes the full card page
- Binder planners on phones (2026-10-21/22): cards near the top, sideways page strip with a
  swipe hint; ATLA also offers 6x6, 4x4, 4x3 and 3x3 pages
- New mobile app preview at `/m-next` (2026-10-21/22; plan `docs/mobile_app_plan.md`): "Check a
  card" home screen and Deal Checker (asking price, To keep / To resell, verdict, "pay up to",
  spike/falling/few-sales warnings); `/hold_check` gained `net_at_market` and `profit_now`
- Desktop app on iPad-portrait widths (<1100 px): the list menu folds into a "☰ Lists" button
- How it works credits TCGCSV with a support link and drops the empty card column
- Placeholder Library sync (2026-10-23): `scripts/utilities/sync_placeholder_library.py`, daily
  04:30 UTC, adds new Mega-era sets and promos from the catalog and rebuilds the library;
  since 2026-11-20 a promo whose name gives no set is matched to the sealed product naming it

## What's next

The work list is `docs/todo.txt`: priorities, open decisions, parked mobile and admin
work, and known engineering follow-up all live there, so this file doesn't keep a second
copy. `AGENTS.md` explains how to keep it current. The responsive audit and the outstanding
real-browser checklist are in `docs/responsive_qa.md`.

## Repository artifact policy

The repository currently uses three artifact classes:

1. Hand-authored and reviewed source: application code, tests, documentation, configuration,
   source CSVs, overrides, and additions. These belong in normal source-review commits.
2. Published generated collector assets: `TCG Placeholders/output*/` and
   `TCG Placeholders/checklists_*/`. The store (poke6s.com/placeholders) serves these files directly, so
   they remain versioned until deployment builds them independently. They are marked as
   generated in `.gitattributes` and should be committed separately from builder changes.
3. Local runtime artifacts: `output/`, `data/raw/`, `data/extracted/`, `data/processed/`,
   `data/backups/`, `logs/`, and `.locks/`. These remain ignored and must not be committed.

Cached files under `images/cards/` are deployable binary assets used by Squarespace and
storefront workflows. Keep their commits separate from application logic when practical.

## Index audit status

The 2026-09-10 audit rebuilt and validated every configured snapshot against market data
dated 2026-09-09. Both global indexes contain exactly 151 holdings; every era index contains
exactly 100. The validator checks contiguous ranks, duplicate product/variant keys, included
set membership, excluded groups, metadata placeholders, summary counts, and freshness.

Generation indexes cover expansion cards and recognized special subsets. Known
preconstructed/reprint buckets—Trainer Kits, Battle Academy products, World Championship
Decks, Deck Exclusives, Jumbo Cards, and EX Battle Stadium—are explicitly excluded in the
central index configuration. Kalos Starter Set is explicitly assigned to XY rather than Black
& White. Japanese SV currently includes its named era starter decks and deck-build boxes;
generic Battle Academy, energy, and box-collection buckets remain visible for a future scope
decision rather than being silently removed.

Run `python scripts/validate_index_overviews.py` after rebuilding snapshots. Its generated
operator report is written to ignored runtime output at `output/index_overview_validation.md`.
