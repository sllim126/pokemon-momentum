# Site routes

Last reviewed: 2026-12-31 (Lorcana indexes)

Every route served by `scripts/dashboards/api.py` (FastAPI, port 8001 in the container,
public at market.poke6s.com), including the route files in `scripts/dashboards/` it registers
(split out of api.py 2026-12-12 to 2026-12-13):

- `api.py` itself: the pages, images, `/health`, `/categories`, the PSA lookup, `/list_counts`
  and the start-up jobs;
- `tracking_routes.py`: sign-in, accounts and saved lists (`/tracking/*`, `/account/*`);
- `feedback_routes.py`: bug reports and review notes;
- `catalog_routes.py`: search and catalog (`/search`, `/browse_species`, `/universe`, `/groups`,
  `/group_products`, `/product_picker`, `/store_link`, `POST /tracking/items/resolve`);
- `screener_routes.py`: the Discover lists (`/product_signals`, `/good_buys`, `/small_dips`,
  `/set_dips`, `/time_to_buy`, `/top_movers` and the five move lists);
- `budget_builders.py`: `/budget_builder`, `/graded_budget_builder`;
- `market_data_routes.py`: set, card and sealed data (`/group_signals`, `/group_series`,
  `/group_sparklines`, `/set_baskets`, `/sealed_deals`, `/series`, `/card_details`,
  `/hold_check`, `/graded_prices`, `/sparklines`);
- `market_indexes.py`: `/index-overview-data`;
- `insights_routes.py`: `/market_mood`, `/track_record`, `/releases`.

`tests/test_api_routes.py::test_every_route_is_in_the_route_reference`
fails when a route exists but is not in this file, so add a line here when you add a
route.

Access: **public** = anyone; **signed in** = a Google sign-in token (`pokemon-momentum-tracking-token`
or the `pm_tracking_token` cookie); **admin** = signed in with an address listed in
`POKEMON_MOMENTUM_ADMIN_USERS` (`require_admin_user`; 401/403 otherwise).

Unpublished games: any request with `?category_id=` in `INTERNAL_CATEGORY_IDS` (in `api.py`;
`71`, Lorcana, since 2026-11-14) answers 404 unless an admin is signed in, whatever the route.
The public routes below are public for Pokemon (3 and 85) only until a game is published.

## Pages

| Route | Page file | Access | What it is |
| --- | --- | --- | --- |
| `/` | `desktop_home.html` (desktop), `mobile_app.html` (phones/tablets) | public | Home. Desktop app guide: `docs/desktop_app.md` |
| `/dashboard`, `/dashboard-classic`, `/dashboard-dev` | `mobile_app.html` (phones) | public | Older research dashboard; desktop visitors are forwarded to `/` (see `docs/desktop_app.md`); phones get the mobile app (old Browse Set, Browse Pokémon and Set Strength links open its Sets and Pokémon views since 2026-10-31); nobody is served `dashboard.html` any more, and it is deleted in the mobile clean-up (1.6) |
| `/buy`, `/discover`, `/research`, `/track`, `/learn` | 302 to the app | public | Former area landing pages (deleted 2026-12-12): forwarded to Sealed Deals, Consistent Movers, Sets, All saved and How it works, phones too |
| `/home-preview` | | public | Former preview address of the desktop app; forwards to `/` |
| `/mobile` | `mobile_app.html` | public | The mobile app (switched on early by the owner, 2026-10-31; `docs/mobile_app_plan.md`) |
| `/mobile-classic`, `/mobile-rebuild` | 301 to `/mobile` | public | The old phone page and the old mobile concept page, deleted 2026-10-31 |
| `/dashboard-lab` | 301 to `/` | public | The old desktop layout prototype, deleted 2026-11-20 |
| `/m-next` | `mobile_app.html` | public | The mobile app's address while it was built; kept for links and review notes |
| `/collector-hub` | (redirect) | public | 301 to https://poke6s.com/collector-hub: Collector Hub moved to the store on 2026-11-20 |
| `/placeholders` | (redirect) | public | 301 to https://poke6s.com/placeholders: the Placeholder Library moved to the store on 2026-11-20 |
| `/binder-art` | (redirect) | public | 301 to https://poke6s.com/binder-art: the Binder Art Maker moved to the store on 2026-11-20 |
| `/set-explorer`, `/budget-builder`, `/sealed-deals` | 302 to the app | public | Former standalone pages (deleted 2026-12-12): forwarded to Set values, Budget Builder and Sealed Deals, phones too (`desktop_app_redirect`) |
| `/index-overview`, `/index-overview-<index>` | 302 to the app | public | Former market index pages (deleted 2026-12-12): forwarded to Market Stats or that index, phones too |
| `/account-settings` | `account_settings.html` | public (works when signed in) | Sign-in, saved lists, saved views |
| `/admin` | `admin_hub.html` | admin | Links to the admin tools below |
| `/bug-reports` | `bug_reports.html` | admin | Review queue: Discord bug reports, old mobile Feedback form entries and owner review notes from the phone and desktop apps |
| `/pricing-upload`, `/single-listings-upload` | none | anyone | Retired 2026-11-20 (D11): 301 to `/admin` |
| `/supplier-pricing` | none | admin | Moved 2026-11-22: 302 to the store admin's Supplier Pricing (same setting as below) |
| `/supplier-profitability` | none | admin | Moved 2026-11-21: 302 to the store admin's Supplier Profitability (`POKEMON_MOMENTUM_STORE_ADMIN_URL`, default http://192.168.1.240:8011) |
| `/eod-dashboard`, `/embed` (GET; `/embed` HEAD too) | none | public | Retired 2026-11-20 (owner): 301 to `/admin` |

## Shared files

| Route | Access | What it is |
| --- | --- | --- |
| `/site-shell.js` | public | Shared header and menu for every page (`site_shell.js`) |
| `/app-common.js` | public | List definitions, shared help text and helpers for the desktop and phone apps (`app_common.js`) |
| `/desktop-theme.css` | public | Shared look for desktop pages outside the app |
| `/images/{filename}` (GET and HEAD) | public | Files under `images/` (logos, set logos in `images/logos/<groupId>.png`, and the small copies the apps show in `images/logos/small/<groupId>.webp`) |
| `/set-logos.json` | public | Group IDs that have a set logo |
| `/collector-assets/{bucket}/{path}` | public | 301 to the same file at poke6s.com/placeholders/files/{bucket}/{path} (moved 2026-11-20; the manifests were removed) |
| `/placeholder-downloads/{asset_id}` | public | 301 to poke6s.com/placeholders/download/{asset_id} (same ids) |

## Market data (JSON, public)

`category_id` picks the market (3 = Pokémon English, 85 = Pokémon Japanese; see `/categories`).

| Route | Used by | What it returns |
| --- | --- | --- |
| `/health` | monitoring, every page | Latest data date and history source for a market |
| `/metrics` | Prometheus on the host (not public) | Request counts, errors and timings per route, and the price-data date, in Prometheus format. Answers only local requests without proxy headers; anything else gets 404. See `docs/operator_runbook.txt`, Monitoring |
| `/categories` | market pickers | The markets the site covers |
| `/search` | search boxes | Cards and sets matching a query (server-side search). Collector nicknames ("moonbreon") are searched as the card they mean (`scripts/common/card_nicknames.py`); `nickname` then holds the original text. Rows come from tables prepared in memory, rebuilt when the price database or catalogue CSVs change (`search_index.py`). No match: a typo search compares every similar name (`fuzzy`, `did_you_mean`) |
| `/product_picker` | pickers | One page of the catalogue |
| `/universe` | desktop app | The tradable card list for a market |
| `/groups` | pickers | Sets with active products |
| `/group_products` | Browse a Set | Every card in one set with prices and signals. `filters` narrows by rarity; for Lorcana (`category_id=71`) the menu is the Lorcana tiers and rarities (`lorcana_rarity.py`) and the answer adds `filter_labels` |
| `/browse_species` | Browse a Pokémon | Every print of one Pokémon |
| `/group_signals`, `/group_series` | Set Strength, set charts | Set-level signals and a set's price series (`since_release=true` starts at the set's release date) |
| `/group_sparklines` | Desktop Sets view, 90-day trend column | Every set's 90-day equal-weight index in one call (about 15 points each; sets released inside the window start at release); cached until the next night's prices |
| `/set_baskets` | Market Stats > Set values | What a set costs and where its value sits |
| `/series` | every chart | Price history for one product |
| `/card_details` | desktop card page | Everything the nightly snapshot knows about one printing, plus `records`: all-time high and low with dates and the 1/3/5-year change (`price_records`; weekly prices before the last two years) |
| `/graded_prices` | card page | PriceCharting graded prices (always shown with a PriceCharting link): ungraded, grades 7, 8, 9 and 9.5 (any grader), and PSA/BGS/CGC/SGC 10 |
| `/market_mood` | Market Stats > Market mood | A 0-100 breadth reading (share of singles $2+ above their 30-day average, rising over 7 days, at new 90-day highs vs lows), its band, a week and a month ago, and the daily history. From the nightly `<slug>_market_mood_snapshot`; without it, computed once in the background (`{"available": false, "computing": true}` meanwhile). Rules in `scripts/common/market_mood.py` |
| `/track_record` | Market Stats > Track record | How each Discover list's daily top 25 (and the Budget Builder's default picks) did after 7, 14 and 30 days, next to all singles $5+ over the same days, a by-price split (under / over $40) with after-fees results (13% of the sale), and the latest picks at least 7 days old (so each has a result). Picks are recorded when the site starts (`record_daily_picks`, tracking database `list_pick_history`); rules in `scripts/dashboards/pick_tracker.py` |
| `/releases` | Market Stats > Releases | Sets released in the last `days` (default 120) with card count, singles total, top card and average 7/30-day move; upcoming sets from TCGCSV (listed with a later date) and `scripts/common/upcoming_sets.json` (hand-kept, marked confirmed or reported) |
| `/hold_check` | 6-Month Hold | Whether buying today could sell at a profit after a horizon |
| `/sparklines?item=<productId>\|\|<printing>&item=...` | desktop lists, trend column | The last 90 days of prices for up to 50 products at once. A GET since 2026-12-17: as a POST about a third of the calls lost their body on the way and failed. The old POST `/sparkline_batch` was deleted 2026-12-19 |
| `/store_link` | card page | The Poke6s store listing for a product, when in stock |
| `/list_counts` | desktop menu | How many rows each list has (market lists for `product_kind`, Sets, Set values, Sealed Deals); computed once per 10 minutes |
| `/sealed_deals` | Sealed Deals | Sealed products with pack counts and price per pack |
| `/budget_builder` | Budget Builder | Cards that fit a budget, spread across sets; `exclude_keys` skips cards (owned or already shown), `keep_keys` keeps cards and fills the rest around them. Picks rotate daily: cards shown by default on the last 3 price dates lose points (`BUDGET_ROTATION_PENALTIES`; history in the tracking database's `budget_pick_history`); `rotated_out` counts them (`budget_builders.py`) |
| `/graded_budget_builder` | Graded Budget Builder | Graded slabs (PriceCharting PSA 10 / grade 9 / grade 8) that fit a budget; `grades` = `10`, `9-10` or `8-10`; keys are `productId||subType||grade`; every item carries its PriceCharting link (`pc_url`); rotates daily like `/budget_builder`, per card across grades (`budget_builders.py`) |
| `/top_movers`, `/breakouts`, `/sma30_holds`, `/confirmed_uptrends`, `/under_the_radar`, `/early_uptrends` | screener lists | One screener each: `{columns, rows}`. `/early_uptrends`, `/under_the_radar`, `/breakouts`, `/confirmed_uptrends` and `/sma30_holds` read the nightly screener snapshot's flags (rules: `scripts/common/move_lists.py`) and take only `limit`, `product_kind`, `category_id`. `/top_movers` lists 30-day gains of `min_gain_pct` (default 15) or more |
| `/good_buys`, `/small_dips`, `/set_dips` | Pullbacks, Small Dips, Whole-set Dips | Pullback screeners; rules in `query_support.build_pullback_sql` (Small Dips: `screener_routes.small_dips`, up 15-60% in 90 days, smoothest climb first from the screener snapshot's `move_climb_drawdown_pct`; Whole-set Dips is grouped by set, the set with the most cards first, in `api.pullback_rows`) |
| `/time_to_buy` | none (its page was deleted 2026-10-31) | Older Time to Buy screener, dropped from the desktop and mobile apps; the route remains for now |
| `/product_signals` | no page today | Raw nightly signal rows; kept for scripts and checks |
| `/index-overview-data` | Market Stats, index pages | Everything one market index page needs (`market_indexes.py`). Public; the rebuild option is admin-only, and so are the graded and Lorcana (`category_id=71`) indexes |
| `/api/psa/cert/{cert_number}` | card page | PSA cert details. Fresh cached results are public; a new lookup uses our PSA account and is admin-only |

## Sign-in and saved lists

In `scripts/dashboards/tracking_routes.py`, except `POST /tracking/items/resolve` (in
`catalog_routes.py`, because it reads the catalog). The sign-in and admin checks (`require_tracking_user`,
`require_admin_user`) and the `POKEMON_MOMENTUM_ADMIN_USERS` list live there too.

| Route | Access | What it does |
| --- | --- | --- |
| `GET /tracking/auth_config` | public | Google client settings for the sign-in button |
| `POST /tracking/google_session` | public | Exchange a Google sign-in for a site token; also sets the shared `poke6s_session` cookie for .poke6s.com (one Poke6s account, step 9b) |
| `GET /account/store` | public | The store's "Sign in" link: signed in here, sets the shared cookie and goes to poke6s.com/account; otherwise to `/account-settings` first, which comes back |
| `GET /account/sign-out` | public | The store's "Sign out" link: ends the shared session and clears the cookie, then back to poke6s.com |
| `GET /tracking/session`, `DELETE /tracking/session` | signed in | Who is signed in (and whether they're an admin); sign out (here and on poke6s.com) |
| `POST /tracking/session` | public | Retired username + PIN sign-in; always refuses |
| `GET/PUT /tracking/tags`, `POST /tracking/tags/merge` | signed in | Saved lists (Buy List, Watchlist, Favorites, Needs Review). Each tag needs `product_id` and `tag`; a bad one answers 400 and merge saves nothing |
| `GET/POST /tracking/views`, `DELETE /tracking/views/{view_id}` | signed in | Saved views |
| `POST /tracking/items/resolve` | public | Turn saved-list rows into display-ready items |
| `DELETE /tracking/account` | signed in | Delete the account and its saved data |

## Feedback

In `scripts/dashboards/feedback_routes.py`, with the `/bug-reports` admin page.

| Route | Access | What it does |
| --- | --- | --- |
| `POST /bug_reports` | public | Old mobile Feedback form (the new pages send people to Discord instead) |
| `GET /bug_reports` | admin | The review queue's rows |
| `POST /m-next/review-notes` | admin | The owner's floating review note on `/m-next` or the desktop app at `/` (`page_path` in the context; anything else is recorded as `/m-next`), with optional files |
| `GET /m-next/review-attachments/{stored_name}` | admin | Download a review-note attachment |

## Admin data

| Route | Access | What it does |
| --- | --- | --- |
| `/lorcana/images.json` | admin | `{ids: [...]}`: the productIds that have a Lorcana image, so the desktop app only asks for images that exist |
| `/lorcana/images/{product_id}.avif` | admin | Lorcana card image downloaded from Lorcast (`data/lorcana_images/large/`); 404 when there is none, so pages use TCGplayer's image. Admin-only while Lorcana is internal (`docs/lorcana_market_plan.md`) |
| `/lorcana/attributes.json` | admin | `{fields, cards: {productId: [film, inks, tier]}}` from `lorcana_card_attributes`; the apps filter Lorcana card lists by film and ink with it (`lorcana_routes.py`) |
| `/lorcana/rankings?by=film\|ink` | admin | Research → Films / Inks: one row per film or ink ranked by the Sets breadth score, with its top card. A two-ink card counts under each ink, plus "Dual-ink" and "No ink" rows (`lorcana_routes.py`) |
| `/lorcana/cards?by=film\|ink&name=` | admin | One film's or ink's cards (every printing, priciest first) with the same fields as `/group_products`, for the page a Films / Inks row opens (`lorcana_routes.py`) |
| `/lorcana/graded_prices?productId=&subTypeName=` | admin | PriceCharting graded prices for one Lorcana printing, the same answer as `/graded_prices`, from `pricecharting_lorcana_prices` (collected since 2026-12-26); private cache, unlike the public `/graded_prices`. Every price shown links back to PriceCharting (`lorcana_routes.py`) |
