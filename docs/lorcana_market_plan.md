# Lorcana Market Plan (working name "Lorcana6s")

Last reviewed: 2026-12-31 (Lorcana indexes built; PriceCharting Lorcana graded prices collected and on the card page; weekly Lorcast images)

A Disney Lorcana version of the Pokemon market research site: prices, movers, set and card
history, indexes and saved lists. **Research only.** No store, listings, buying or
reselling tools. Start with `AGENTS.md` and `docs/todo.txt`; the work items for this plan
are under "Lorcana Market" in the todo list.

## Decisions so far (owner, 2026-11-05)

- **Internal first.** It runs on the LAN only until the owner decides to publish, like the
  storefront did. A public address comes later: a subdomain such as `lorcana.poke6s.com`,
  or a game-neutral domain if the owner gets one. Code must not hard-code the host name.
- **Scope.** Whatever TCGplayer (through TCGCSV) carries, which in practice means English.
  No Squarespace, storefront, supplier or listing features. Graded prices: from PriceCharting
  since 2026-12-26 (see Data sources).
- **Lorcana rules** (rarity tiers, indexes, sealed pack counts): the owner asked for best
  judgement. Those choices are in "Lorcana-specific choices" below and can be changed.
- **Build approach** (agent's recommendation, not objected to): the same codebase handles
  more than one game, rather than a copy of the repo. The pipeline already keys
  everything off a TCGplayer category through `scripts/common/category_config.py` (3 =
  Pokemon English, 85 = Pokemon Japanese). Lorcana is category 71.

## What already exists

| Piece | Where | State |
| --- | --- | --- |
| Price history 2024-02-08 to 2026-11 | `data/raw/prices-*.ppmd.7z` (the TCGCSV daily archive holds every game; folder `<date>/71/`) | On disk, not loaded |
| Daily Lorcana prices since 2026-10-11 | `data/tcgcsv_archive/<date>/tcgcsv-<date>-71.tar.gz` (collect-only job) | Running nightly |
| Set and product lists | `data/tcgcsv_catalogue/71/` | 21 sets, ~4,000 products |
| Card images | TCGplayer `imageUrl` in the product lists, as the Pokemon pages use. Sharper images: downloaded from Lorcast and hosted by us (planned) | Free |

Lorcana sets with release dates come from the TCGCSV group list: The First Chapter
(2023-08-18) through Hyperia City (2026-10-16), Into the Inkdark (listed for 2027-02-05),
three Illumineer's Quest sets (Q1-Q3) and three promo groups (D23, Disney100, Promo Cards).

Fields TCGplayer gives for each card: Rarity, InkType (Amber, Amethyst, Emerald, Ruby,
Sapphire, Steel, or two inks joined by `;`), Property (the Disney film, for example
"Frozen"), CardType (Character, Action, Item, Location), Number, Cost Ink, Lore, Strength,
Willpower, Classification and PromoType. Printings (`subTypeName`) are Normal, Cold Foil
and, on a few cards, Holofoil.

## Data sources and their rules

Checked 2026-11-05. **None of the choices below adds a cost.**

| Source | Use | Rules that apply | Decision |
| --- | --- | --- | --- |
| TCGCSV (TCGplayer data) | Prices, products, images | Same etiquette as now: one fetch per file per day, at least 100 ms between requests (code uses 150 ms), stop on 403/429. The FAQ asks people not to build "self-serving" rent-seeking products and treats a free informational site as fine. Attribution isn't required; a thank-you link is appreciated. | **Use.** Lorcana adds about 21 set files a day. Add the TCGCSV thank-you link in the footer. |
| Lorcast (lorcast.com) | Card images, hosted by us; optional extras TCGplayer lacks (keywords, format legality) | Free, no key; asks for 50-100 ms between API requests and bans IPs that flood it. Images are served from `*.lorcast.io`, which those API limits don't cover. No rule against downloading was found (checked 2026-11-05). States it is not endorsed by Disney or Ravensburger and that it may not charge for Lorcana content. | **Use (owner, 2026-11-05).** Download each card image once and serve it from our own server; then only fetch images for new cards (look up the card list once per set, weekly at most). Keep requests 100 ms+ apart and stop on errors, as with TCGCSV. Images go in `data/lorcana_images/` (not committed). TCGplayer images are the fallback for cards Lorcast lacks. |
| Scrydex | Card images, prices | The API is paid only: Starter $29/month, Growth $99, Professional $399; no free plan. Its terms (§4) forbid redistributing or mirroring its content and automated or excessive requests without written authorization. | **Do not use for Lorcana** (cost, and downloading its images would be mirroring). Lorcast covers images. |
| PriceCharting | Graded prices | Same subscription, no extra cost. The owner said PriceCharting OK'd obtaining and using the Lorcana data (2026-12-26). | **Collected nightly since 2026-12-26** (`fetch_pricecharting.py --game lorcana`, table `pricecharting_lorcana_prices`), shown on the card page (admin-only, `/lorcana/graded_prices`) with a link back to PriceCharting on every price, as for Pokemon. |
| Ravensburger / Disney | Names, card art | Ravensburger's Community Code (in effect since 2023-05-10) has no fan-site section. It forbids "counterfeit or unauthorized Ravensburger names or products", tied to a Marketing Materials Policy that isn't public. Fan sites such as Lorcast and Lorcana Player use a disclaimer: not published, endorsed or approved by Disney or Ravensburger. | Don't use the Lorcana logo or Ravensburger branding. Put the disclaimer in the footer. Before going public, prefer a brand that doesn't start with the trademark (for example "<brand> — Lorcana prices" on a neutral domain) over "Lorcana6s". |

## Lorcana-specific choices (best judgement; change freely)

**Rarity tiers** used by screeners, filters and indexes:

| Tier | Rarities | Pokemon equivalent |
| --- | --- | --- |
| Chase | Enchanted, Iconic, Epic | Special illustration / hyper rares |
| High | Legendary, Super Rare | Ultra rares |
| Base | Rare, Uncommon, Common | Bulk and near-bulk |
| Promo | Promo (split by PromoType where it matters) | Promos |
| Quest | Quest (Illumineer's Quest cards) | None; shown separately |

Each printing (Normal, Cold Foil, Holofoil) is its own tracked item, as Pokemon reverse
holos are. The Cold Foil printing is often worth much more than the Normal one.

**Research views** replace Pokemon species with:

- Set: same as now.
- Franchise (the `Property` field): "all Frozen cards", like "all Charizard cards".
- Ink colour: six inks plus dual-ink cards.

**Indexes** use the same method as the Pokemon indexes, including leaving out cards whose
price flip-flops:

- **Lorcana 100:** the 100 most valuable English singles.
- **Lorcana Chase:** Enchanted, Iconic and Epic cards only.
- **Lorcana Sealed:** booster boxes, one per set.
- Lorcana has no eras like Pokemon's, so for now indexes go by release year (2023, 2024,
  2025, 2026) rather than era.

**Sealed pack counts**, for price-per-pack. TCGplayer descriptions for Lorcana sealed
products are empty, so these come from general product knowledge. **Each must be checked
against the product page before Sealed Deals goes live for Lorcana**, and kept in a
checklist like `data/sealed_pack_checklist.csv`:

| Product | Packs (to verify) |
| --- | --- |
| Booster Pack / Sleeved Booster Pack | 1 (12 cards) |
| Booster Box | 24 |
| Booster Box Case | 4 boxes = 96 |
| Illumineer's Trove | 8 |
| Starter Deck | 2 (plus a 60-card deck) |
| Sleeved Booster Pack Art Bundle [Set of 3] | 3 |
| Gift Box / Gift Set, Curator's Collection, Wonder/Portfolio Bundle, collector sets | Unknown; leave out until checked |
| Cases of anything (Trove Case, Gift Box Case, Starter Deck Display) | Count the units in the case |

## Phases

**Phase 0: data foundation (no pages). Built 2026-11-14.**
1. Category 71 in `category_config.py` (slug `lorcana`, label "Lorcana").
2. History: `scripts/extract/extract_category_from_archives.py` fills Lorcana into
   `data/extracted/` from the `data/raw` 7z archives and the collect-only tarballs. Done for
   every stored day (2024-02-08 on; 2026-09-07 and 09-08 have empty archive files, the same
   gap Pokemon has). The loader is the Pokemon one (`build_pokemon_prices_all_days.py`).
3. Images: `scripts/download/fetch_lorcast_images.py` saved 3,369 images (208 MB) to
   `data/lorcana_images/large/<productId>.avif`. Lorcast's `tcgplayer_id` matched our
   productId for every one of them, so no matching by set and number was needed. TCGplayer
   lists about 3,800 Lorcana cards; the rest use TCGplayer's image.
4. Nightly: Lorcana is a last pass of the nightly update (`EXTRA_CATEGORY_IDS`), with the index
   step skipped (`INDEX_CATEGORY_IDS`) until its indexes were built on 2026-12-31. The collect-only job no longer fetches 71. Tested on a
   copy of the database: the first run loaded 1,007 days (3.8 million rows) in 4.5 minutes,
   all snapshots built, and Pokemon's rows were unchanged.
5. Rarity tiers: `scripts/common/lorcana_rarity.py` (Python and SQL). Nothing in the pipeline
   uses rarity names, so the website (Phase 1) is the first user.
6. Discord: Lorcana gets its own freshness line in the nightly summary.

Also fixed on the way: the shared product rules called 15 Lorcana cards "sealed", because the
"tin" pattern matched "Tinker Bell" and "Tiny". It now matches the whole word only; Pokemon
results are unchanged.

**Going live:** the nightly job runs the code in `/opt/pokemon-momentum`, so Lorcana starts
the first night after this work is merged and that folder is on `main`. That night runs
about 4 minutes longer while the history loads.

**Phase 1: internal research site (LAN only).** Data side built 2026-11-14:
`lorcana_card_attributes` (film, ink, card type, promo type, stats, rarity tier; nightly, from
the product lists the metadata step already fetches) and the admin-only image route
`/lorcana/images/<productId>.avif`. "Internal" is done with the admin sign-in, since every route
on the app is reachable at market.poke6s.com. A gate in `api.py` (`INTERNAL_CATEGORY_IDS`)
also answers 404 to any `?category_id=71` request from someone who isn't a signed-in admin, so
the public market-data routes don't show Lorcana either. Publishing (Phase 3) means taking 71
out of that set.

Pages built 2026-11-14 (owner chose an admin-only switch over a separate page): the desktop
app has a third market button, "Lorcana", for a signed-in admin. It reuses Discover (all the
mover and dip lists), Research → Sets, the card page (chart, 6-Month Hold, Targets, Stats) and
the saved lists, with our Lorcast images. Left out for Lorcana: Sealed Deals, budget builders,
the Pokemon search and Market Stats (the Graded tab too until 2026-12-26; Market Stats → Indexes
since 2026-12-31). Details: `docs/desktop_app.md`, "Rules
worth knowing".

Finished 2026-12-14 (owner's choices that day): Research → Films and Inks, ranked like Sets
(`/lorcana/rankings`; a row opens its cards from `/lorcana/cards`); a two-ink card counts under
each of its inks and under a "Dual-ink" row, and cards without an ink are under "No ink"; Film
and Ink menus on every Lorcana card list (`/lorcana/attributes.json`, filtered in the browser);
a set's rarity menu lists the tiers below, then each rarity the set has; the phone app has the
same admin-only Lorcana mode, with search and the Deal Checker working as for Pokemon; and Learn
shows a Lorcana guide in Lorcana mode (`lorcanaGuide()` in `app_common.js`). All three routes are
admin-only (`scripts/dashboards/lorcana_routes.py`).
- The game is chosen by host name, or by a `game` setting for LAN testing, rather than
  separate copies of each page. Pokemon stays the default, and `market.poke6s.com` must
  stay exactly as it is.
- Discover (movers, pullbacks, breakouts), Research (sets, franchises, inks), the card
  page with price history, and Track (saved lists, using the same Google accounts).
- The desktop app first (check at 1920×1080 and 1366×768), then the mobile app.
- Footer: TCGplayer and TCGCSV credit, plus the "not endorsed by Disney or Ravensburger"
  disclaimer.

**Phase 2: indexes and sealed.**
- Lorcana 100, Chase and Sealed indexes: built 2026-12-31 (admin-only, Research → Market Stats in
  Lorcana mode on both apps). Lorcana 100 and one index per release year (2023 to 2026, main sets
  only, starting on the year's first release date) use the Pokemon era method; Chase (every
  Enchanted, Iconic and Epic card, owner's choice) and Sealed (each set's booster box) are
  equal-weighted like the Pokemon market indexes. Details and the first readings:
  `docs/index_overview_maintenance.md`, "Lorcana indexes".
- Sealed Deals (price-per-pack research only, no buy links) once the pack counts are checked.

**Phase 3: going public (owner decision).**
- Choose the domain and brand, the DNS and proxy route, and whether to add Lorcana to the
  Discord alerts and the Learn pages.

**Out of scope:** storefront, Squarespace, supplier pricing, listings, the budget builders
(they recommend purchases), and Japanese or other languages. (Graded prices were out of scope
until 2026-12-26; they are now collected, see Data sources.)

## Open questions for the owner

- The brand and domain at Phase 3: subdomain of poke6s.com, or a game-neutral domain.
- Whether to ask Ravensburger directly before going public (their Organized Play contact
  is LorcanaOP@ravensburger.com).
