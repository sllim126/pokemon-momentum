# TCG Placeholders Workflow Guide

This guide explains why the placeholder workflow exists, what each major file is
supposed to do, what outputs it produces, and how the main app exposes the
results.

## Why This Exists

The main Pokemon Momentum dashboard is a market research tool. The TCG
placeholder workflow is different: it is a collector utility for creating
printable binder placeholders and hostable checklist pages.

This workflow exists so the project can:

- generate printable placeholder cards for missing binder slots
- publish static checklist pages without requiring a database-backed feature
- keep collector reference tools available inside the same website shell
- preserve a workflow that can still run even before the full app environment is
  available

In short, this is here because it solves a real collector problem now and can be
published immediately as static assets.

## High-Level Architecture

The placeholder subsystem has four layers:

1. Hand-edited source data
2. Builder scripts
3. Generated static outputs
4. Website exposure through FastAPI

### 1. Hand-edited source data

Primary editable files:

- `TCG Placeholders/placeholders.csv`
  - Scarlet & Violet source of truth
- `TCG Placeholders/mega_placeholders.csv`
  - Mega-era source used for carryover and Mega checklist builds
- `TCG Placeholders/prize_pack_series7.csv`
  - Prize Pack Series 7 source rows
- `TCG Placeholders/prize_pack_series8.csv` and `prize_pack_series9.csv`
  - Prize Pack Series 8 and 9 source rows (Series 9 from the official PDF, 2026-11-20; foil or standard in Notes)
- `TCG Placeholders/prize_pack_series10.csv`
  - Prize Pack Series 10 source rows (from the official list, 2026-12-30; all Mega-era cards; foil or
    standard in Notes). The list misprints five numbers (Crobat, Decidueye ex, Delphox, the four Deoxys,
    Dhelmise); the CSV uses the TCGplayer catalog numbers and Notes say what the list printed.

Historical reference:

- `TCG Placeholders/Placeholders.xlsx`
  - legacy workbook input, useful as reference or fallback import source

Correction files:

- `TCG Placeholders/data/checklist_overrides.csv`
  - moves, recategorizes, or excludes already-generated checklist rows
- `TCG Placeholders/data/checklist_additions.csv`
  - adds rows not present in the source data yet
- `TCG Placeholders/data/checklist_mega_overrides.csv`
  - Mega checklist overrides
- `TCG Placeholders/data/checklist_mega_additions.csv`
  - Mega checklist additions

Reference catalog:

- `TCG Placeholders/data/set_release_dates.csv`
  - maps set codes to set names, release dates, and notes

## 2. Builder Scripts

### `TCG Placeholders/tools/build_placeholders.py`

Purpose:

- read CSV or XLSX source rows
- normalize dates and row structure
- validate basic data quality
- collapse duplicates for printable output
- emit static print-ready assets

Expected outputs:

- normalized CSV for review
- JSON export for future tooling
- printable HTML sheets
- grouped print dashboards by release block and card set code
- validation report

Why it is here:

- the placeholder builder is the foundation for printable binder cards
- it intentionally uses only the Python standard library so it can run in a
  bare environment

### `TCG Placeholders/tools/build_checklists.py`

Purpose:

- turn placeholder rows into hostable checklist pages
- group cards into the set page where collectors expect to track them
- apply overrides and manual additions without editing generated files
- emit set-level CSV downloads and review queues

Expected outputs:

- per-set HTML checklist pages
- per-set CSV downloads
- one combined era CSV
- a review queue for auditing and corrections
- a browser-based static review page

Why it is here:

- it converts placeholder data into a more collector-friendly “track what I own”
  format
- it keeps the published site static, portable, and easy to host

## 3. Generated Output Folders

**Not in git (since 2027-01-01).** `checklists_sv/`, `checklists_mega/`, `output_combined/`,
`output_mega/`, `auto_mega_promos.csv` and the generated title cards (`title_cards/*_grandmaster_title_cards.pdf`,
`title_cards/checklists/`, `title_cards/csv/`) are git-ignored. The nightly sync rebuilds them in
`/opt/pokemon-momentum/TCG Placeholders`, and the store, the market and the branch preview all mount
that folder, so nothing is published by committing. A fresh clone has none of them until the sync
(or the commands in `TCG Placeholders/docs/publishing.md`) runs. One catch: checking out an older
branch in /opt that still tracks these files, then coming back to main, deletes them from disk; run
the sync again afterwards. The older `output/`, `output_swsh/`, `output_prize_pack_series7/8/` and
`output_xlsx_check/` folders are one-off builds the sync doesn't touch, so they stay tracked.

(`TCG Placeholders/title_cards/` isn't written by the nightly sync. It holds the owner's
hand-made Journey Together promo title cards and, since 2026-11-25, the "grandmaster" title
cards and printable checklists from `tools/build_title_cards.py` (rebuilt nightly by the sync
below when the font is present, and by hand after changing it): one card-sized label for every printing in
a set (main set, reverse holos, Poké Ball and Master Ball patterns, then every promo and stamp
from the checklist CSVs, plus hand-written rows in `title_cards/title_card_extras.csv`), in the
owner's Publisher layout (3 x 3 on Letter, Agency FB Bold 24 pt). Output:
`title_cards/<set>_grandmaster_title_cards.pdf`, the printable tick-box checklist
`title_cards/checklists/<set>_checklist.pdf` (`tools/checklist_pdf.py`: every main-set card with a
box per version, then the promos with where each came from; `checklists/index.json` tells
`build_checklists.py` which set pages get a "Printable checklist (PDF)" button), and
`title_cards/csv/<set>.csv` (every card's text, for checking). Agency FB is a Microsoft font, so it isn't in the repo: the owner's
`AGENCYB.TTF` goes in `TCG Placeholders/fonts/` (git-ignored). Run in the market container:
`python "TCG Placeholders/tools/build_title_cards.py" --era sv` (or `--set JTG`, `--era mega`).
The Mega era includes 30th Celebration (with its reprinted Classic Collection at the end) and
MEP, the era's Black Star promos, which the Mega checklists keep as their own list.
Card lists come from the TCGCSV catalogue and the newest price file, so rerun after new cards
are added to a set's checklist. In `title_card_extras.csv`, "|" separates lines, an empty part
is a blank line and a part starting with "^" prints as a small 14 pt heading. The store lists
each set's PDFs in the Placeholder Library through `MEGA_SETS` and `SV_SETS` in
`storefront/app/placeholder_library.py`; add a set there when its PDF is first built.)

### Print outputs

- `TCG Placeholders/output/`
  - Scarlet & Violet print hub
- `TCG Placeholders/output_mega/`
  - Mega print hub
- `TCG Placeholders/output_prize_pack_series7/`
  - Prize Pack Series 7 print hub
- `TCG Placeholders/output_prize_pack_series8/`
  - Prize Pack Series 8 print hub
- `TCG Placeholders/output_combined/`
  - combined print hub across multiple sources

Typical contents:

- `index.html`
- `placeholders.normalized.csv`
- `placeholders.printable_unique.csv`
- `placeholders.json`
- `placeholders_print.html`
- `validation_report.md`
- grouped HTML pages under `by_release_block/` and `by_card_code/`

### Checklist outputs

- `TCG Placeholders/checklists_sv/`
  - Scarlet & Violet checklist site
- `TCG Placeholders/checklists_mega/`
  - Mega checklist site

Typical contents:

- `index.html`
- `by_set/*.html`
- `csv/*.csv`
- one era-wide combined CSV
- `review.html`
- `review_queue.csv`

## 4. How The Website Exposes It

The website does not rebuild placeholder data on request. Instead, it serves
the already-generated files. Since 2026-11-20 that's the store (poke6s.com), not the
market: the store container mounts this folder read-only, so the nightly rebuild shows on
the site with no deploy.

Relevant app files:

- `storefront/app/placeholder_library.py` (the library page and the file serving; the
  whitelists `BUCKETS` and `DOWNLOADS`)
- `storefront/app/collector_hub.py` (the Collector Hub's tiles)

### Routes

- `/collector-hub`: the guided page
- `/placeholders`: every page and file, by who it's for, with the last rebuild date
- `/placeholders/files/{bucket}/{path}`: the generated pages and their CSVs
- `/placeholders/download/{id}`: the downloads, as attachments

The market's old `/collector-hub`, `/placeholders`, `/collector-assets/{bucket}/{path}` and
`/placeholder-downloads/{id}` addresses 301 to these, with the same bucket names and ids.
The generated pages carry inline scripts (checklist ticks); the store serves each one with a
CSP that allows exactly those scripts by hash. Keep new pages free of inline `on...=`
handlers and outside scripts, which that CSP would block.

Expected behavior:

- only whitelisted folders/files are published
- routes should return static HTML, CSV, JSON, or Markdown files
- file-serving helpers should block path traversal and unknown asset IDs

Why it is wired this way:

- it keeps publishing simple
- it avoids database work for static collector tools
- it makes the imported side project usable immediately in the main site

## Automatic sync with the catalog (since 2026-10-23)

`scripts/utilities/sync_placeholder_library.py` runs every day at 04:30 UTC (adam's crontab,
log `logs/placeholder_sync.log`) inside the site container. It compares the TCGplayer catalog
with the hand-edited Mega-era files and:

- appends new Mega-era sets to `data/set_release_dates.csv` (code and release date);
- writes every catalog promo missing from `mega_placeholders.csv` to
  `TCG Placeholders/auto_mega_promos.csv` (generated; don't edit it). The release set and
  variant come from the catalog name ("(30th Celebration)", "(Pitch Black Stamped)",
  "[Staff]", "(Pokemon Center Exclusive)"). When the name doesn't say, a sealed product of
  the era's sets that names the card in brackets gives the set and the product (since
  2026-11-20: "Delta Reign 3 Pack Blister [Seel]" for MEP116 Seel). Only when neither says
  is the set guessed from the neighbouring promo numbers, and the row's note says so.
  Product reads "Not confirmed yet" without a product match; Product Type always reads
  "Needs review" until someone checks;
- rebuilds the Mega checklists and the Mega and combined print hubs with those rows included;
- posts to the owner's Discord channel when it found something new.

**Confirming a promo:** copy its row from `auto_mega_promos.csv` into `mega_placeholders.csv`
with the real Product and Product Type. The next run drops it from the generated file.
Still by hand: Prize Pack series (their lists come as PDFs), Scarlet & Violet, and corrections
in `data/checklist_mega_overrides.csv`. Run it yourself with `--dry-run` to see what it would do.

## Expected Operator Flow

When source data changes:

1. Edit the relevant CSV source.
2. Run the placeholder builder for the desired output set.
3. Review the validation report.
4. Run the checklist builder if checklist pages are affected.
5. Review the review queue and compare reports.
6. Nothing to commit for the outputs: they're git-ignored, and the store serves the rebuilt
   files straight from the folder. Commit only the source CSVs you changed.

## Expected Developer Questions

### “Where should a human edit data?”

Edit the source CSVs and the override/addition CSVs. Do not hand-edit generated
HTML, JSON, or generated CSV outputs.

### “What is safe to regenerate?”

All `output*` and `checklists_*` folders are build artifacts from the current
workflow. They can be regenerated from source plus override/addition files.

### “Why are there both print hubs and checklist hubs?”

They solve adjacent but different use cases:

- print hubs answer “what placeholder cards do I need to print?”
- checklist hubs answer “which cards do I already own or still need?”

### “Why is this in the same repo as the market app?”

Because it shares the same audience, can be published under the same site, and
already has enough value to justify being available before a larger collector
system is built.

## Current Risks / Maintenance Notes

- imported folder hygiene still needs cleanup:
  - nested `.git`
  - nested `.agents`
  - `tools/__pycache__`
- generated outputs are git-ignored (2027-01-01); only sources are committed
- checklist quality still depends on review queue follow-up and manual overrides
- release-block and set-code grouping rules should be treated as product
  decisions, not just implementation details

## Practical Rule Of Thumb

If someone needs to “decode” this subsystem quickly:

- source CSVs explain the input
- build scripts explain the transformation rules
- generated folders show the expected output shape
- `storefront/app/placeholder_library.py` explains how the public website publishes it

That is the intended mental model for maintaining this part of the project.
