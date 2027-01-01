"""Run the nightly update for one market (category 3 = English, 85 = Japanese, 71 = Lorcana).

The host script scripts/pipeline/run_daily_update_host.sh calls this inside the
container, once per category. Steps run in order and the run stops at the first
failure, except the soft steps in METADATA_FALLBACK_STEPS, which only warn:

    download today's TCGCSV prices -> load them into DuckDB -> refresh set and
    product names (Lorcana: plus its card attributes) -> find odd sales -> rebuild health, signal,
    screener, sparkline, series and market mood snapshots ->
    PriceCharting graded prices (English pass: the Pokemon file; Lorcana pass: the Lorcana
    file) -> export parquet history ->
    build index snapshots (they read the parquet history, so they go last; only for the
    categories in INDEX_CATEGORY_IDS)

`--dry-run` prints the commands without running them.
"""

import argparse
import shlex
import subprocess
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.common.category_config import get_category_config


ROOT = Path("/app")
# Steps allowed to fail without stopping the run; their failure is reported as a warning.
METADATA_FALLBACK_STEPS = {
    "Refresh group metadata",
    "Refresh product metadata",
    # Graded prices are supplementary; a PriceCharting outage must not stop the price update.
    "Download PriceCharting graded prices",
    "Download PriceCharting Lorcana graded prices",
    # Lorcana's film/ink/type table only feeds filters; stale is better than no prices.
    "Build Lorcana card attributes",
}
# Same, for steps whose names carry the market's label ("Build Pokemon market mood snapshot").
# The mood gauge is supplementary, and the website can compute it itself if the table is stale.
# If finding odd sales fails, the snapshots use yesterday's overrides table (or raw prices
# without one), which is better than no update.
SOFT_STEP_SUFFIXES = ("market mood snapshot", "odd sales")
# Categories that have market indexes (index_keys_for_category in scripts/dashboards/index_config.py).
# The index step exits 1 for a category with none, so it is left out for the others. Lorcana
# (71) has had its indexes since 2026-12-31 (docs/lorcana_market_plan.md, Phase 2).
INDEX_CATEGORY_IDS = {3, 85, 71}


def parse_args() -> argparse.Namespace:
    """Parse the CLI options that shape one pipeline run.

    Expected result:
    - identifies which category to process
    - determines which stages are skipped or forced
    - controls whether the run is a cheap incremental pass or a broader rebuild
    """
    parser = argparse.ArgumentParser(
        description="Run the Pokemon Momentum daily update pipeline."
    )
    parser.add_argument(
        "--limit-days",
        type=int,
        default=0,
        help="Only load up to N missing days into DuckDB.",
    )
    parser.add_argument(
        "--category-id",
        type=int,
        default=3,
        help="Category ID to process. Default: 3 (Pokemon).",
    )
    parser.add_argument(
        "--latest-first",
        action="store_true",
        help="Load newest missing days first when building the DuckDB price table.",
    )
    parser.add_argument(
        "--refresh-csv",
        action="store_true",
        help="Also rebuild the category price CSV during the price-load step.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Worker count for the DuckDB price-load step. Keep this modest for daily incremental runs.",
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="Skip downloading/extracting new archives.",
    )
    parser.add_argument(
        "--skip-parquet",
        action="store_true",
        help="Skip parquet export.",
    )
    parser.add_argument(
        "--skip-metadata",
        action="store_true",
        help="Skip group/product metadata refresh and joined-name export.",
    )
    parser.add_argument(
        "--full-metadata-refresh",
        action="store_true",
        help="Force a full product metadata refresh instead of incremental metadata fetches.",
    )
    parser.add_argument(
        "--skip-analytics",
        action="store_true",
        help="Skip product/group indicator snapshot steps.",
    )
    parser.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Keep going after a failed step instead of stopping immediately.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the pipeline commands without running them.",
    )
    return parser.parse_args()


def build_price_load_command(args: argparse.Namespace) -> list[str]:
    """Build the history-load command for the selected category.

    Expected result:
    - returns a command that loads any missing daily price rows into pokemon_prices
    - optionally refreshes the category CSV for manual inspection or legacy compatibility
    """
    cmd = ["python", "scripts/extract/build_pokemon_prices_all_days.py"]
    cmd.extend(["--category-id", str(args.category_id)])
    cmd.extend(["--workers", str(max(1, args.workers))])
    if args.refresh_csv:
        cmd.append("--refresh-csv")
    if args.limit_days > 0:
        cmd.extend(["--limit-days", str(args.limit_days)])
    if args.latest_first:
        cmd.append("--latest-first")
    return cmd


def build_steps(args: argparse.Namespace) -> list[tuple[str, list[str]]]:
    """Assemble the ordered pipeline stages for this run.

    Expected result:
    - each tuple describes one stage and the command that should produce its artifacts
    - later stages assume earlier stages completed successfully
    """
    steps: list[tuple[str, list[str]]] = []
    category = get_category_config(args.category_id)

    if not args.skip_download:
        # Expected result: today's TCGCSV prices land in the extracted layout for this category.
        # (Per set, not the daily archive file, which TCGCSV removed on 2026-12-31. data/raw
        # holds every archive file to that day; backfill_tcgcsv_archive.py fetched them.)
        steps.append(
            (
                "Download latest TCGCSV prices",
                ["python", "scripts/download/fetch_tcgcsv_prices.py", "--category-id", str(args.category_id)],
            )
        )

    # Expected result: pokemon_prices contains all missing dates for the selected category.
    steps.append(("Load new price data into DuckDB", build_price_load_command(args)))

    if not args.skip_metadata:
        product_refresh_cmd = [
            "python",
            "scripts/utilities/export_products_for_my_groups.py",
            "--category-id",
            str(args.category_id),
        ]
        if args.full_metadata_refresh:
            product_refresh_cmd.append("--full-refresh")
        steps.extend(
            [
                # Expected result: category-specific set/group metadata exists in DuckDB and CSV form.
                (
                    "Refresh group metadata",
                    ["python", "scripts/utilities/export_pokemon_groups.py", "--category-id", str(args.category_id)],
                ),
                # Expected result: category-specific product metadata exists in DuckDB and CSV form.
                ("Refresh product metadata", product_refresh_cmd),
                # Expected result: a joined price/name export is available for inspection and downstream use.
                # (Lorcana's card attributes step is inserted after this list, below.)
                (
                    "Rebuild joined price/name export",
                    ["python", "scripts/utilities/join_prices_to_names.py", "--category-id", str(args.category_id)],
                ),
            ]
        )

    if not args.skip_metadata and args.category_id == 71:
        # Expected result: lorcana_card_attributes (film, ink, card type, promo type) is rebuilt
        # from the product lists the metadata step just saved; no TCGCSV requests.
        steps.append(("Build Lorcana card attributes", ["python", "scripts/indicators/build_lorcana_card_attributes.py"]))

    if not args.skip_analytics:
        steps.extend(
            [
                (
                    # Expected result: <slug>_odd_sale_overrides lists the days whose price is a single
                    # odd sale (scripts/common/odd_sales.py); the snapshots below use cleaned prices.
                    f"Find {category.label} odd sales",
                    ["python", "scripts/indicators/build_odd_sale_overrides.py", "--category-id", str(args.category_id)],
                ),
                (
                    # Expected result: category-level health/freshness summary exists for fast /health reads.
                    f"Build {category.label} health snapshot",
                    ["python", "scripts/indicators/build_health_snapshot.py", "--category-id", str(args.category_id)],
                ),
                (
                    # Expected result: product-level momentum snapshot exists for API and screener reads.
                    f"Build {category.label} product signal snapshot",
                    ["python", "scripts/indicators/build_product_signal_snapshot.py", "--category-id", str(args.category_id)],
                ),
                (
                    # Expected result: group-level breadth/momentum snapshot exists for set ranking views.
                    f"Build {category.label} group signal snapshot",
                    ["python", "scripts/indicators/build_group_signal_snapshot.py", "--category-id", str(args.category_id)],
                ),
                (
                    # Expected result: screener helper rows exist so slow tabs can read prepared server-side results.
                    f"Build {category.label} screener snapshot",
                    ["python", "scripts/indicators/build_screener_snapshot.py", "--category-id", str(args.category_id)],
                ),
                (
                    # Expected result: compact per-product sparkline payloads exist for ticker mini charts.
                    f"Build {category.label} sparkline snapshot",
                    ["python", "scripts/indicators/build_sparkline_snapshot.py", "--category-id", str(args.category_id)],
                ),
                (
                    # Expected result: compact recent chart series exist for normal dashboard windows.
                    f"Build {category.label} series snapshot",
                    ["python", "scripts/indicators/build_series_snapshot.py", "--category-id", str(args.category_id)],
                ),
                (
                    # Expected result: one row per day of market breadth for the Market mood gauge
                    # (scripts/common/market_mood.py). Reads the series snapshot, so it comes after it.
                    f"Build {category.label} market mood snapshot",
                    ["python", "scripts/indicators/build_market_mood_snapshot.py", "--category-id", str(args.category_id)],
                ),
            ]
        )

    if args.category_id == 3 and not args.skip_download:
        # Expected result: today's PriceCharting snapshot (English and Japanese) is added to the
        # graded-price history. Runs once, in the English pass, after signals are rebuilt.
        steps.append(("Download PriceCharting graded prices", ["python", "scripts/download/fetch_pricecharting.py"]))
    if args.category_id == 71 and not args.skip_download:
        # Expected result: today's PriceCharting Lorcana snapshot is added to
        # pricecharting_lorcana_prices (its own table, so admin-only Lorcana rows never reach the
        # Pokemon graded pages). Its own CSV, one download a day like the Pokemon file.
        steps.append(("Download PriceCharting Lorcana graded prices", ["python", "scripts/download/fetch_pricecharting.py", "--game", "lorcana"]))

    if not args.skip_parquet:
        # Expected result: parquet history includes the latest processed dates for downstream reads.
        steps.append(("Export parquet partitions", ["python", "scripts/utilities/export_parquet.py"]))

    if not args.skip_analytics and args.category_id in INDEX_CATEGORY_IDS:
        # Expected result: index overview pages can read prebuilt JSON payloads instead of recomputing on first load.
        # Indexes read the parquet history, so this runs after the export or it would miss the newest day.
        steps.append(
            (
                f"Build {category.label} index overview snapshots",
                ["python", "scripts/indicators/build_index_overview_snapshot.py", "--category-id", str(args.category_id)],
            )
        )

    return steps


def run_step(name: str, cmd: list[str], dry_run: bool) -> int:
    """Execute one pipeline step and log its timing.

    Expected result:
    - returns the subprocess exit code
    - prints the exact command so failures can be traced from logs alone
    """
    rendered = " ".join(shlex.quote(part) for part in cmd)
    print(f"\n=== {name} ===")
    print(rendered)

    if dry_run:
        return 0

    started = time.time()
    proc = subprocess.run(cmd, cwd=ROOT)
    elapsed = time.time() - started
    print(f"--- exit={proc.returncode} elapsed={elapsed:.1f}s ---")
    return proc.returncode


def can_fall_back_to_cached_metadata(step_name: str) -> bool:
    """Return whether a failed step can safely reuse the previous metadata snapshot.

    Only the steps in METADATA_FALLBACK_STEPS are soft failures: the tcgcsv-backed set
    and product metadata refreshes, and the PriceCharting graded-price download, plus the
    market mood snapshot (SOFT_STEP_SUFFIXES). Price loads and analytics rebuilds must
    still fail loudly because they directly control whether the charts advance to a new date.
    """
    return step_name in METADATA_FALLBACK_STEPS or step_name.endswith(SOFT_STEP_SUFFIXES)


def main() -> int:
    """Run the full ordered pipeline and stop on the first failure by default.

    Expected result:
    - returns 0 when every queued stage succeeds
    - returns 1 when any stage fails, with the failing step reported to stdout
    """
    args = parse_args()
    steps = build_steps(args)
    category = get_category_config(args.category_id)

    print("Pokemon Momentum daily update pipeline")
    print(f"Working directory: {ROOT}")
    print(f"Category: {category.label} ({category.category_id})")
    print(f"Steps queued: {len(steps)}")

    failures: list[tuple[str, int]] = []
    warnings: list[str] = []

    for name, cmd in steps:
        code = run_step(name, cmd, args.dry_run)
        if code == 0:
            continue
        if can_fall_back_to_cached_metadata(name):
            warning = (
                f"{name} failed (exit {code}); continuing with the last known metadata "
                "snapshot so price refresh and analytics can still complete."
            )
            print(f"Warning: {warning}")
            warnings.append(warning)
            continue
        failures.append((name, code))
        if not args.continue_on_error:
            print(f"Stopping after failed step: {name}")
            break

    if failures:
        print("\nPipeline finished with failures:")
        for name, code in failures:
            print(f"- {name}: exit {code}")
        return 1

    if warnings:
        print("\nPipeline finished with warnings:")
        for warning in warnings:
            print(f"- {warning}")

    print("\nPipeline finished successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
