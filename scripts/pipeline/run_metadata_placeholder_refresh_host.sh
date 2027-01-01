#!/usr/bin/env bash
# Weekly placeholder-name cleanup, run on the host by a systemd timer on Mondays at 11:00 UTC
# (deploy/systemd/pokemon-momentum-weekly-placeholder-refresh.timer). It re-fetches product
# metadata for groups whose names are still placeholders (export_products_for_my_groups.py,
# incremental) and rebuilds the product signal snapshot.
#
# The website stays up (since 2027-01-01; before that this job stopped it while writing). It
# works on a copy of the price database and swaps it in at the end, the same way as the
# nightly update (scripts/pipeline/db_copy_swap.sh explains the steps and the fallback).
#
# It waits for the nightly update's lock, so the two jobs never write copies at the same time
# (a swap would otherwise be refused because the live file changed). Output is appended to
# logs/daily_update.log.
#
# Manual run: sudo systemctl start pokemon-momentum-weekly-placeholder-refresh.service (or run
# this script). Optional env: CATEGORY_ID (default 3), SWAP (default 1; 0 = the old
# stop-the-site way), EXPORT (default 1; 0 = skip the metadata fetch and only rebuild the
# snapshot, for manual tests without asking TCGCSV again), LOCK_DIR, LOG_DIR (manual tests as
# a normal user), LOCK_WAIT (seconds to wait for the nightly update, default 10800).
set -euo pipefail

ROOT="/opt/pokemon-momentum"
# Code comes from the checkout this script is in (normally the live clone); data, logs and
# .env from ROOT. Python host scripts find ROOT through POKEMON_MOMENTUM_HOME.
CODE="$(cd "$(dirname "$(readlink -f "$0")")/../.." && pwd)"
export POKEMON_MOMENTUM_HOME="$ROOT"
# market_compose: docker-compose against the live clone's compose file (see that file).
source "$(dirname "$(readlink -f "$0")")/market_compose.sh"
LOG_DIR="${LOG_DIR:-$ROOT/logs}"
LOCK_DIR="${LOCK_DIR:-$ROOT/.locks}"
LOCK_FILE="$LOCK_DIR/metadata_placeholder_refresh.lock"
DAILY_LOCK_FILE="$LOCK_DIR/daily_update.lock"
LOCK_WAIT="${LOCK_WAIT:-10800}"
STAMP="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
SERVICE_NAME="pokemon-momentum"
CATEGORY_ID="${CATEGORY_ID:-3}"
EXPORT="${EXPORT:-1}"

mkdir -p "$LOG_DIR" "$LOCK_DIR"

log() {
  echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*" | tee -a "$LOG_DIR/daily_update.log"
}

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "[$STAMP] Metadata placeholder refresh already running; exiting."
  exit 0
fi
# Expected result: the nightly update isn't running. It takes this lock with flock -n, so it
# would skip a night rather than wait; this job is short and runs at 11:00, far from 02:00.
exec 8>"$DAILY_LOCK_FILE"
if ! flock -w "$LOCK_WAIT" 8; then
  log "ERROR: the nightly update still holds its lock after ${LOCK_WAIT}s; placeholder refresh skipped"
  exit 1
fi

cd "$ROOT"

log "Starting Pokemon Momentum metadata placeholder refresh"

if ! market_compose ps "$SERVICE_NAME" >/dev/null 2>&1; then
  log "ERROR: docker-compose service lookup failed"
  exit 1
fi

# stop_site, prepare_copy, swap_in: the nightly update's copy and swap.
source "$(dirname "$(readlink -f "$0")")/db_copy_swap.sh"

cleanup() {
  local status=$?
  if [[ "$SWAP_PENDING" == "1" ]]; then
    swap_in || status=1
  fi
  rm -rf "$NEXT_DIR"
  if [[ "$SITE_STOPPED" == "1" ]]; then
    # Expected result: the site comes back even if a step failed.
    log "Restarting $SERVICE_NAME service"
    market_compose up -d "$SERVICE_NAME" >> "$LOG_DIR/daily_update.log" 2>&1 || true
  fi
  log "Metadata placeholder refresh finished (exit $status)"
  exit "$status"
}

trap cleanup EXIT

prepare_copy

EXPORT_STEP="python scripts/utilities/export_products_for_my_groups.py --category-id ${CATEGORY_ID}"
[[ "$EXPORT" == "1" ]] || EXPORT_STEP="echo 'EXPORT=0: metadata fetch skipped'"

market_compose run --rm -T "${MOUNT_ARGS[@]}" "$SERVICE_NAME" bash -lc "
  set -euo pipefail
  cd /app
  ${EXPORT_STEP}
  python scripts/indicators/build_product_signal_snapshot.py --category-id ${CATEGORY_ID}
" 2>&1 | tee -a "$LOG_DIR/daily_update.log"
