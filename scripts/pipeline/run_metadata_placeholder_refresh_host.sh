#!/usr/bin/env bash
set -euo pipefail

ROOT="/opt/pokemon-momentum"
# Code comes from the checkout this script is in (normally the live clone); data, logs and
# .env from ROOT. Python host scripts find ROOT through POKEMON_MOMENTUM_HOME.
CODE="$(cd "$(dirname "$(readlink -f "$0")")/../.." && pwd)"
export POKEMON_MOMENTUM_HOME="$ROOT"
# market_compose: docker-compose against the live clone's compose file (see that file).
source "$(dirname "$(readlink -f "$0")")/market_compose.sh"
LOG_DIR="$ROOT/logs"
LOCK_DIR="$ROOT/.locks"
LOCK_FILE="$LOCK_DIR/metadata_placeholder_refresh.lock"
STAMP="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
SERVICE_NAME="pokemon-momentum"
CATEGORY_ID="${CATEGORY_ID:-3}"

mkdir -p "$LOG_DIR" "$LOCK_DIR"

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "[$STAMP] Metadata placeholder refresh already running; exiting."
  exit 0
fi

cd "$ROOT"

echo "[$STAMP] Starting Pokemon Momentum metadata placeholder refresh"

if ! market_compose ps "$SERVICE_NAME" >/dev/null 2>&1; then
  echo "[$STAMP] docker-compose service lookup failed"
  exit 1
fi

cleanup() {
  local end_stamp
  end_stamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "[$end_stamp] Restarting $SERVICE_NAME service"
  market_compose up -d "$SERVICE_NAME" >> "$LOG_DIR/daily_update.log" 2>&1 || true
}

trap cleanup EXIT

echo "[$STAMP] Stopping $SERVICE_NAME to release DuckDB lock"
market_compose stop "$SERVICE_NAME" >> "$LOG_DIR/daily_update.log" 2>&1

market_compose run --rm -T "$SERVICE_NAME" bash -lc "
  set -euo pipefail
  cd /app
  python scripts/utilities/export_products_for_my_groups.py --category-id ${CATEGORY_ID}
  python scripts/indicators/build_product_signal_snapshot.py --category-id ${CATEGORY_ID}
" 2>&1 | tee -a "$LOG_DIR/daily_update.log"

END_STAMP="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "[$END_STAMP] Metadata placeholder refresh finished"
