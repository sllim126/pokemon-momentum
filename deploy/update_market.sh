#!/usr/bin/env bash
# Put a version of the market site (market.poke6s.com, container pokemon-momentum, port 8001)
# live. This is the only way code reaches the live market site.
#
# Why a separate copy: /opt/pokemon-momentum is where coding sessions work, and they switch
# branches there. The site used to run straight from that folder, so whatever branch a session
# had checked out was live, half-finished work included. It now runs from its own clone,
# MARKET_DEPLOY_DIR (default ~/poke6s-market), which only changes when this script runs.
# Data, logs, .env and the compose project stay in the repo folder (see docker-compose.yml).
# The store has the same set-up: deploy/update_storefront.sh.
#
# Usage:
#   deploy/update_market.sh            put the repo's local `main` live (also does the first set-up)
#   deploy/update_market.sh <commit>   put that commit live instead: a rollback, e.g. the "from"
#                                      commit of an earlier line in logs/market_deploys.log
#
# Every deploy is logged to logs/market_deploys.log as "time from -> to". It refuses to run
# while the nightly update holds its lock (it stops and restarts this container itself).
set -euo pipefail

REPO=/opt/pokemon-momentum
MARKET="${MARKET_DEPLOY_DIR:-$HOME/poke6s-market}"
REF="${1:-main}"
LOG="$REPO/logs/market_deploys.log"
PORT=8001

if [ -e "$REPO/.locks/daily_update.lock" ] && command -v flock >/dev/null \
    && ! flock -n "$REPO/.locks/daily_update.lock" true 2>/dev/null; then
  echo "The nightly update is running (it holds .locks/daily_update.lock). Try again when it ends." >&2
  exit 1
fi

if [ ! -d "$MARKET/.git" ]; then
  git clone -q --branch main "$REPO" "$MARKET"
fi
if [ -n "$(git -C "$MARKET" status --porcelain)" ]; then
  echo "Refusing to deploy: $MARKET has local changes. Make changes in $REPO on a branch instead." >&2
  git -C "$MARKET" status --short | head -20 >&2
  exit 1
fi

# The clone's origin is the repo folder, so `main` here is the repo's local main (what gets
# merged and pushed), whatever branch the folder itself has checked out.
FROM="$(git -C "$MARKET" rev-parse --short HEAD)"
git -C "$MARKET" fetch -q origin main
if [ "$REF" = main ]; then
  TARGET="$(git -C "$MARKET" rev-parse FETCH_HEAD)"
else
  # A rollback target or any other commit the repo folder has.
  git -C "$MARKET" fetch -q origin "$REF" 2>/dev/null || true
  TARGET="$(git -C "$MARKET" rev-parse --verify "$REF^{commit}")"
fi
git -C "$MARKET" checkout -q --detach "$TARGET"
TO="$(git -C "$MARKET" rev-parse --short HEAD)"

# The compose file comes from the clone, so its settings match the code; --project-directory
# keeps the repo folder's compose project, .env and ./data paths.
export MARKET_CODE_DIR="$MARKET"
source "$MARKET/scripts/pipeline/market_compose.sh"
# The image holds only Python and the packages; rebuild it when those files changed.
build=()
if ! git -C "$MARKET" diff --quiet "$FROM" "$TO" -- Dockerfile requirements.txt constraints.txt; then
  build=(--build)
fi
market_compose up -d "${build[@]}" pokemon-momentum
# Code is mounted, not baked in: restart so a code-only change is picked up too.
market_compose restart pokemon-momentum

mount_src="$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/app"}}{{.Source}}{{end}}{{end}}' pokemon-momentum)"
if [ "$mount_src" != "$(readlink -f "$MARKET")" ]; then
  echo "WARNING: the container's /app is $mount_src, not $MARKET. Check MARKET_CODE_DIR in $REPO/.env." >&2
fi

ok=""
for _ in $(seq 1 60); do
  if curl -fsS -o /dev/null "http://127.0.0.1:$PORT/health" 2>/dev/null; then
    ok=1
    break
  fi
  sleep 1
done
mkdir -p "$(dirname "$LOG")"
if [ -z "$ok" ]; then
  echo "$(date -u +%FT%TZ) $FROM -> $TO FAILED health check" >> "$LOG"
  echo "The site did not answer /health within 60 s: docker logs pokemon-momentum" >&2
  echo "To go back: deploy/update_market.sh $FROM" >&2
  exit 1
fi

# A few pages and data routes that should always answer.
failed=0
for path in / /mobile /set-logos.json "/search?query=charizard&limit=1"; do
  code="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT$path")"
  if [ "$code" != 200 ]; then
    echo "  $path answered $code" >&2
    failed=1
  fi
done
echo "$(date -u +%FT%TZ) $FROM -> $TO $( [ $failed = 0 ] && echo ok || echo 'SMOKE TEST FAILED')" >> "$LOG"
echo "Market site: $FROM -> $(git -C "$MARKET" log -1 --format='%h %s')"
if [ $failed != 0 ]; then
  echo "Some pages failed (above). To go back: deploy/update_market.sh $FROM" >&2
  exit 1
fi
# Grafana's Pokemon dashboards come from main too (copied folder; skipped until the one-time
# switch in deploy/monitoring/switch_dashboard_provider.sh). A failure here doesn't fail the deploy.
"$MARKET/deploy/monitoring/install_dashboards.sh" "$MARKET/deploy/monitoring/grafana/dashboards" \
  || echo "WARNING: Grafana dashboards not copied (above); the site itself is deployed." >&2
echo "Pages answer. To go back: deploy/update_market.sh $FROM"
