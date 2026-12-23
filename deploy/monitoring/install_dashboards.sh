#!/usr/bin/env bash
# Copy the Pokemon Momentum dashboards (grafana/dashboards/*.json) to the folder Grafana reads,
# /var/lib/grafana/dashboards/pokemon-momentum. No sudo: the folder belongs to adam, group
# grafana, set up once by switch_dashboard_provider.sh.
#
#   deploy/monitoring/install_dashboards.sh            # from this checkout's grafana/dashboards
#   deploy/monitoring/install_dashboards.sh <folder>   # from another folder of JSON
#
# deploy/update_market.sh runs it from the live clone (~/poke6s-market, main only) after every
# deploy, so Grafana shows main's dashboards whatever branch a working folder has checked out.
#
# Each file is written under a temporary name and renamed, so Grafana never reads half a file.
# A dashboard JSON that is no longer in the source is removed, which removes it from Grafana
# (that is how a dashboard is retired). Nothing else in the folder is touched.
# If the folder doesn't exist yet (the switch hasn't been run), it says so and does nothing.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SRC="${1:-$HERE/grafana/dashboards}"
# GRAFANA_POKEMON_DIR: only for the tests (tests/test_monitoring_install.py).
DEST="${GRAFANA_POKEMON_DIR:-/var/lib/grafana/dashboards/pokemon-momentum}"

if [ ! -d "$DEST" ] || [ ! -w "$DEST" ]; then
  echo "Grafana dashboards: skipped, $DEST is missing or not writable" \
       "(run deploy/monitoring/switch_dashboard_provider.sh apply once)."
  exit 0
fi
shopt -s nullglob
files=("$SRC"/*.json)
if [ ${#files[@]} -eq 0 ]; then
  echo "Grafana dashboards: no JSON in $SRC; nothing copied (and nothing removed)." >&2
  exit 1
fi

copied=0
for f in "${files[@]}"; do
  name="$(basename "$f")"
  if ! cmp -s "$f" "$DEST/$name"; then
    install -m 640 "$f" "$DEST/.$name.tmp"
    mv -f "$DEST/.$name.tmp" "$DEST/$name"
    copied=$((copied + 1))
  fi
done
removed=0
for f in "$DEST"/*.json; do
  name="$(basename "$f")"
  if [ ! -e "$SRC/$name" ]; then
    rm -f "$f"
    removed=$((removed + 1))
  fi
done
echo "Grafana dashboards: ${#files[@]} in place ($copied updated, $removed removed) in $DEST."
