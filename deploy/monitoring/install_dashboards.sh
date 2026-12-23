#!/usr/bin/env bash
# Copy the Pokemon Momentum dashboards (grafana/dashboards/*.json) to the folder Grafana reads,
# /var/lib/grafana/dashboards/pokemon-momentum. No sudo: the folder belongs to adam, group
# grafana, set up once by switch_dashboard_provider.sh.
#
#   deploy/monitoring/install_dashboards.sh [--strict] [<folder of JSON>]
#
# Default source: this checkout's grafana/dashboards. deploy/update_market.sh runs it from the
# live clone (~/poke6s-market, main only) after every deploy, so Grafana shows main's dashboards
# whatever branch a working folder has checked out.
#
# Fail-closed (changed after the 2026-12-23 review of the hand-over):
#   - Before anything is written, the source must hold exactly the dashboards in EXPECTED, each
#     valid JSON with its own non-empty uid. Otherwise it stops and changes nothing; a partial
#     or broken build can never remove good dashboards.
#   - The folder's current JSON is saved first to ~/.local/state/pokemon-momentum/
#     grafana-dashboards-previous/ (the last version only), for a manual put-back.
#   - Each file is written under a hidden temporary name and renamed, so Grafana never reads
#     half a file. JSON in the folder that isn't in EXPECTED is removed (a retired dashboard).
#   - Folder missing: before the one-time switch this is normal, so it says "skipped" and exits
#     0, except with --strict (used by the switch), where it fails. Folder present but not
#     writable: always a failure.
# Adding or retiring a dashboard: change EXPECTED here in the same commit as the JSON.
set -euo pipefail

EXPECTED=(jobs_and_work overview store visitors website)

HERE="$(cd "$(dirname "$0")" && pwd)"
STRICT=0
if [ "${1:-}" = "--strict" ]; then STRICT=1; shift; fi
SRC="${1:-$HERE/grafana/dashboards}"
# GRAFANA_POKEMON_DIR and DASHBOARD_BACKUP_DIR: only for the tests (tests/test_monitoring_install.py).
DEST="${GRAFANA_POKEMON_DIR:-/var/lib/grafana/dashboards/pokemon-momentum}"
PREVIOUS="${DASHBOARD_BACKUP_DIR:-$HOME/.local/state/pokemon-momentum/grafana-dashboards-previous}"

if [ ! -d "$DEST" ]; then
  if [ $STRICT = 1 ]; then
    echo "Grafana dashboards: $DEST does not exist." >&2
    exit 1
  fi
  echo "Grafana dashboards: skipped, $DEST does not exist yet" \
       "(the one-time deploy/monitoring/switch_dashboard_provider.sh apply creates it)."
  exit 0
fi
[ -w "$DEST" ] || { echo "Grafana dashboards: $DEST is not writable by $(id -un). Nothing changed." >&2; exit 1; }

# Preflight: the exact set, valid JSON, unique non-empty uids. Nothing is written before this.
"${SWITCH_TEST_PY3:-/usr/bin/python3}" - "$SRC" "${EXPECTED[@]}" <<'PY' || { echo "Grafana dashboards: source check failed (above). Nothing changed." >&2; exit 1; }
import json, sys
from pathlib import Path
src, expected = Path(sys.argv[1]), sorted(sys.argv[2:])
found = sorted(p.stem for p in src.glob("*.json"))
if found != expected:
    sys.exit(f"{src} holds {found}, expected exactly {expected}")
uids = {}
for name in expected:
    try:
        uid = json.loads((src / f"{name}.json").read_text()).get("uid")
    except (OSError, ValueError) as err:
        sys.exit(f"{name}.json is not valid JSON: {err}")
    if not uid:
        sys.exit(f"{name}.json has no uid")
    if uid in uids:
        sys.exit(f"{name}.json and {uids[uid]}.json share the uid {uid}")
    uids[uid] = name
PY

# Keep the folder's current JSON (if any) for a manual put-back.
shopt -s nullglob
current=("$DEST"/*.json)
if [ ${#current[@]} -gt 0 ]; then
  rm -rf "$PREVIOUS.tmp"
  mkdir -p "$PREVIOUS.tmp"
  cp -p "${current[@]}" "$PREVIOUS.tmp/"
  rm -rf "$PREVIOUS"
  mv "$PREVIOUS.tmp" "$PREVIOUS"
fi

copied=0
for name in "${EXPECTED[@]}"; do
  f="$SRC/$name.json"
  if ! cmp -s "$f" "$DEST/$name.json"; then
    install -m 640 "$f" "$DEST/.$name.json.tmp"
    mv -f "$DEST/.$name.json.tmp" "$DEST/$name.json"
    copied=$((copied + 1))
  fi
done
removed=0
for f in "$DEST"/*.json; do
  name="$(basename "$f" .json)"
  if [[ " ${EXPECTED[*]} " != *" $name "* ]]; then
    rm -f "$f"
    removed=$((removed + 1))
  fi
done
echo "Grafana dashboards: ${#EXPECTED[@]} in place ($copied updated, $removed removed) in $DEST."
[ ${#current[@]} -gt 0 ] && echo "  Previous copy: $PREVIOUS"
exit 0
