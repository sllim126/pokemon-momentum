#!/usr/bin/env bash
# One-time switch (prepared 2026-12-23): Grafana stops reading the Pokemon dashboards from the
# working checkout (/opt/pokemon-momentum, whatever branch is checked out) and reads a copied
# folder instead, filled from main by install_dashboards.sh.
#
#   deploy/monitoring/switch_dashboard_provider.sh check              # read-only: what's live now
#   deploy/monitoring/switch_dashboard_provider.sh apply              # the switch (sudo inside)
#   deploy/monitoring/switch_dashboard_provider.sh rollback <backup>  # undo, with the backup apply printed
#
# Before the switch, /etc/grafana/provisioning/dashboards/pokemon-momentum.yml holds two
# providers: "pokemon-momentum" (path: the checkout) and "homelab" (the owner's private
# monitoring, already moved to its own folder). apply, in this order:
#   1. backs that file up to /var/backups/ (root-only), printing the name;
#   2. makes /var/lib/grafana/dashboards/pokemon-momentum (adam:grafana, 2750) and copies the
#      five dashboards into it, stopping unless all five are there;
#   3. copies the live "homelab" entry, unchanged, into its own file, homelab.yml, read from the
#      installed file (not from this repository, which could restore an older setting);
#   4. installs this repository's Pokemon-only provider (grafana/provisioning/dashboards.yml)
#      as pokemon-momentum.yml;
#   5. restarts Grafana once and runs the check.
# Provider names, folders and dashboard UIDs stay the same, so links, Everything and history
# keep working; Grafana matches dashboards by provider name and UID, not by file.
# It refuses to run if the installed file doesn't hold exactly those two providers, or if
# homelab.yml already exists: something changed since this was written, so look first.
#
# rollback puts the backed-up combined file back, removes homelab.yml and restarts Grafana. The
# copied folder is left in place (harmless; nothing reads it after a rollback).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
PROV_DIR=/etc/grafana/provisioning/dashboards
LIVE="$PROV_DIR/pokemon-momentum.yml"
HOMELAB="$PROV_DIR/homelab.yml"
DEST=/var/lib/grafana/dashboards/pokemon-momentum
GRAFANA_DB=/var/lib/grafana/grafana.db
EXPECTED=5   # overview, website, jobs_and_work, visitors, store

# Which provider owns each provisioned dashboard (needs sudo to read Grafana's database).
# Every UID should appear once; the Pokemon five under pokemon-momentum, the Home lab four
# under homelab.
show_owners() {
  sudo sqlite3 -readonly "$GRAFANA_DB" \
    "SELECT p.name, d.uid, d.title FROM dashboard_provisioning p JOIN dashboard d ON d.id = p.dashboard_id
     WHERE p.name IN ('pokemon-momentum', 'homelab') ORDER BY p.name, d.title;"
}

check() {
  echo "== provider files"
  ls -l "$PROV_DIR"
  for f in "$LIVE" "$HOMELAB"; do
    [ -e "$f" ] && { echo "-- $f"; grep -v '^#' "$f"; }
  done
  echo "== copied dashboards"
  ls -l "$DEST" 2>/dev/null || echo "(no $DEST yet)"
  echo "== Grafana health"
  curl -s localhost:3000/api/health; echo
  echo "== provisioned dashboards by provider"
  show_owners
  dupes=$(sudo sqlite3 -readonly "$GRAFANA_DB" \
    "SELECT d.uid FROM dashboard_provisioning p JOIN dashboard d ON d.id = p.dashboard_id GROUP BY d.uid HAVING COUNT(*) > 1;")
  [ -z "$dupes" ] && echo "No dashboard is owned by two providers." || echo "WARNING: owned twice: $dupes"
  echo "== Grafana log since the last start (provisioning errors)"
  sudo journalctl -u grafana-server --since "$(systemctl show -p ActiveEnterTimestamp --value grafana-server)" --no-pager \
    | grep -i -E 'provision|dashboard' | grep -i -E 'error|fail|warn' || echo "none"
}

wait_for_grafana() {
  for _ in $(seq 1 30); do
    curl -sf localhost:3000/api/health >/dev/null && return 0
    sleep 2
  done
  echo "Grafana did not answer /api/health within 60 s." >&2
  return 1
}

case "${1:-}" in
  check)
    check
    ;;

  apply)
    [ -e "$HOMELAB" ] && { echo "$HOMELAB already exists: already switched? Nothing changed." >&2; exit 1; }
    # The installed file must hold exactly the two providers this was written for.
    names=$(sudo python3 -c 'import sys, yaml; print(" ".join(sorted(p["name"] for p in yaml.safe_load(open(sys.argv[1]))["providers"])))' "$LIVE")
    [ "$names" = "homelab pokemon-momentum" ] || { echo "$LIVE holds providers '$names', not 'homelab pokemon-momentum'. Nothing changed." >&2; exit 1; }

    backup="/var/backups/pokemon-momentum-provider-before-split-$(date +%Y%m%d%H%M%S).yml"
    echo "== 1. backup: $backup"
    sudo install -m 600 -o root -g root "$LIVE" "$backup"

    echo "== 2. copied dashboards: $DEST"
    sudo install -d -o adam -g grafana -m 2750 "$DEST"
    "$HERE/install_dashboards.sh"
    count=$(find "$DEST" -maxdepth 1 -name '*.json' | wc -l)
    [ "$count" -eq "$EXPECTED" ] || { echo "Expected $EXPECTED dashboards in $DEST, found $count. Providers unchanged." >&2; exit 1; }

    echo "== 3. Home lab entry, as installed, into $HOMELAB"
    tmp=$(mktemp)
    sudo python3 - "$LIVE" > "$tmp" <<'PY'
import sys, yaml
providers = [p for p in yaml.safe_load(open(sys.argv[1]))["providers"] if p["name"] == "homelab"]
assert len(providers) == 1, providers
print("# Home lab dashboards. Split out of pokemon-momentum.yml on the switch to copied Pokemon")
print("# dashboards (deploy/monitoring/switch_dashboard_provider.sh in the Pokemon repository), with the")
print("# entry unchanged. Owned by the owner's private monitoring setup, not the Pokemon repository.")
print(yaml.safe_dump({"apiVersion": 1, "providers": providers}, sort_keys=False), end="")
PY
    sudo install -m 644 -o root -g grafana "$tmp" "$HOMELAB"
    rm -f "$tmp"

    echo "== 4. Pokemon-only provider into $LIVE"
    sudo install -m 644 -o root -g grafana "$HERE/grafana/provisioning/dashboards.yml" "$LIVE"

    echo "== 5. restart Grafana and check"
    sudo systemctl restart grafana-server
    wait_for_grafana
    sleep 5   # let provisioning finish its first pass
    check
    echo
    echo "Switched. Open Grafana and check the five Pokemon Momentum dashboards, the four Home lab"
    echo "dashboards and Everything. To undo: $0 rollback $backup"
    ;;

  rollback)
    backup="${2:-}"
    [ -n "$backup" ] && sudo test -f "$backup" || { echo "Usage: $0 rollback /var/backups/pokemon-momentum-provider-before-split-<time>.yml" >&2; exit 1; }
    sudo install -m 644 -o root -g grafana "$backup" "$LIVE"
    sudo rm -f "$HOMELAB"
    sudo systemctl restart grafana-server
    wait_for_grafana
    sleep 5
    check
    echo "Rolled back to $backup ($DEST left in place, unused)."
    ;;

  *)
    echo "Usage: $0 check | apply | rollback <backup file>" >&2
    exit 2
    ;;
esac
