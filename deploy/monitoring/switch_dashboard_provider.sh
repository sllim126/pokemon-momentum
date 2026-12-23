#!/usr/bin/env bash
# One-time switch (prepared 2026-12-23, revised after the review the same day): Grafana stops
# reading the Pokemon dashboards from the working checkout (/opt/pokemon-momentum, whatever
# branch is checked out) and reads a copied folder instead, filled from main by
# install_dashboards.sh. Run it as adam from a checkout of main; it uses sudo inside.
#
#   deploy/monitoring/switch_dashboard_provider.sh check            # read-only; exit 1 if anything is wrong
#   deploy/monitoring/switch_dashboard_provider.sh apply            # the switch
#   deploy/monitoring/switch_dashboard_provider.sh rollback [file]  # undo (default: the backup apply made)
#
# Before the switch, /etc/grafana/provisioning/dashboards/pokemon-momentum.yml holds two
# providers: "pokemon-momentum" (path: the checkout) and "homelab" (the owner's private
# monitoring, already moved to its own folder). apply:
#   1. checks the starting point: exactly those two providers, no homelab.yml, no staged files
#      left from an interrupted run (if there are, it says to run rollback first);
#   2. backs the file up to /var/backups/ (root-only) and records the name, so rollback
#      finds it without being told;
#   3. makes /var/lib/grafana/dashboards/pokemon-momentum (adam:grafana, 2750) and copies the
#      five dashboards with install_dashboards.sh --strict (checks all five first; changes
#      nothing if the build is incomplete);
#   4. stages both new provider files under hidden names Grafana ignores (.<name>.yml.new):
#      the live "homelab" entry, unchanged, read from the installed file (not from this
#      repository, which could restore an older setting), and this repository's Pokemon-only
#      grafana/provisioning/dashboards.yml. It checks that the two staged files together hold
#      each provider exactly once;
#   5. renames them into place: pokemon-momentum.yml first, then homelab.yml. Each rename is
#      atomic. Grafana reads provider files only when it starts, so nothing is live until:
#   6. one Grafana restart, then the check below, retried for up to 90 s while provisioning
#      finishes.
# If a step fails or the run is interrupted (Ctrl-C, a closed terminal) before the restart, a
# trap puts the backed-up file back and removes the new and staged files: one coherent setup,
# as before. A hard kill between the two renames (the only gap) leaves pokemon-momentum.yml
# Pokemon-only and homelab.yml not yet in place, never the Home lab provider twice; apply then
# refuses and rollback recovers. If the check fails after the restart, nothing is undone
# automatically: it prints what failed and the rollback command.
#
# The check (also `check`) fails unless: Grafana answers; each provider name appears in exactly
# one provider file; each of the five Pokemon dashboard UIDs (from the copied JSON) and each
# Home lab UID (from the Home lab folder's JSON) is provisioned exactly once, by its own
# provider; no UID is provisioned twice; and Grafana's log has no provisioning errors since the
# restart.
#
# rollback works from any of these states: it restores the backup as pokemon-momentum.yml,
# removes homelab.yml and any staged files, restarts Grafana and runs the check. The copied
# folder is left in place (unused after a rollback).
set -Eeuo pipefail   # -E: the ERR trap in apply also fires inside functions
PY3="${SWITCH_TEST_PY3:-/usr/bin/python3}"   # the system Python (has PyYAML and sqlite3), never a project venv

HERE="$(cd "$(dirname "$0")" && pwd)"
# SWITCH_TEST_*: only for tests/test_monitoring_install.py, which runs apply and rollback in a
# temporary folder (SWITCH_TEST_ROOT in front of every path) with stand-in sudo and systemctl.
R="${SWITCH_TEST_ROOT:-}"
PROV_DIR="$R/etc/grafana/provisioning/dashboards"
LIVE="$PROV_DIR/pokemon-momentum.yml"
HOMELAB="$PROV_DIR/homelab.yml"
STAGED_LIVE="$PROV_DIR/.pokemon-momentum.yml.new"
STAGED_HOMELAB="$PROV_DIR/.homelab.yml.new"
DEST="$R/var/lib/grafana/dashboards/pokemon-momentum"
HOMELAB_DIR="$R/var/lib/grafana/dashboards/homelab"
GRAFANA_DB="$R/var/lib/grafana/grafana.db"
GRAFANA_LOG="$R/var/log/grafana/grafana.log"
BACKUP_DIR="$R/var/backups"
LATEST="$BACKUP_DIR/pokemon-momentum-provider-latest"   # holds the newest backup's file name
DASH_SRC="${SWITCH_TEST_DASH_SRC:-$HERE/grafana/dashboards}"
PROVIDER_SRC="${SWITCH_TEST_PROVIDER_SRC:-$HERE/grafana/provisioning/dashboards.yml}"
HEALTH_URL="${SWITCH_TEST_HEALTH_URL:-http://localhost:3000/api/health}"
VERIFY_TRIES="${SWITCH_TEST_TRIES:-18}" VERIFY_SLEEP="${SWITCH_TEST_SLEEP:-5}"   # 18 x 5 s = 90 s

# The check. Returns 0 if everything is right, 1 (with the reasons) if not.
verify() {
  # Errors are counted only from Grafana's latest start; before the switch the Pokemon UIDs come
  # from this checkout's JSON (the copied folder doesn't exist yet).
  local since pokemon_src="$DEST"
  since=$(date -d "$(systemctl show -p ActiveEnterTimestamp --value grafana-server)" +%s)
  [ -d "$DEST" ] || pokemon_src="$DASH_SRC"
  sudo "$PY3" "$HERE/check_dashboard_provider.py" "$PROV_DIR" "$pokemon_src" "$HOMELAB_DIR" "$GRAFANA_DB" "$GRAFANA_LOG" "$since" "$HEALTH_URL"
}

# Retry the check while Grafana finishes provisioning after a restart.
verify_after_restart() {
  local out
  for _ in $(seq 1 "$VERIFY_TRIES"); do
    sleep "$VERIFY_SLEEP"
    if out=$(verify 2>&1); then echo "$out"; return 0; fi
  done
  echo "$out"
  return 1
}

restart_grafana() {
  sudo systemctl restart grafana-server
  sleep "$((VERIFY_SLEEP > 2 ? 2 : VERIFY_SLEEP))"   # so the check reads the new start time
}

show_state() {
  echo "== provider files"
  sudo ls -la "$PROV_DIR"
  for f in "$LIVE" "$HOMELAB"; do
    sudo test -e "$f" && { echo "-- $f"; sudo grep -v '^#' "$f"; }
  done
  echo "== copied dashboards"
  ls -l "$DEST" 2>/dev/null || echo "(no $DEST yet)"
}

# Put the backed-up combined file back and remove everything apply adds to the provider folder.
restore_files() {
  local backup="$1"
  sudo install -m 644 -o root -g grafana "$backup" "$STAGED_LIVE"
  sudo mv -f "$STAGED_LIVE" "$LIVE"
  sudo rm -f "$HOMELAB" "$STAGED_HOMELAB"
}

case "${1:-}" in
  check)
    show_state
    echo "== check"
    verify
    ;;

  apply)
    # 1. starting point. The dashboards are copied from this checkout, so it must be main
    #    (/opt/pokemon-momentum on main, or the live clone ~/poke6s-market).
    branch=$(git -C "$HERE" rev-parse --abbrev-ref HEAD 2>/dev/null || echo "?")
    if [ -z "${SWITCH_TEST_ROOT:-}" ] && [ "$branch" != main ]; then
      echo "This checkout is on '$branch', not main. Run apply from a checkout of main. Nothing changed." >&2; exit 1
    fi
    if sudo test -e "$STAGED_LIVE" || sudo test -e "$STAGED_HOMELAB"; then
      echo "Staged files from an interrupted run are in $PROV_DIR. Run: $0 rollback" >&2; exit 1
    fi
    if sudo test -e "$HOMELAB"; then
      echo "$HOMELAB already exists: switched already, or interrupted. Run '$0 check'; to undo: $0 rollback" >&2; exit 1
    fi
    names=$(sudo "$PY3" -c 'import sys, yaml; print(" ".join(sorted(p["name"] for p in yaml.safe_load(open(sys.argv[1]))["providers"])))' "$LIVE")
    if [ "$names" != "homelab pokemon-momentum" ]; then
      echo "$LIVE holds providers '$names', not 'homelab pokemon-momentum'. Nothing changed." >&2
      [ "$names" = "pokemon-momentum" ] && echo "If an earlier apply was cut off, recover with: $0 rollback" >&2
      exit 1
    fi

    # 2. backup
    backup="$BACKUP_DIR/pokemon-momentum-provider-before-split-$(date +%Y%m%d%H%M%S).yml"
    echo "== backup: $backup"
    sudo install -m 600 -o root -g root "$LIVE" "$backup"
    echo "$backup" | sudo tee "$LATEST" >/dev/null

    # From here, any failure or interruption before the restart restores the backup.
    restarted=0
    on_fail() {
      trap - ERR INT TERM HUP
      echo "apply stopped; restoring $backup." >&2
      restore_files "$backup"
      [ $restarted = 1 ] && sudo systemctl restart grafana-server
      echo "Restored the setup from before apply. Nothing else to do." >&2
      exit 1
    }
    trap on_fail ERR INT TERM HUP

    # 3. copied dashboards (fails before writing anything if the build is incomplete)
    echo "== copied dashboards: $DEST"
    sudo install -d -o "$(id -un)" -g grafana -m 2750 "$DEST"
    GRAFANA_POKEMON_DIR="$DEST" "$HERE/install_dashboards.sh" --strict "$DASH_SRC"

    # 4. stage both provider files
    echo "== stage provider files"
    tmp=$(mktemp)
    sudo "$PY3" - "$LIVE" > "$tmp" <<'PY'
import sys, yaml
providers = [p for p in yaml.safe_load(open(sys.argv[1]))["providers"] if p["name"] == "homelab"]
assert len(providers) == 1, providers
print("# Home lab dashboards. Split out of pokemon-momentum.yml on the switch to copied Pokemon")
print("# dashboards (deploy/monitoring/switch_dashboard_provider.sh in the Pokemon repository), with the")
print("# entry unchanged. Owned by the owner's private monitoring setup, not the Pokemon repository.")
print(yaml.safe_dump({"apiVersion": 1, "providers": providers}, sort_keys=False), end="")
PY
    sudo install -m 644 -o root -g grafana "$tmp" "$STAGED_HOMELAB"
    rm -f "$tmp"
    sudo install -m 644 -o root -g grafana "$PROVIDER_SRC" "$STAGED_LIVE"
    sudo "$PY3" - "$STAGED_LIVE" "$STAGED_HOMELAB" <<'PY'
import sys, yaml
names = sorted(p["name"] for f in sys.argv[1:] for p in yaml.safe_load(open(f))["providers"])
assert names == ["homelab", "pokemon-momentum"], names
PY

    # 5. into place (Pokemon-only first, so a hard kill between can't leave "homelab" twice)
    echo "== provider files into place"
    sudo mv -f "$STAGED_LIVE" "$LIVE"
    sudo mv -f "$STAGED_HOMELAB" "$HOMELAB"

    # 6. restart and check
    echo "== restart Grafana and check (up to 90 s)"
    restarted=1
    restart_grafana
    trap - ERR INT TERM HUP
    if verify_after_restart; then
      echo
      echo "Switched. Open Grafana and look at the five Pokemon Momentum dashboards, the Home lab"
      echo "dashboards and Everything. To undo: $0 rollback"
    else
      echo >&2
      echo "The switch is in place but the check FAILED (above). Look at Grafana, then either fix" >&2
      echo "the cause and rerun '$0 check', or undo with: $0 rollback" >&2
      exit 1
    fi
    ;;

  rollback)
    backup="${2:-$(sudo cat "$LATEST" 2>/dev/null || true)}"
    if [ -z "$backup" ] || ! sudo test -f "$backup"; then
      echo "No backup found. Usage: $0 rollback [/var/backups/pokemon-momentum-provider-before-split-<time>.yml]" >&2; exit 1
    fi
    echo "== restore $backup"
    restore_files "$backup"
    restart_grafana
    if verify_after_restart; then
      echo "Rolled back to $backup ($DEST left in place, unused)."
    else
      echo "Rolled back to $backup, but the check FAILED (above): look at Grafana." >&2
      exit 1
    fi
    ;;

  *)
    echo "Usage: $0 check | apply | rollback [backup file]" >&2
    exit 2
    ;;
esac
