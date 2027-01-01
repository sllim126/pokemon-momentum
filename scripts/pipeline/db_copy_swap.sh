# Copy and swap for host jobs that write the price database while the site stays up.
# Sourced (not run) by run_daily_update_host.sh and run_metadata_placeholder_refresh_host.sh;
# moved here from the nightly script on 2027-01-01 so both jobs share one copy.
#
# DuckDB lets only one process write a file, and while the site has prices_db.duckdb open
# nothing else can write it. So a job:
#   1. calls prepare_copy: copies data/processed/prices_db.duckdb to data/processed_next/
#      (about 10 GB, a minute or two) and sets MOUNT_ARGS, which the job passes to every
#      `market_compose run` so those containers see the copy as /app/data/processed;
#   2. runs its steps;
#   3. calls swap_in (normally from its EXIT trap, when SWAP_PENDING is 1): checks the copy
#      (no unfinished write-ahead log, the live file unchanged since the copy, the price table
#      opens and has rows), keeps a hard link to the old file in data/processed_prev/ (one
#      run's rollback) and renames the copy over the live file in one step. The site notices
#      the new file on its next query and reopens it (scripts/dashboards/query_support.py).
# If no copy can be made (SWAP=0, not enough disk space, the live file has a write-ahead log,
# or the copy fails), prepare_copy falls back to stop_site: the site is stopped, the job writes
# the live file, and the job's EXIT trap must start the site again when SITE_STOPPED is 1.
#
# The caller sets ROOT, LOG_DIR and SERVICE_NAME, defines market_compose (market_compose.sh)
# and log() (a timestamped line into the job's log), then sources this file. Optional: SWAP
# (default 1), and DB_SWAP_HEALTH_URL (default the site's /health, "" = don't wake the site).

SWAP="${SWAP:-1}"
LIVE_DB="${LIVE_DB:-$ROOT/data/processed/prices_db.duckdb}"
NEXT_DIR="${NEXT_DIR:-$ROOT/data/processed_next}"
NEXT_DB="$NEXT_DIR/prices_db.duckdb"
PREV_DIR="${PREV_DIR:-$ROOT/data/processed_prev}"
DB_SWAP_HEALTH_URL="${DB_SWAP_HEALTH_URL-http://127.0.0.1:8001/health}"
# Room to leave on the disk beyond the copy itself (bytes).
SPARE_BYTES="${SPARE_BYTES:-$((5 * 1024 * 1024 * 1024))}"
# Set while running: extra `docker-compose run` flags (the copy's mount), whether a copy is
# waiting to be swapped in, the live file's identity when copied, whether the site was stopped.
MOUNT_ARGS=()
SWAP_PENDING=0
LIVE_ID=""
SITE_STOPPED=0

stop_site() {
  # The old way, used only when no copy can be made: release the DuckDB lock by stopping.
  log "Stopping $SERVICE_NAME to release the DuckDB lock (no copy this run)"
  market_compose stop "$SERVICE_NAME" >> "$LOG_DIR/daily_update.log" 2>&1
  SITE_STOPPED=1
}

prepare_copy() {
  # Expected result: $NEXT_DB is a copy of the live database and MOUNT_ARGS points the job's
  # containers at it, or (see the top of this file) the site is stopped instead.
  if [[ "$SWAP" != "1" ]]; then
    stop_site
    return
  fi
  if [[ -e "$LIVE_DB.wal" ]]; then
    log "Warning: $LIVE_DB.wal exists (an unfinished write); updating in place this time"
    stop_site
    return
  fi
  local size avail
  size="$(stat -c %s "$LIVE_DB")"
  avail="$(df --output=avail -B1 "$(dirname "$NEXT_DIR")" | tail -1 | tr -d ' ')"
  if (( avail < size + SPARE_BYTES )); then
    log "Warning: not enough disk space for a copy ($((avail / 1073741824)) GB free); updating in place this time"
    stop_site
    return
  fi
  rm -rf "$NEXT_DIR"
  mkdir -p "$NEXT_DIR"
  LIVE_ID="$(stat -c '%d-%i-%Y-%s' "$LIVE_DB")"
  log "Copying the price database ($((size / 1073741824)) GB) so the site stays up"
  if ! cp --sparse=always --preserve=mode,ownership,timestamps "$LIVE_DB" "$NEXT_DB"; then
    log "Warning: copying the database failed; updating in place this time"
    rm -rf "$NEXT_DIR"
    stop_site
    return
  fi
  MOUNT_ARGS=(-v "$NEXT_DIR:/app/data/processed")
  SWAP_PENDING=1
  log "Copy ready; the job writes to it while the site serves the old file"
}

swap_in() {
  # Expected result: the updated copy replaces the live file in one rename, or the live file
  # is left alone and the reason is logged (returns 1).
  SWAP_PENDING=0
  if [[ -e "$NEXT_DB.wal" ]]; then
    log "ERROR: the copy has an unfinished write-ahead log; not swapping it in (the site keeps the data it had)"
    return 1
  fi
  if [[ "$(stat -c '%d-%i-%Y-%s' "$LIVE_DB")" != "$LIVE_ID" ]]; then
    log "ERROR: the live database changed during the run (another job wrote it); not swapping in this run's copy"
    return 1
  fi
  if ! market_compose run --rm -T "${MOUNT_ARGS[@]}" "$SERVICE_NAME" python -c "
import duckdb
con = duckdb.connect('/app/data/processed/prices_db.duckdb', read_only=True)
tables = {row[0] for row in con.execute('SHOW TABLES').fetchall()}
table = 'pokemon_prices' if 'pokemon_prices' in tables else 'prices'
rows, latest = con.execute(f'SELECT COUNT(*), MAX(date) FROM {table}').fetchone()
assert rows > 0, 'no price rows'
print(f'Copy checks out: {rows} price rows, latest {latest}')
" 2>&1 | tee -a "$LOG_DIR/daily_update.log"; then
    log "ERROR: the copy failed its check; not swapping it in (the site keeps the data it had)"
    return 1
  fi
  local extra
  # Expected extras, not swapped: .open (query_support's per-file links) and empty
  # tracking/visitors databases created when a step imports the web server's modules.
  extra="$(find "$NEXT_DIR" -mindepth 1 -maxdepth 1 ! -name prices_db.duckdb ! -name .open \
    ! -name tracking.sqlite3 ! -name visitors.sqlite3 -printf '%f ' 2>/dev/null)"
  [[ -z "$extra" ]] || log "Warning: the job also wrote $extra into its processed folder; those are not swapped in"
  chown --reference="$LIVE_DB" "$NEXT_DB" && chmod --reference="$LIVE_DB" "$NEXT_DB" || true
  mkdir -p "$PREV_DIR"
  # The previous file stays reachable for a rollback; linking over the older one frees it.
  ln -f "$LIVE_DB" "$PREV_DIR/prices_db.duckdb"
  # rename(2): the live name points at the new file in one step; the site's open file is
  # untouched until it reopens.
  mv -fT "$NEXT_DB" "$LIVE_DB"
  rm -rf "$NEXT_DIR"
  log "Swapped in the new price database; the site stayed up"
  # Wake the site so it reopens the new file now rather than on the next visitor.
  [[ -z "$DB_SWAP_HEALTH_URL" ]] || curl -s -o /dev/null --max-time 120 "$DB_SWAP_HEALTH_URL" || true
}
