"""scripts/pipeline/db_copy_swap.sh: the copy and swap the nightly update and the Monday
placeholder refresh use to write the price database while the site stays up.

Each test sources the file in bash against a small DuckDB file in a temporary folder. A stand-in
market_compose records what it was asked and runs swap_in's check with python on the host, with
the copy's mount path put in place of /app/data/processed.
"""

import shutil
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
import tempfile

import duckdb

LIB = Path(__file__).resolve().parents[1] / "scripts" / "pipeline" / "db_copy_swap.sh"

# $1 is the job body run after sourcing the file; stdout is the calls log plus the result.
HARNESS = textwrap.dedent(
    """
    set -euo pipefail
    ROOT="$TEST_ROOT"; LOG_DIR="$ROOT/logs"; SERVICE_NAME=pokemon-momentum
    mkdir -p "$LOG_DIR"
    log() { echo "LOG $*" >> "$LOG_DIR/daily_update.log"; }
    market_compose() {
      echo "$*" >> "$ROOT/compose_calls.txt"
      if [[ "$1" == run ]]; then
        local src="" code=""
        while [[ $# -gt 0 ]]; do
          case "$1" in
            -v) src="${2%%:*}"; shift 2 ;;
            -c) code="$2"; shift 2 ;;
            *) shift ;;
          esac
        done
        "$PYTHON" -c "${code//\\/app\\/data\\/processed/$src}"
      fi
    }
    DB_SWAP_HEALTH_URL=""
    SPARE_BYTES=0
    source "$LIB"
    """
)


class DbCopySwapTests(unittest.TestCase):
    def setUp(self):
        if shutil.which("bash") is None:
            self.skipTest("bash not available")
        self.root = Path(tempfile.mkdtemp())
        (self.root / "data" / "processed").mkdir(parents=True)
        self.live = self.root / "data" / "processed" / "prices_db.duckdb"
        con = duckdb.connect(str(self.live))
        con.execute("CREATE TABLE pokemon_prices (date DATE, productId INT)")
        con.execute("INSERT INTO pokemon_prices VALUES ('2027-01-01', 1)")
        con.close()

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def run_job(self, body, **env):
        full_env = {"PATH": "/usr/bin:/bin", "TEST_ROOT": str(self.root), "LIB": str(LIB),
                    "PYTHON": sys.executable, **env}
        return subprocess.run(["bash", "-c", HARNESS + body], env=full_env,
                              capture_output=True, text=True)

    def rows(self, path):
        con = duckdb.connect(str(path), read_only=True)
        try:
            return con.execute("SELECT COUNT(*) FROM pokemon_prices").fetchone()[0]
        finally:
            con.close()

    def calls(self):
        path = self.root / "compose_calls.txt"
        return path.read_text() if path.exists() else ""

    def test_copy_is_written_then_swapped_in_and_old_file_kept(self):
        # The job's write goes to the copy; the swap puts it live and keeps the old one.
        body = """
        prepare_copy
        [[ "$SWAP_PENDING" == 1 && "${MOUNT_ARGS[1]}" == "$NEXT_DIR:/app/data/processed" ]]
        "$PYTHON" -c "import duckdb; duckdb.connect('$NEXT_DB').execute(\\"INSERT INTO pokemon_prices VALUES ('2027-01-02', 2)\\")"
        swap_in
        echo "stopped=$SITE_STOPPED"
        """
        result = self.run_job(body)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stopped=0", result.stdout)
        self.assertEqual(self.rows(self.live), 2)
        self.assertEqual(self.rows(self.root / "data" / "processed_prev" / "prices_db.duckdb"), 1)
        self.assertFalse((self.root / "data" / "processed_next").exists())
        self.assertNotIn("stop", self.calls())

    def test_no_swap_when_live_file_changed_during_the_run(self):
        # Another job wrote the live file meanwhile: keep it, don't overwrite with this copy.
        body = """
        prepare_copy
        sleep 1.1; touch "$LIVE_DB"
        if swap_in; then echo swapped; else echo refused; fi
        """
        result = self.run_job(body)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("refused", result.stdout)
        self.assertIn("live database changed", (self.root / "logs" / "daily_update.log").read_text())
        self.assertFalse((self.root / "data" / "processed_prev").exists())

    def test_no_swap_when_copy_has_unfinished_write_ahead_log(self):
        body = """
        prepare_copy
        touch "$NEXT_DB.wal"
        if swap_in; then echo swapped; else echo refused; fi
        """
        result = self.run_job(body)
        self.assertIn("refused", result.stdout)
        self.assertEqual(self.rows(self.live), 1)

    def test_swap_off_stops_the_site_instead(self):
        # SWAP=0 (or no room for a copy): the old way, stop the site and write the live file.
        result = self.run_job('prepare_copy; echo "stopped=$SITE_STOPPED pending=$SWAP_PENDING"', SWAP="0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stopped=1 pending=0", result.stdout)
        self.assertIn("stop pokemon-momentum", self.calls())

    def test_live_write_ahead_log_falls_back_to_stopping(self):
        (self.root / "data" / "processed" / "prices_db.duckdb.wal").touch()
        result = self.run_job('prepare_copy; echo "stopped=$SITE_STOPPED"')
        self.assertIn("stopped=1", result.stdout)


class ScriptsUseTheSharedCopyTests(unittest.TestCase):
    def test_both_jobs_source_it_and_parse(self):
        pipeline = LIB.parent
        for name in ("run_daily_update_host.sh", "run_metadata_placeholder_refresh_host.sh"):
            text = (pipeline / name).read_text()
            self.assertIn('/db_copy_swap.sh"', text, name)
            self.assertIn("prepare_copy", text, name)
            self.assertNotIn("market_compose stop", text, name)  # only the shared fallback stops
            subprocess.run(["bash", "-n", str(pipeline / name)], check=True)


if __name__ == "__main__":
    unittest.main()
