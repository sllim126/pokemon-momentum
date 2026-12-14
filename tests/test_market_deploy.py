"""Guards for the market site's deploy set-up (deploy/update_market.sh, docs/operator_runbook.txt).

The live site runs from its own clone (MARKET_CODE_DIR) so branch switches in the repo folder
don't change it. These checks catch the two easy ways to undo that by accident: a job script
calling plain `docker-compose` (which would rebuild the live container from whatever branch the
repo folder has checked out), and the compose file losing the clone or the shared data mounts.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PIPELINE = ROOT / "scripts" / "pipeline"


def test_job_scripts_use_market_compose():
    for script in sorted(PIPELINE.glob("run_*_host.sh")):
        text = script.read_text()
        code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
        # Plain `docker-compose <cmd>` as a command (not inside an echo'd message).
        calls = re.findall(r"^\s*(?:if !\s+)?docker-compose\s", code, re.M)
        assert not calls, f"{script.name} calls docker-compose directly; use market_compose"
        if "market_compose" in code:
            assert "market_compose.sh" in code, f"{script.name} uses market_compose without sourcing it"


def test_compose_mounts_clone_and_shared_folders():
    text = (ROOT / "docker-compose.yml").read_text()
    service = text.split("\n  storefront:")[0]
    assert "${MARKET_CODE_DIR:-.}:/app" in service
    for mount in ("./data:/app/data", "./logs:/app/logs", "./output:/app/output",
                  "./TCG Placeholders:/app/TCG Placeholders", "/dev/null:/app/.env:ro"):
        assert mount in service, f"market service lost the {mount} mount"


def test_systemd_units_run_the_clone_scripts():
    for unit in sorted((ROOT / "deploy" / "systemd").glob("*.service")):
        exec_start = [l for l in unit.read_text().splitlines() if l.startswith("ExecStart=")]
        assert exec_start and exec_start[0].startswith("ExecStart=/home/adam/poke6s-market/"), unit.name


# Host-side scripts run from the live clones but work on the repo folder's data (2026-12-14).
HOST_PYTHON = [
    "scripts/monitoring/collect_status.py",
    "scripts/monitoring/search_console.py",  # imported by collect_status
    "scripts/pipeline/notify_discord.py",
    "scripts/utilities/post_weekly_discord.py",
    "scripts/utilities/update_market_dns.py",
    "scripts/torrents/publish_monthly_torrent.py",
    "storefront/tools/reprice.py",
    "storefront/tools/backup_store.py",
]


def test_host_python_scripts_read_pokemon_momentum_home():
    for name in HOST_PYTHON:
        text = (ROOT / name).read_text()
        assert 'os.environ.get("POKEMON_MOMENTUM_HOME")' in text, f"{name} ignores POKEMON_MOMENTUM_HOME"


def test_job_scripts_take_code_from_their_own_checkout():
    for script in sorted(PIPELINE.glob("run_*_host.sh")):
        text = script.read_text()
        assert '"$ROOT/scripts/' not in text and '"$ROOT/storefront/' not in text, \
            f"{script.name} runs code from the repo folder; use $CODE (or the store clone)"
        assert 'export POKEMON_MOMENTUM_HOME="$ROOT"' in text, script.name


def test_crontab_runs_host_code_from_the_clones():
    lines = [l for l in (ROOT / "deploy" / "crontab.txt").read_text().splitlines()
             if l.strip() and not l.startswith("#")]
    assert "POKEMON_MOMENTUM_HOME=/opt/pokemon-momentum" in lines
    for line in lines:
        # Host commands (python3 or a .sh after "--") must use absolute clone paths. Commands run
        # inside the container (docker-compose exec ... python scripts/...) are /app paths: fine.
        host_part = line.split("docker-compose exec")[0]
        for path in re.findall(r"(?:python3|--)\s+((?:scripts|storefront)/\S+)", host_part):
            raise AssertionError(f"relative host path {path} in crontab line: {line[:80]}")
