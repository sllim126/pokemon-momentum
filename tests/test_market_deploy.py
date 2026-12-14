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
