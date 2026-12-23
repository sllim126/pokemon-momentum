"""Guards for the Grafana dashboard set-up after the home-lab hand-over (2026-12-23).

Grafana reads the five Pokemon dashboards from a copied folder (filled by
deploy/monitoring/install_dashboards.sh), not from a git checkout, and this repository no longer
installs the shared data sources or starts the shared exporter containers. These checks keep it
that way, and run install_dashboards.sh against a temporary folder.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
MON = ROOT / "deploy" / "monitoring"
COPIED = "/var/lib/grafana/dashboards/pokemon-momentum"


def _code(path: Path) -> str:
    """The script without its comment lines (comments may describe what it no longer does)."""
    return "\n".join(l for l in path.read_text().splitlines() if not l.lstrip().startswith("#"))


def test_provider_is_pokemon_only_and_reads_the_copied_folder():
    providers = yaml.safe_load((MON / "grafana" / "provisioning" / "dashboards.yml").read_text())["providers"]
    assert [p["name"] for p in providers] == ["pokemon-momentum"]
    assert providers[0]["folder"] == "Pokemon Momentum"
    assert providers[0]["options"]["path"] == COPIED


def test_installer_leaves_shared_parts_alone():
    code = _code(MON / "install.sh")
    assert "datasources" not in code, "install.sh must not install the shared data sources"
    assert "docker compose" not in code and "docker-compose" not in code, \
        "install.sh must not start the shared exporter containers"
    assert "homelab.yml" in code, "install.sh must not replace the provider before the switch"


def test_scripts_parse():
    for name in ("install.sh", "install_dashboards.sh", "switch_dashboard_provider.sh"):
        subprocess.run(["bash", "-n", str(MON / name)], check=True)


def test_deploy_copies_the_dashboards_from_the_clone():
    code = _code(ROOT / "deploy" / "update_market.sh")
    assert '"$MARKET/deploy/monitoring/install_dashboards.sh"' in code


def _run(src: Path, dest: Path) -> subprocess.CompletedProcess:
    env = {**os.environ, "GRAFANA_POKEMON_DIR": str(dest)}
    return subprocess.run(["bash", str(MON / "install_dashboards.sh"), str(src)],
                          env=env, capture_output=True, text=True)


def test_install_dashboards_copies_updates_and_retires(tmp_path):
    src, dest = tmp_path / "src", tmp_path / "dest"
    src.mkdir(); dest.mkdir()
    (src / "a.json").write_text("{}"); (src / "b.json").write_text("{}")
    (dest / "old.json").write_text("{}"); (dest / "notes.txt").write_text("keep")
    result = _run(src, dest)
    assert result.returncode == 0, result.stderr
    assert sorted(p.name for p in dest.iterdir()) == ["a.json", "b.json", "notes.txt"]
    assert "2 in place (2 updated, 1 removed)" in result.stdout
    (src / "a.json").write_text('{"v": 2}')
    result = _run(src, dest)
    assert "(1 updated, 0 removed)" in result.stdout
    assert (dest / "a.json").read_text() == '{"v": 2}'


def test_install_dashboards_skips_without_the_folder_and_never_empties_it(tmp_path):
    src = tmp_path / "src"; src.mkdir()
    result = _run(src, tmp_path / "missing")
    assert result.returncode == 0 and "skipped" in result.stdout
    dest = tmp_path / "dest"; dest.mkdir(); (dest / "a.json").write_text("{}")
    result = _run(src, dest)  # empty source: refuse rather than remove every dashboard
    assert result.returncode == 1
    assert (dest / "a.json").exists()
