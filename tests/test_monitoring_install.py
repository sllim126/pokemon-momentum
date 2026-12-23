"""Guards for the Grafana dashboard set-up after the home-lab hand-over (2026-12-23).

Grafana reads the five Pokemon dashboards from a copied folder (filled by
deploy/monitoring/install_dashboards.sh), not from a git checkout, and this repository no longer
installs the shared data sources or starts the shared exporter containers. These checks keep it
that way, and run install_dashboards.sh against a temporary folder.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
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


def test_expected_dashboards_match_the_build_output():
    """install_dashboards.sh refuses anything but its EXPECTED set, so keep it in step."""
    text = (MON / "install_dashboards.sh").read_text()
    expected = text.split("EXPECTED=(", 1)[1].split(")", 1)[0].split()
    built = sorted(p.stem for p in (MON / "grafana" / "dashboards").glob("*.json"))
    assert sorted(expected) == built


def test_deploy_copies_the_dashboards_from_the_clone():
    code = _code(ROOT / "deploy" / "update_market.sh")
    assert '"$MARKET/deploy/monitoring/install_dashboards.sh"' in code


POKEMON = {"jobs_and_work": "momentum-jobs", "overview": "momentum-overview", "store": "momentum-store",
           "visitors": "momentum-visitors", "website": "momentum-website"}
HOMELAB = {"network": "h-net", "proxmox": "h-pve", "servers": "h-srv", "slowheim": "h-game"}
COMBINED = """apiVersion: 1
providers:
  - name: pokemon-momentum
    folder: Pokemon Momentum
    type: file
    options:
      path: /opt/checkout/dashboards
  - name: homelab
    folder: Home lab
    type: file
    allowUiUpdates: true
    updateIntervalSeconds: 30
    options:
      path: /var/lib/grafana/dashboards/homelab
"""


def _write_boards(folder: Path, boards: dict[str, str]) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name, uid in boards.items():
        (folder / f"{name}.json").write_text(json.dumps({"uid": uid, "title": name}))


def _env(tmp: Path, **extra) -> dict:
    return {**os.environ, "SWITCH_TEST_PY3": sys.executable, "DASHBOARD_BACKUP_DIR": str(tmp / "previous"), **extra}


def _run_install(src: Path, dest: Path, *flags: str) -> subprocess.CompletedProcess:
    return subprocess.run(["bash", str(MON / "install_dashboards.sh"), *flags, str(src)],
                          env=_env(dest.parent, GRAFANA_POKEMON_DIR=str(dest)), capture_output=True, text=True)


def test_install_dashboards_copies_keeps_previous_and_retires(tmp_path):
    src, dest = tmp_path / "src", tmp_path / "dest"
    _write_boards(src, POKEMON)
    _write_boards(dest, {"overview": "momentum-overview", "retired": "old-uid"})
    (dest / "notes.txt").write_text("keep")
    result = _run_install(src, dest)
    assert result.returncode == 0, result.stderr
    assert sorted(p.name for p in dest.iterdir()) == sorted([f"{n}.json" for n in POKEMON] + ["notes.txt"])
    assert "(4 updated, 1 removed)" in result.stdout  # overview.json was already the same
    assert sorted(p.name for p in (tmp_path / "previous").iterdir()) == ["overview.json", "retired.json"]


def test_install_dashboards_partial_or_broken_source_changes_nothing(tmp_path):
    dest = tmp_path / "dest"
    _write_boards(dest, POKEMON)
    before = {p.name: p.read_text() for p in dest.iterdir()}
    partial = tmp_path / "partial"
    _write_boards(partial, {k: v for k, v in POKEMON.items() if k != "store"})
    broken = tmp_path / "broken"
    _write_boards(broken, POKEMON)
    (broken / "store.json").write_text("{not json")
    dupe = tmp_path / "dupe"
    _write_boards(dupe, {**POKEMON, "store": "momentum-overview"})
    for src in (partial, broken, dupe, tmp_path / "empty"):
        result = _run_install(src, dest)
        assert result.returncode == 1, src
        assert {p.name: p.read_text() for p in dest.iterdir()} == before, src


def test_install_dashboards_missing_folder_skips_unless_strict(tmp_path):
    src = tmp_path / "src"
    _write_boards(src, POKEMON)
    assert "skipped" in _run_install(src, tmp_path / "missing").stdout
    assert _run_install(src, tmp_path / "missing", "--strict").returncode == 1


# ---------- switch_dashboard_provider.sh, in a temporary root with stand-in sudo/systemctl ----------

def _fake_root(tmp: Path, owners: list[tuple[str, str]] | None = None) -> dict:
    root = tmp / "root"
    prov = root / "etc/grafana/provisioning/dashboards"
    prov.mkdir(parents=True)
    (prov / "pokemon-momentum.yml").write_text(COMBINED)
    (prov / "isi.yml").write_text("apiVersion: 1\nproviders:\n  - name: isi\n    folder: ISI\n    type: file\n    options: {path: /x}\n")
    _write_boards(root / "var/lib/grafana/dashboards/homelab", HOMELAB)
    (root / "var/backups").mkdir(parents=True)
    (root / "var/log/grafana").mkdir(parents=True)
    (root / "var/log/grafana/grafana.log").write_text("")
    if owners is None:
        owners = [(uid, "pokemon-momentum") for uid in POKEMON.values()] + [(uid, "homelab") for uid in HOMELAB.values()]
    con = sqlite3.connect(root / "var/lib/grafana/grafana.db")
    con.execute("CREATE TABLE dashboard (id INTEGER, uid TEXT)")
    con.execute("CREATE TABLE dashboard_provisioning (dashboard_id INTEGER, name TEXT)")
    for i, (uid, name) in enumerate(owners):
        con.execute("INSERT INTO dashboard VALUES (?, ?)", (i, uid))
        con.execute("INSERT INTO dashboard_provisioning VALUES (?, ?)", (i, name))
    con.commit(); con.close()
    src = tmp / "built"
    _write_boards(src, POKEMON)
    health = tmp / "health"
    health.write_text("{}")
    # Stand-ins: sudo runs the command as the test user (install drops -o/-g); systemctl
    # "restarts" by recording a start time that `show` reports.
    bin_dir = tmp / "bin"
    bin_dir.mkdir()
    (bin_dir / "sudo").write_text("""#!/bin/bash
if [ "$1" = install ]; then shift; a=(); while [ $# -gt 0 ]; do case $1 in -o|-g) shift 2;; *) a+=("$1"); shift;; esac; done; exec install "${a[@]}"; fi
exec "$@"
""")
    (bin_dir / "systemctl").write_text(f"""#!/bin/bash
case "$1" in
  restart) date -u '+%a %F %T UTC' > {tmp}/started ;;
  show) cat {tmp}/started 2>/dev/null || echo 'Mon 2026-01-05 00:00:00 UTC' ;;
esac
""")
    for f in bin_dir.iterdir():
        f.chmod(0o755)
    return _env(tmp, SWITCH_TEST_ROOT=str(root), SWITCH_TEST_DASH_SRC=str(src),
                SWITCH_TEST_HEALTH_URL=health.as_uri(), SWITCH_TEST_TRIES="2", SWITCH_TEST_SLEEP="0",
                PATH=f"{bin_dir}:{os.environ['PATH']}")


def _switch(env: dict, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["bash", str(MON / "switch_dashboard_provider.sh"), *args],
                          env=env, capture_output=True, text=True)


def _providers(env: dict) -> dict[str, list[str]]:
    prov = Path(env["SWITCH_TEST_ROOT"]) / "etc/grafana/provisioning/dashboards"
    out = {}  # as Grafana reads them: *.yml and *.yaml only (staged .<name>.yml.new files are ignored)
    for f in sorted([*prov.glob("*.yml"), *prov.glob("*.yaml")]):
        for p in (yaml.safe_load(f.read_text()) or {}).get("providers", []):
            out.setdefault(p["name"], []).append(f.name)
    return out


def test_switch_apply_then_rollback(tmp_path):
    env = _fake_root(tmp_path)
    root = Path(env["SWITCH_TEST_ROOT"])
    result = _switch(env, "apply")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Check passed: 5 Pokemon and 4 Home lab" in result.stdout
    assert _providers(env) == {"homelab": ["homelab.yml"], "isi": ["isi.yml"], "pokemon-momentum": ["pokemon-momentum.yml"]}
    homelab = yaml.safe_load((root / "etc/grafana/provisioning/dashboards/homelab.yml").read_text())["providers"]
    assert homelab == yaml.safe_load(COMBINED)["providers"][1:]  # the live entry, unchanged
    live = yaml.safe_load((root / "etc/grafana/provisioning/dashboards/pokemon-momentum.yml").read_text())
    assert live["providers"][0]["options"]["path"] == COPIED  # the repo's Pokemon-only file
    assert len(list((root / "var/lib/grafana/dashboards/pokemon-momentum").glob("*.json"))) == 5
    assert _switch(env, "apply").returncode == 1  # refuses to run twice
    result = _switch(env, "rollback")  # finds the backup on its own
    assert result.returncode == 0, result.stdout + result.stderr
    assert (root / "etc/grafana/provisioning/dashboards/pokemon-momentum.yml").read_text() == COMBINED
    assert not (root / "etc/grafana/provisioning/dashboards/homelab.yml").exists()


def test_switch_partial_build_changes_no_provider(tmp_path):
    env = _fake_root(tmp_path)
    (Path(env["SWITCH_TEST_DASH_SRC"]) / "store.json").unlink()
    result = _switch(env, "apply")
    assert result.returncode == 1
    assert "Restored the setup from before apply" in result.stderr
    prov = Path(env["SWITCH_TEST_ROOT"]) / "etc/grafana/provisioning/dashboards"
    assert (prov / "pokemon-momentum.yml").read_text() == COMBINED
    assert sorted(p.name for p in prov.iterdir()) == ["isi.yml", "pokemon-momentum.yml"]


def test_switch_failure_while_staging_restores_one_coherent_setup(tmp_path):
    env = _fake_root(tmp_path)
    env["SWITCH_TEST_PROVIDER_SRC"] = str(tmp_path / "missing.yml")  # step 4 fails after homelab is staged
    result = _switch(env, "apply")
    assert result.returncode == 1 and "Restored" in result.stderr
    prov = Path(env["SWITCH_TEST_ROOT"]) / "etc/grafana/provisioning/dashboards"
    assert sorted(p.name for p in prov.iterdir()) == ["isi.yml", "pokemon-momentum.yml"]
    assert (prov / "pokemon-momentum.yml").read_text() == COMBINED


def test_switch_hard_kill_between_renames_is_refused_then_rolled_back(tmp_path):
    env = _fake_root(tmp_path)
    assert _switch(env, "apply").returncode == 0
    prov = Path(env["SWITCH_TEST_ROOT"]) / "etc/grafana/provisioning/dashboards"
    # What a kill -9 between the two renames leaves: Pokemon-only live file, homelab still staged.
    (prov / "homelab.yml").rename(prov / ".homelab.yml.new")
    assert "homelab" not in _providers(env)  # never two Home lab providers
    result = _switch(env, "apply")
    assert result.returncode == 1 and "rollback" in result.stderr
    check = _switch(env, "check")
    assert check.returncode == 1 and "provider 'homelab'" in check.stdout
    assert _switch(env, "rollback").returncode == 0
    assert sorted(p.name for p in prov.iterdir()) == ["isi.yml", "pokemon-momentum.yml"]
    assert (prov / "pokemon-momentum.yml").read_text() == COMBINED


def test_check_fails_on_wrong_owner_duplicates_and_log_errors(tmp_path):
    owners = [(uid, "pokemon-momentum") for uid in POKEMON.values()] + [(uid, "homelab") for uid in HOMELAB.values()]
    env = _fake_root(tmp_path, owners=owners + [("h-net", "pokemon-momentum")])
    result = _switch(env, "apply")
    assert result.returncode == 1  # switched, but the check fails: nothing undone automatically
    assert "h-net" in result.stdout and "rollback" in result.stderr
    env = _fake_root(tmp_path / "b")
    log = Path(env["SWITCH_TEST_ROOT"]) / "var/log/grafana/grafana.log"
    log.write_text('logger=provisioning.dashboard t=2026-01-01T00:00:00Z level=error msg="old, before the start"\n')
    assert _switch(env, "check").returncode == 0
    log.write_text('logger=provisioning.dashboard t=2099-01-01T00:00:00.1+00:00 level=error msg="failed to load"\n')
    result = _switch(env, "check")
    assert result.returncode == 1 and "failed to load" in result.stdout
    env = _fake_root(tmp_path / "c")
    env["SWITCH_TEST_HEALTH_URL"] = "http://127.0.0.1:9/api/health"
    result = _switch(env, "check")
    assert result.returncode == 1 and "does not answer" in result.stdout
