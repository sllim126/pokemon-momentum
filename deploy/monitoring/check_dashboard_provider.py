#!/usr/bin/env python3
"""The check behind switch_dashboard_provider.sh (check, and after apply and rollback).

Usage (as root, for Grafana's files; the system Python, which has PyYAML):
  check_dashboard_provider.py <provider dir> <Pokemon JSON dir> <Home lab JSON dir> <grafana.db>
                              <grafana.log> <since: epoch seconds of Grafana's latest start>
                              [<health URL>]

Exit 0 and one "Check passed" line when all is right; otherwise exit 1 with every problem:
  - Grafana doesn't answer its health URL;
  - a provider name ("pokemon-momentum", "homelab") isn't in exactly one provider file;
  - the Pokemon folder doesn't hold 5 dashboards, or the Home lab folder holds none;
  - a dashboard UID from either folder isn't provisioned exactly once, by its own provider;
  - any UID is provisioned more than once;
  - Grafana's log has a provisioning error since `since`.
Tested in tests/test_monitoring_install.py with a fake grafana.db.
"""
import json, re, sqlite3, sys, urllib.request
import yaml
from datetime import datetime
from pathlib import Path
prov_dir, dest, homelab_dir, db, log, since = sys.argv[1:7]
health_url = sys.argv[7] if len(sys.argv) > 7 else "http://localhost:3000/api/health"
problems = []
try:
    urllib.request.urlopen(health_url, timeout=5).read()
except (OSError, ValueError) as err:
    problems.append(f"Grafana does not answer /api/health: {err}")
# Each provider name in exactly one provider file (Grafana reads *.yml and *.yaml only).

seen = {}
for f in sorted(list(Path(prov_dir).glob("*.yml")) + list(Path(prov_dir).glob("*.yaml"))):
    for p in (yaml.safe_load(f.read_text()) or {}).get("providers") or []:
        seen.setdefault(p["name"], []).append(f.name)
for name in ("pokemon-momentum", "homelab"):
    if len(seen.get(name, [])) != 1:
        problems.append(f"provider {name!r} is in {seen.get(name, [])}, expected exactly one file")
# Who owns each dashboard.
def uids(folder):
    out = {}
    for f in sorted(Path(folder).glob("*.json")):
        out[json.loads(f.read_text())["uid"]] = f.name
    return out
expected = {"pokemon-momentum": uids(dest), "homelab": uids(homelab_dir)}
if len(expected["pokemon-momentum"]) != 5:
    problems.append(f"{dest} has {len(expected['pokemon-momentum'])} dashboards, expected 5")
if not expected["homelab"]:
    problems.append(f"no Home lab dashboards found in {homelab_dir}")
con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
rows = con.execute("SELECT d.uid, p.name FROM dashboard_provisioning p JOIN dashboard d ON d.id = p.dashboard_id").fetchall()
owners = {}
for uid, name in rows:
    owners.setdefault(uid, []).append(name)
for provider, wanted in expected.items():
    for uid, fname in wanted.items():
        got = owners.get(uid, [])
        if got != [provider]:
            problems.append(f"dashboard {uid} ({fname}) is provisioned by {got}, expected [{provider!r}]")
for uid, got in owners.items():
    if len(got) > 1:
        problems.append(f"dashboard {uid} is provisioned {len(got)} times: {got}")
# Provisioning errors in Grafana's log since its latest start (logfmt lines carry t=<time>).
# A line whose time can't be read counts, to be safe.
def logged_at(line):
    m = re.search(r"\bt=(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\S*?(Z|[+-]\d\d:?\d\d)?(?:\s|$)", line)
    if not m:
        return None
    tz = (m.group(2) or "Z").replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(m.group(1) + tz).timestamp()
    except ValueError:
        return None
try:
    lines = Path(log).read_text(errors="replace").splitlines()
    errors = [l for l in lines if "level=error" in l and "provisioning" in l
              and (logged_at(l) is None or logged_at(l) >= int(since))]
    problems += [f"Grafana log: {l[:300]}" for l in errors[:5]]
except OSError as err:
    problems.append(f"cannot read {log}: {err}")
counts = {k: len(v) for k, v in expected.items()}
if problems:
    print("CHECK FAILED:")
    for p in problems:
        print("  -", p)
    sys.exit(1)
print(f"Check passed: {counts['pokemon-momentum']} Pokemon and {counts['homelab']} Home lab dashboards, each provisioned once by its own provider; no provisioning errors.")
