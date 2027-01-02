#!/usr/bin/env python3
"""Pack each day of our own TCGCSV downloads into one file laid out like TCGCSV's old archive.

TCGCSV removed its daily price archive on 2026-12-31. From 2027 the monthly torrents carry our
own nightly downloads instead (owner, 2027-01-02, with CptSpaceToaster's OK). So that anyone's
tools for the old archive keep working, each day becomes one file in the same format:

    data/tcgcsv_snapshots/prices-<date>.ppmd.7z     solid 7z, PPMd, like the old archive
        <date>/<categoryId>/<groupId>/prices        each set's prices, byte-for-byte as served
    data/tcgcsv_snapshots/prices-<date>.json        which games the file holds (for the README)

The prices come from two nightly jobs, both dated by TCGCSV's last-updated.txt:

- the site's nightly update (Pokemon 3, Pokemon Japan 85, Lorcana 71), which keeps every day
  in data/extracted/prices-<date>.ppmd/<date>/<categoryId>/<groupId>/prices;
- the collect-only job (35 more card games), one data/tcgcsv_archive/<date>/
  tcgcsv-<date>-<categoryId>.tar.gz per game. Only its prices go in; its set lists and product
  lists are left out, as in the old archive (the torrent's product list gives the names).

Unlike the old archive these cover 38 of TCGplayer's 91 categories (the card games of real
size), so a file is a Poke6s rebuild, not TCGCSV's own file; the torrent's README says so.

A day's file is made once and never changed (like the archive's files, so a torrent of it
never needs rebuilding). Every file inside gets the day's midnight UTC as its time, so packing
the same downloads again gives the same bytes. Needs the 7z program (p7zip-full, on the host
and in the site's container). Standard library otherwise. Run by publish_monthly_torrent.py;
by hand:

    python3 scripts/torrents/pack_snapshot_days.py 2027-01-01 2027-01-31
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tarfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

ROOT = Path(os.environ.get("POKEMON_MOMENTUM_HOME") or Path(__file__).resolve().parents[2])
DATA = ROOT / "data"
EXTRACTED_DIR = DATA / "extracted"        # the site's nightly update (3, 85, 71)
COLLECTED_DIR = DATA / "tcgcsv_archive"   # the collect-only job (35 games)
SNAPSHOT_DIR = DATA / "tcgcsv_snapshots"  # the packed day files
SEVEN_ZIP = shutil.which("7z") or "7z"


def snapshot_path(day: date) -> Path:
    return SNAPSHOT_DIR / f"prices-{day.isoformat()}.ppmd.7z"


def has_sources(day: date) -> bool:
    """True if either nightly job saved anything for the day."""
    return (EXTRACTED_DIR / f"prices-{day.isoformat()}.ppmd" / day.isoformat()).is_dir() or \
        any((COLLECTED_DIR / day.isoformat()).glob("tcgcsv-*.tar.gz"))


def night_complete(day: date) -> bool:
    """True if both nightly jobs have run for the day (the check before a period's last day)."""
    return (EXTRACTED_DIR / f"prices-{day.isoformat()}.ppmd" / day.isoformat()).is_dir() and \
        any((COLLECTED_DIR / day.isoformat()).glob("tcgcsv-*.tar.gz"))


def _is_prices_path(parts: tuple[str, ...]) -> bool:
    """<categoryId>/<groupId>/prices with numeric ids: the only members packed (and no ../ tricks)."""
    return len(parts) == 3 and parts[0].isdigit() and parts[1].isdigit() and parts[2] == "prices"


def _gather(day: date, work: Path) -> list[int]:
    """Lay the day's prices out under work/<date>/ and return the game ids found."""
    target = work / day.isoformat()
    found: set[int] = set()
    # The collect-only job first: one tar.gz per game. Skip games whose file is damaged
    # (a half-written night); they're simply missing from that day.
    for archive in sorted((COLLECTED_DIR / day.isoformat()).glob("tcgcsv-*.tar.gz")):
        try:
            with tarfile.open(archive, "r:gz") as tar:
                members = [m for m in tar.getmembers() if m.isfile() and _is_prices_path(Path(m.name).parts)]
                for member in members:
                    out = target / member.name
                    out.parent.mkdir(parents=True, exist_ok=True)
                    with tar.extractfile(member) as source, out.open("wb") as sink:
                        shutil.copyfileobj(source, sink)
                    found.add(int(Path(member.name).parts[0]))
        except (tarfile.TarError, OSError, EOFError) as exc:
            print(f"  skipped damaged {archive.name}: {type(exc).__name__}", flush=True)
    # Then the site's games, unless the collector already had them that day.
    site = EXTRACTED_DIR / f"prices-{day.isoformat()}.ppmd" / day.isoformat()
    if site.is_dir():
        for category in sorted(p for p in site.iterdir() if p.is_dir() and p.name.isdigit()):
            if int(category.name) in found:
                continue
            for prices in sorted(category.glob("*/prices")):
                if not _is_prices_path(prices.relative_to(site).parts):
                    continue
                out = target / prices.relative_to(site)
                out.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(prices, out)
                found.add(int(category.name))
    return sorted(found)


def pack_day(day: date) -> dict | None:
    """Make prices-<day>.ppmd.7z unless it exists. Returns its sidecar (games, size), or None
    when neither nightly job saved anything for the day."""
    packed, sidecar = snapshot_path(day), snapshot_path(day).with_suffix("").with_suffix(".json")
    if packed.exists() and sidecar.exists():
        return json.loads(sidecar.read_text())
    if not has_sources(day):
        return None
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    work = SNAPSHOT_DIR / f".pack-{day.isoformat()}"
    shutil.rmtree(work, ignore_errors=True)
    partial = packed.with_name(packed.name + ".partial")
    partial.unlink(missing_ok=True)
    try:
        games = _gather(day, work)
        if not games:
            return None
        # Same time on every file and folder, so the same downloads always pack the same way.
        stamp = datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()
        for path in sorted(work.rglob("*"), reverse=True):
            os.utime(path, (stamp, stamp))
        # A sorted list of the files only: TCGCSV's files hold no folder entries, and a fixed
        # order keeps the bytes the same. -t7z -m0=PPMd -ms=on: solid PPMd, as TCGCSV made
        # them. -mtc=off -mta=off: keep only the modified time. -bd -bso0 -bsp0: quiet log.
        listing = work / "files.txt"
        listing.write_text("".join(f"{path.relative_to(work).as_posix()}\n"
                                   for path in sorted(work.rglob("prices"))))
        subprocess.run([SEVEN_ZIP, "a", "-t7z", "-m0=PPMd", "-ms=on", "-mtc=off", "-mta=off",
                        "-bd", "-bso0", "-bsp0", str(partial), f"@{listing.name}"],
                       cwd=work, check=True, capture_output=True)
        subprocess.run([SEVEN_ZIP, "t", "-bd", "-bso0", "-bsp0", str(partial)], check=True, capture_output=True)
    except subprocess.CalledProcessError as exc:
        partial.unlink(missing_ok=True)
        raise RuntimeError(f"7z failed on {day} (exit {exc.returncode})") from None
    finally:
        shutil.rmtree(work, ignore_errors=True)
    partial.rename(packed)
    info = {"day": day.isoformat(), "categories": games, "bytes": packed.stat().st_size}
    sidecar.write_text(json.dumps(info) + "\n")
    return info


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Pack days of our TCGCSV downloads into archive-style files.")
    parser.add_argument("first", type=date.fromisoformat)
    parser.add_argument("last", type=date.fromisoformat, nargs="?")
    args = parser.parse_args(argv)
    day, last = args.first, args.last or args.first
    while day <= last:
        info = pack_day(day)
        print(f"{day}: " + (f"{len(info['categories'])} games, {info['bytes'] / 1e6:.1f} MB" if info else "nothing saved"),
              flush=True)
        day += timedelta(days=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
