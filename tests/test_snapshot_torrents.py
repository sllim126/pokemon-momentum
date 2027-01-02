"""Torrents of our own downloads, from 2027 (TCGCSV removed its archive on 2026-12-31).

pack_snapshot_days.py turns a night's downloads into one archive-style prices-<date>.ppmd.7z;
the monthly job packs a month's days and builds tcgcsv-snapshots-<month>. These tests pack
real files with 7z (p7zip-full is in the site's image); the build, share copy, qBittorrent and
email steps are the same as for the archive torrents (see test_monthly_torrent.py).
"""

import io
import json
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

from scripts.torrents import pack_snapshot_days as pack
from scripts.torrents import publish_monthly_torrent as job

DAY = date(2027, 1, 1)


def add(tar: tarfile.TarFile, name: str, body: bytes) -> None:
    info = tarfile.TarInfo(name)
    info.size = len(body)
    tar.addfile(info, io.BytesIO(body))


class Folders:
    """A throwaway data folder with the three places the packer reads and writes."""

    def __init__(self, root: Path):
        self.extracted, self.collected, self.snapshots = root / "extracted", root / "tcgcsv_archive", root / "tcgcsv_snapshots"
        self.patches = [mock.patch.object(pack, "EXTRACTED_DIR", self.extracted),
                        mock.patch.object(pack, "COLLECTED_DIR", self.collected),
                        mock.patch.object(pack, "SNAPSHOT_DIR", self.snapshots)]

    def __enter__(self):
        for patch in self.patches:
            patch.start()
        return self

    def __exit__(self, *exc):
        for patch in self.patches:
            patch.stop()

    def site_night(self, day: date, category: int, groups: dict[int, bytes]) -> None:
        for group, body in groups.items():
            path = self.extracted / f"prices-{day.isoformat()}.ppmd" / day.isoformat() / str(category) / str(group) / "prices"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)

    def collect_night(self, day: date, category: int, groups: dict[int, bytes]) -> None:
        folder = self.collected / day.isoformat()
        folder.mkdir(parents=True, exist_ok=True)
        with tarfile.open(folder / f"tcgcsv-{day.isoformat()}-{category}.tar.gz", "w:gz") as tar:
            add(tar, f"{category}/groups", b'{"results": []}')
            for group, body in groups.items():
                add(tar, f"{category}/{group}/prices", body)
                add(tar, f"{category}/{group}/products", b"product names")


@unittest.skipUnless(shutil.which("7z"), "needs the 7z program (p7zip-full)")
class PackTests(unittest.TestCase):
    def test_day_file_holds_only_prices_in_the_archive_layout(self):
        with tempfile.TemporaryDirectory() as root, Folders(Path(root)) as data:
            data.site_night(DAY, 3, {1367: b'{"pokemon": 1}'})
            data.collect_night(DAY, 1, {10: b'{"magic": 10}', 11: b'{"magic": 11}'})
            info = pack.pack_day(DAY)
            self.assertEqual(info["categories"], [1, 3])
            listing = subprocess.run(["7z", "l", "-slt", str(pack.snapshot_path(DAY))],
                                     capture_output=True, text=True, check=True).stdout
            names = sorted(line.split(" = ", 1)[1] for line in listing.splitlines() if line.startswith("Path = 2027"))
            # Only prices files, no folder entries, no set lists or product lists.
            self.assertEqual(names, ["2027-01-01/1/10/prices", "2027-01-01/1/11/prices", "2027-01-01/3/1367/prices"])
            self.assertIn("Method = PPMD", listing)
            out = Path(root) / "out"
            subprocess.run(["7z", "x", f"-o{out}", "-bd", "-bso0", str(pack.snapshot_path(DAY))], check=True)
            self.assertEqual((out / "2027-01-01/1/10/prices").read_bytes(), b'{"magic": 10}')
            self.assertEqual((out / "2027-01-01/3/1367/prices").read_bytes(), b'{"pokemon": 1}')

    def test_same_downloads_pack_to_the_same_bytes(self):
        with tempfile.TemporaryDirectory() as root, Folders(Path(root)) as data:
            data.site_night(DAY, 85, {5: b"jp"})
            data.collect_night(DAY, 2, {7: b"ygo"})
            pack.pack_day(DAY)
            first = pack.snapshot_path(DAY).read_bytes()
            for made in data.snapshots.glob("prices-*"):
                made.unlink()
            pack.pack_day(DAY)
            self.assertEqual(pack.snapshot_path(DAY).read_bytes(), first)

    def test_a_packed_day_is_never_redone_and_an_empty_night_is_none(self):
        with tempfile.TemporaryDirectory() as root, Folders(Path(root)) as data:
            self.assertIsNone(pack.pack_day(DAY))
            data.collect_night(DAY, 1, {1: b"a"})
            pack.pack_day(DAY)
            before = pack.snapshot_path(DAY).stat().st_mtime_ns
            data.site_night(DAY, 3, {1: b"late"})   # arrives after packing: the file stays as it was
            self.assertEqual(pack.pack_day(DAY)["categories"], [1])
            self.assertEqual(pack.snapshot_path(DAY).stat().st_mtime_ns, before)

    def test_damaged_game_file_is_skipped_not_fatal(self):
        with tempfile.TemporaryDirectory() as root, Folders(Path(root)) as data:
            data.collect_night(DAY, 1, {1: b"a"})
            (data.collected / DAY.isoformat() / "tcgcsv-2027-01-01-2.tar.gz").write_bytes(b"half a file")
            with mock.patch("builtins.print"):
                self.assertEqual(pack.pack_day(DAY)["categories"], [1])


class SnapshotMonthTests(unittest.TestCase):
    """From 2027 the monthly job builds tcgcsv-snapshots-* from our own downloads."""

    def test_names(self):
        self.assertEqual(job.torrent_name("2027-01"), "tcgcsv-snapshots-2027-01")
        self.assertEqual(job.torrent_name("2027-12"), "tcgcsv-snapshots-2027")
        self.assertEqual(job.torrent_name("2026-11"), "tcgcsv-archive-2026-11")

    def test_waits_only_for_the_last_night_and_leaves_out_missed_ones(self):
        with tempfile.TemporaryDirectory() as root, Folders(Path(root)) as data:
            for day in job.period_days("2027-01"):
                if day.day != 10:   # the 10th was missed for good
                    data.site_night(day, 3, {1: b"p"})
            # The 31st's collect-only run hasn't happened yet: wait for it.
            self.assertEqual(job.missing_days("2027-01"), [date(2027, 1, 31)])
            data.collect_night(date(2027, 1, 31), 1, {1: b"m"})
            self.assertEqual(job.missing_days("2027-01"), [])
            self.assertEqual(job.unpublished_days("2027-01"), [date(2027, 1, 10)])

    def test_build_asks_for_snapshots(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(job, "TORRENTS_DIR", Path(folder)), \
                mock.patch.object(job.subprocess, "run") as run, mock.patch.object(job, "log"):
            run.return_value = mock.Mock(returncode=1, stdout="", stderr="")
            with self.assertRaises(job.Failed):
                job.build("2027-01", "tcgcsv-snapshots-2027-01", allow_gaps=True)
        self.assertIn("build_archive_torrent.py --month 2027-01 --snapshots --allow-gaps ", run.call_args.args[0][-1])

    def test_post_counts_games_and_names_gaps(self):
        with tempfile.TemporaryDirectory() as root, Folders(Path(root)) as data:
            data.snapshots.mkdir()
            (data.snapshots / "prices-2027-01-01.json").write_text(json.dumps({"categories": [1, 3, 85]}))
            (data.snapshots / "prices-2027-01-02.json").write_text(json.dumps({"categories": [1, 71]}))
            games = job.snapshot_games("2027-01")
        self.assertEqual(games, 4)
        post = job.discord_post("tcgcsv-snapshots-2027-01", "January 2027", 30, 120 * 10**6, "magnet:?x",
                                [date(2027, 1, 10)], games=games)
        self.assertIn("TCGCSV daily prices, January 2027", post)
        self.assertIn("4 card games", post)
        self.assertIn("Not included: 2027-01-10 (nothing was downloaded that night)", post)
        self.assertNotIn("archive, January", post)


if __name__ == "__main__":
    unittest.main()
