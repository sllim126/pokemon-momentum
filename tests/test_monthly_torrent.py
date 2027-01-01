"""The monthly TCGCSV torrent job: which month it builds, when it waits instead of failing,
and what it posts to Discord. The build, share copy, qBittorrent and email steps need the
server's network and were checked by hand (2026-11-25, see docs/operator_runbook.txt)."""

import argparse
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

from scripts.pipeline import notify_discord
from scripts.torrents import publish_monthly_torrent as job


class MonthTests(unittest.TestCase):
    def test_previous_month(self):
        self.assertEqual(job.previous_month(date(2026, 12, 2)), "2026-11")
        self.assertEqual(job.previous_month(date(2027, 1, 2)), "2026-12")

    def test_missing_days_lists_absent_files(self):
        with tempfile.TemporaryDirectory() as raw, mock.patch.object(job, "RAW_DIR", Path(raw)):
            for day in range(1, 30):   # November without the 30th
                (Path(raw) / f"prices-2026-11-{day:02d}.ppmd.7z").touch()
            self.assertEqual(job.missing_days("2026-11"), [date(2026, 11, 30)])


class YearEndTests(unittest.TestCase):
    """The January run builds the whole year, not a December torrent (owner, 2026-12-02)."""

    def test_december_run_is_the_whole_year(self):
        self.assertEqual(job.torrent_name("2026-12"), "tcgcsv-archive-2026")
        self.assertEqual(len(job.period_days("2026-12")), 365)
        self.assertEqual(len(job.period_days("2028-12")), 366)
        self.assertEqual(job.period_days("2026-12")[0], date(2026, 1, 1))

    def test_other_months_stay_monthly(self):
        self.assertEqual(job.torrent_name("2026-11"), "tcgcsv-archive-2026-11")
        self.assertEqual(len(job.period_days("2026-11")), 30)

    def test_year_build_asks_the_builder_for_the_year(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(job, "TORRENTS_DIR", Path(folder)), \
                mock.patch.object(job.subprocess, "run") as run, mock.patch.object(job, "log"):
            run.return_value = mock.Mock(returncode=1, stdout="", stderr="")
            with self.assertRaises(job.Failed):
                job.build("2026-12", "tcgcsv-archive-2026")
        script = run.call_args.args[0][-1]
        self.assertIn("build_archive_torrent.py --year 2026 ", script)

    def test_year_post_says_yearly(self):
        post = job.discord_post("tcgcsv-archive-2026", "all of 2026", 365, 1_500_000_000, "magnet:?xt=urn:btih:abc")
        self.assertIn("New yearly torrent: **TCGCSV archive, all of 2026** (365 days", post)


class NeverPublishedTests(unittest.TestCase):
    """A day TCGCSV never published (NEVER_PUBLISHED) is left out instead of waited for, and the
    README and post say so. 2026-12-31 nearly was one (archive removed 2027-01-01, file later
    sent by hand), so the tests use it as the example."""

    def test_dec_31_2026_is_left_out_not_waited_for(self):
        with tempfile.TemporaryDirectory() as raw, mock.patch.object(job, "RAW_DIR", Path(raw)), \
                mock.patch.dict(job.NEVER_PUBLISHED, {date(2026, 12, 31): "test"}):
            for day in job.period_days("2026-12")[:-1]:   # all of 2026 but the 31st
                (Path(raw) / f"prices-{day.isoformat()}.ppmd.7z").touch()
            self.assertEqual(job.missing_days("2026-12"), [])
            self.assertEqual(job.unpublished_days("2026-12"), [date(2026, 12, 31)])
            # An ordinary absent day is still waited for.
            (Path(raw) / "prices-2026-06-01.ppmd.7z").unlink()
            self.assertEqual(job.missing_days("2026-12"), [date(2026, 6, 1)])

    def test_build_allows_the_gap(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(job, "TORRENTS_DIR", Path(folder)), \
                mock.patch.object(job.subprocess, "run") as run, mock.patch.object(job, "log"):
            run.return_value = mock.Mock(returncode=1, stdout="", stderr="")
            with self.assertRaises(job.Failed):
                job.build("2026-12", "tcgcsv-archive-2026", allow_gaps=True)
        self.assertIn("build_archive_torrent.py --year 2026 --allow-gaps ", run.call_args.args[0][-1])

    def test_main_builds_364_days_and_the_post_names_the_gap(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(job, "TORRENTS_DIR", Path(folder)), \
                mock.patch.object(job, "missing_days", return_value=[]), \
                mock.patch.object(job, "unpublished_days", return_value=[date(2026, 12, 31)]), \
                mock.patch.dict(job.NEVER_PUBLISHED, {date(2026, 12, 31): "test"}), \
                mock.patch.object(job, "build") as build, mock.patch.object(job, "copy_to_share", return_value=10**9) as copy, \
                mock.patch.object(job, "seed"), mock.patch.object(job, "log"), mock.patch("builtins.print") as printed:
            (Path(folder) / "tcgcsv-archive-2026.magnet.txt").write_text("magnet:?xt=urn:btih:abc&dn=x\n")
            self.assertEqual(job.main(["--no-email"], today=date(2027, 1, 2)), 0)
        build.assert_called_once_with("2026-12", "tcgcsv-archive-2026", allow_gaps=True)
        self.assertEqual(copy.call_args.args[1], 364)
        post = printed.call_args_list[-1].args[0]
        self.assertIn("(364 days", post)
        self.assertIn("Not included: 2026-12-31", post)


class WaitOrFailTests(unittest.TestCase):
    """A missing day is a wait (exit 3) until the 5th, then a failure; done months stop at once."""

    def run_main(self, today: date, argv: list[str], torrents: Path) -> int:
        with mock.patch.object(job, "TORRENTS_DIR", torrents), \
                mock.patch.object(job, "missing_days", return_value=[date(2026, 11, 30)]):
            return job.main(argv, today=today)

    def test_waits_early_in_the_month_then_fails(self):
        with tempfile.TemporaryDirectory() as folder:
            self.assertEqual(self.run_main(date(2026, 12, 2), [], Path(folder)), job.EXIT_WAITING)
            self.assertEqual(self.run_main(date(2026, 12, 5), [], Path(folder)), 1)
            # An explicit --month is a manual run: report the gap rather than wait.
            self.assertEqual(self.run_main(date(2026, 12, 2), ["--month", "2026-11"], Path(folder)), 1)

    def test_published_month_is_skipped(self):
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "tcgcsv-archive-2026-11.published").write_text("{}")
            self.assertEqual(self.run_main(date(2026, 12, 3), [], Path(folder)), 0)


class SeedTests(unittest.TestCase):
    """qBittorrent set to add torrents stopped (the 2026-12-02 run sat at 0% "stoppedDL")."""

    def test_stopped_torrent_is_checked_then_started(self):
        states = iter([
            {"state": "stoppedDL", "progress": 0.0},   # the "is it listed?" lookup
            {"state": "stoppedDL", "progress": 0.0},   # added stopped, never checked
            {"state": "checkingDL", "progress": 0.3},
            {"state": "stoppedUP", "progress": 1.0},   # checked, but stopped again
            {"state": "stalledUP", "progress": 1.0},   # seeding
        ])
        actions = []
        with mock.patch.object(job, "qbit_torrent", side_effect=lambda _hash: next(states)), \
                mock.patch.object(job, "qbit_action", side_effect=lambda action, _hash: actions.append(action)), \
                mock.patch.object(job.time, "sleep"), mock.patch.object(job, "log"):
            job.seed("tcgcsv-archive-2026-11", "abc")   # already listed, so nothing is added
        self.assertEqual(actions, ["recheck", "start"])

    def test_start_falls_back_to_resume_on_older_qbittorrent(self):
        calls = []

        def fake_qbit(path, data=None, content_type=""):
            calls.append(path)
            if path.endswith("/start"):
                raise job.QbitRefused(path, 404)
            return b""

        with mock.patch.object(job, "qbit", side_effect=fake_qbit):
            job.qbit_action("start", "abc")
        self.assertEqual(calls, ["/api/v2/torrents/start", "/api/v2/torrents/resume"])


class DiscordSummaryTests(unittest.TestCase):
    def summary(self, code: int, lines: list[str]):
        return notify_discord.monthly_torrent_summary(argparse.Namespace(exit_code=code), lines)

    def test_already_published_posts_nothing(self):
        self.assertIsNone(self.summary(0, ["[t] Already published: x (x.published); nothing to do"])[2])

    def test_waiting_is_grey(self):
        _, color, fields = self.summary(3, ["[t] WAITING: 1 day(s) of 2026-11 not downloaded yet (2026-11-30)"])
        self.assertEqual(color, notify_discord.GREY)
        self.assertIn("2026-11-30", fields[0]["value"])

    def test_failure_quotes_the_reason(self):
        status, color, fields = self.summary(1, ["[t] FAILED: qBittorrent ... stuck. Restart qBittorrent on the PC"])
        self.assertIn("FAILED", status)
        self.assertEqual(color, notify_discord.RED)
        self.assertIn("Restart qBittorrent", fields[0]["value"])

    def test_success_gives_magnet_and_next_step(self):
        _, color, fields = self.summary(0, [
            "[t] Emailed the .torrent and the post to admin@poke6s.com",
            "[t] PUBLISHED tcgcsv-archive-2026-11: 30 days, 150 MB, info hash abc",
            "Magnet: magnet:?xt=urn:btih:abc"])
        self.assertEqual(color, notify_discord.GREEN)
        names = [field["name"] for field in fields]
        self.assertEqual(names, ["Torrent", "Next step (owner)", "Magnet"])
        self.assertIn("urn:btih:abc", fields[2]["value"])


if __name__ == "__main__":
    unittest.main()
