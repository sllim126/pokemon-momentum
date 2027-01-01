"""Private visitor counting (scripts/dashboards/visitors.py)."""

import sqlite3
import tempfile
import unittest
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.testclient import TestClient

from scripts.dashboards import visitors

BROWSER = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/130.0 Safari/537.36"
PHONE = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148"


def totals(db, kind):
    con = sqlite3.connect(db)
    try:
        return {key: n for key, n in con.execute("SELECT key, count FROM daily WHERE kind = ?", (kind,))}
    finally:
        con.close()


class VisitorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "visitors.sqlite3"
        app = FastAPI()

        @app.get("/")
        def home():
            return HTMLResponse("<html>home</html>")

        @app.get("/api/data")
        def data():
            return JSONResponse({"ok": True})

        @app.get("/mobile")
        def phone_app():
            return HTMLResponse("<html>phone app</html>")

        @app.get("/top_movers")
        def top_movers():
            return JSONResponse({"rows": []})

        keys = visitors.list_keys_from(Path(__file__).resolve().parents[1] / "scripts/dashboards/app_common.js")
        self.tracker = visitors.install_visitor_counting(app, "test-app", self.db, keys)
        # Requests arrive from the Caddy proxy on the LAN, which names the real visitor.
        self.client = TestClient(app, client=("192.168.1.30", 40000))

    def tearDown(self):
        self.tmp.cleanup()

    def get(self, path="/", ip="203.0.113.5", ua=BROWSER, **headers):
        return self.client.get(path, headers={"User-Agent": ua, "X-Forwarded-For": ip, **headers})

    def test_one_person_many_pages_is_one_visitor(self):
        for _ in range(3):
            self.get()
        self.get(ip="198.51.100.7", ua=PHONE)
        self.assertEqual(totals(self.db, "pageviews")[""], 4)
        self.assertEqual(totals(self.db, "visitors")[""], 2)
        self.assertEqual(totals(self.db, "device"), {"desktop": 1, "phone": 1})

    def test_bots_api_calls_and_prefetches_are_not_page_views(self):
        self.get(ua="Mozilla/5.0 (compatible; Googlebot/2.1)")
        self.get(ua="Blackbox Exporter/0.24.0")
        self.get("/api/data")
        self.get(**{"Sec-Purpose": "prefetch"})
        self.assertNotIn("", totals(self.db, "pageviews"))
        self.assertEqual(totals(self.db, "bot_pageviews")[""], 2)

    def test_referrer_is_the_other_sites_domain(self):
        self.get(Referer="https://www.google.co.uk/search?q=pokemon")
        self.get(ip="198.51.100.8", Referer="https://www.reddit.com/r/PokemonTCG/")
        self.get(ip="198.51.100.9", Referer="https://market.poke6s.com/research")
        self.assertEqual(totals(self.db, "referrer"), {"google": 1, "reddit.com": 1, "(direct)": 1})

    def test_no_addresses_are_stored(self):
        self.get(ip="203.0.113.77")
        raw = self.db.read_bytes() + (self.db.with_name(self.db.name + "-wal").read_bytes()
                                      if self.db.with_name(self.db.name + "-wal").exists() else b"")
        self.assertNotIn(b"203.0.113.77", raw)

    def test_forwarded_header_is_ignored_from_the_internet(self):
        # A request straight from a public address can't choose its own identity.
        self.assertEqual(visitors.client_ip({"client": ("203.0.113.9", 1), "headers": [(b"x-forwarded-for", b"1.2.3.4")]}),
                         "203.0.113.9")

    def test_metrics_show_today(self):
        self.get()
        families = {f.name: f for f in self.tracker._read_families()}
        today = {s.labels["kind"]: s.value for s in families["site_today_total"].samples}
        self.assertEqual(today["visitors"], 1)
        self.assertEqual(today["pageviews"], 1)


    # --- List views (which app lists people open) ---------------------------------------------

    def test_list_keys_come_from_app_common(self):
        keys = self.tracker.list_keys
        self.assertTrue({"top_movers", "sma30_holds", "sealed_deals", "track_all", "check"} <= keys)

    def test_app_list_of_reads_the_address(self):
        keys = self.tracker.list_keys
        self.assertEqual(visitors.app_list_of("https://market.poke6s.com/?list=top_movers&market=JP", PHONE, keys),
                         ("phone", "top_movers", "JP"))
        # No list: each app's opening list. / is the desktop app on a computer.
        self.assertEqual(visitors.app_list_of("https://market.poke6s.com/", BROWSER, keys),
                         ("desktop", "sma30_holds", "EN"))
        self.assertEqual(visitors.app_list_of("/m-next", BROWSER, keys), ("phone", "check", "EN"))
        self.assertIsNone(visitors.app_list_of("/mobile?list=made_up", PHONE, keys))
        self.assertIsNone(visitors.app_list_of("/research?list=top_movers", BROWSER, keys))
        self.assertEqual(visitors.app_list_of("/?list=sets&market=XX", PHONE, keys)[2], "EN")

    def test_data_requests_count_the_list_once_per_person(self):
        app_url = "http://testserver/mobile?list=top_movers"
        self.get("/mobile?list=top_movers", ua=PHONE)          # the page load
        for _ in range(3):                                      # its data requests
            self.get("/top_movers", ua=PHONE, Referer=app_url)
        self.get("/top_movers", ua=PHONE, Referer="http://testserver/mobile?list=sets")
        self.get("/top_movers", ip="198.51.100.7", ua=PHONE, Referer=app_url)
        self.assertEqual(totals(self.db, "list"), {"phone|top_movers|EN": 2, "phone|sets|EN": 1})
        # Data requests are still not page views.
        self.assertEqual(totals(self.db, "pageviews")[""], 1)

    def test_list_views_skip_bots_and_other_sites(self):
        self.get("/top_movers", ua="Mozilla/5.0 (compatible; Googlebot/2.1)",
                 Referer="http://testserver/mobile?list=top_movers")
        self.get("/top_movers", ua=PHONE, Referer="https://elsewhere.example/mobile?list=top_movers")
        self.get("/top_movers", ua=PHONE)  # no Referer
        self.assertEqual(totals(self.db, "list"), {})

    def test_list_views_are_published(self):
        self.get("/top_movers", ua=PHONE, Referer="http://testserver/?list=good_buys&market=LOR")
        families = {f.name: f for f in self.tracker._read_families()}
        samples = {(s.labels["view"], s.labels["list"], s.labels["market"], s.labels["period"]): s.value
                   for s in families["site_list_views"].samples}
        self.assertEqual(samples, {("phone", "good_buys", "LOR", "7d"): 1, ("phone", "good_buys", "LOR", "30d"): 1})

    def test_no_list_keys_means_no_list_counting(self):
        app = FastAPI()

        @app.get("/data")
        def data():
            return JSONResponse({"ok": True})

        db = Path(self.tmp.name) / "plain.sqlite3"
        visitors.install_visitor_counting(app, "test-plain", db)
        TestClient(app, client=("192.168.1.30", 40000)).get(
            "/data", headers={"User-Agent": PHONE, "X-Forwarded-For": "203.0.113.5",
                              "Referer": "http://testserver/mobile?list=top_movers"})
        self.assertEqual(totals(db, "list"), {})


if __name__ == "__main__":
    unittest.main()
