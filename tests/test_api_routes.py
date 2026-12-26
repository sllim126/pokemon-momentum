import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient

from scripts.dashboards import api
from scripts.dashboards import budget_builders
from scripts.dashboards import catalog_routes
from scripts.dashboards import feedback_routes
from scripts.dashboards import market_data_routes
from scripts.dashboards import market_indexes
from scripts.dashboards import psa_service
from scripts.dashboards import query_support
from scripts.dashboards import screener_routes
from scripts.dashboards import sealed_packs
from scripts.dashboards import tracking_routes
from scripts.dashboards import tracking_store

# Routes such as the Budget Builder write to the tracking SQLite database (pick history for
# rotation). Point it at a throwaway file for this whole module, so tests never write into
# the live data/processed/tracking.sqlite3.
_tracking_tmp = TemporaryDirectory()
_tracking_patch = patch.object(tracking_store, "TRACKING_DB_PATH", Path(_tracking_tmp.name) / "tracking.sqlite3")


def setUpModule():
    _tracking_patch.start()


def tearDownModule():
    _tracking_patch.stop()
    _tracking_tmp.cleanup()


class ApiRouteTests(unittest.TestCase):
    def test_float_parsers_keep_numeric_and_nullable_contracts_separate(self):
        self.assertEqual(query_support._safe_float(None), 0.0)
        self.assertEqual(query_support._safe_float("bad", 2.5), 2.5)
        self.assertIsNone(sealed_packs._optional_float(None))
        self.assertEqual(sealed_packs._optional_float("3.25"), 3.25)

    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(api.app)

    def setUp(self):
        # Screener thresholds shrink when the real price feed has missing days
        # (query_support.gap_scaled_threshold). Tests check the full thresholds, so they
        # don't read the real feed: an empty date list leaves every threshold unchanged.
        feed_patch = patch("scripts.dashboards.query_support.recent_feed_dates", return_value=[])
        feed_patch.start()
        self.addCleanup(feed_patch.stop)

    def test_retired_dashboard_forwards_desktop_and_still_serves_phones(self):
        # Desktop: the older dashboard's addresses forward to the desktop app.
        for path in ("/dashboard-classic", "/dashboard-dev"):
            response = self.client.get(f"{path}?product=42382%7C%7CHolofoil", follow_redirects=False)
            self.assertEqual(response.status_code, 302, path)
            self.assertEqual(response.headers["location"], "/?product=42382%7C%7CHolofoil")
        # Phones: old Browse Set links open the mobile app, which has its own Sets view.
        phone = {"User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148"}
        response = self.client.get("/dashboard?tab=group_products", headers=phone)
        self.assertEqual(response.status_code, 200)
        self.assertIn("mobile_app_plan.md", response.text)

    def test_public_market_data_is_browser_cacheable_but_account_data_is_not(self):
        public = self.client.get("/categories")
        self.assertEqual(public.headers.get("cache-control"), f"public, max-age={api.PUBLIC_DATA_CACHE_SECONDS}")
        private = self.client.get("/tracking/auth_config")
        self.assertNotIn("public", private.headers.get("cache-control", ""))

    @patch.object(api, "get_psa_certification", return_value=None)
    @patch.object(psa_service.requests, "get")
    def test_psa_live_lookup_and_index_refresh_need_admin(self, requests_get_mock, _cache_get_mock):
        self.assertEqual(self.client.get("/api/psa/cert/12345678").status_code, 401)
        requests_get_mock.assert_not_called()  # PSA was never called
        self.assertEqual(self.client.get("/index-overview-data?index=sv100&refresh=true").status_code, 401)

    def test_feedback_form_is_rate_limited_per_address(self):
        feedback_routes._feedback_times.clear()
        self.addCleanup(feedback_routes._feedback_times.clear)
        body = {"title": "Chart broken", "details": "The chart did not load on the card page."}
        headers = {"x-forwarded-for": "203.0.113.9"}
        with patch.object(feedback_routes, "create_bug_report", return_value=1):
            codes = [self.client.post("/bug_reports", json=body, headers=headers).status_code
                     for _ in range(feedback_routes.FEEDBACK_PER_HOUR + 1)]
            other = self.client.post("/bug_reports", json=body, headers={"x-forwarded-for": "203.0.113.10"})
        self.assertEqual(codes[:-1], [200] * feedback_routes.FEEDBACK_PER_HOUR)
        self.assertEqual(codes[-1], 429)
        self.assertEqual(other.status_code, 200)

    def test_feedback_text_is_trimmed(self):
        feedback_routes._feedback_times.clear()
        self.addCleanup(feedback_routes._feedback_times.clear)
        with patch.object(feedback_routes, "create_bug_report", return_value=1) as create_mock:
            self.client.post("/bug_reports", json={"title": "x" * 1000, "details": "y" * 20000})
        saved = create_mock.call_args[0][0]
        self.assertEqual(len(saved["title"]), feedback_routes.FEEDBACK_FIELD_LIMITS["title"])
        self.assertEqual(len(saved["details"]), feedback_routes.FEEDBACK_FIELD_LIMITS["details"])

    def test_home_serves_desktop_app_on_desktop(self):
        response = self.client.get("/", headers={"user-agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/120"})

        self.assertEqual(response.status_code, 200)
        self.assertIn("Poke6s desktop app", response.text)

    def test_old_desktop_pages_forward_to_app_views(self):
        desktop = {"user-agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/120"}
        cases = {
            "/dashboard?tab=breakouts&category_id=85": "/?list=breakouts&market=JP",
            "/dashboard?tab=group_products&group_id=23237": "/?list=set&set=23237",
            "/dashboard?product=1%7C%7CHolofoil&segment=sealed": "/?kind=sealed&product=1%7C%7CHolofoil",
            "/?tab=top_movers": "/?list=top_movers",
            "/home-preview?list=budget": "/?list=budget",
            "/sealed-deals": "/?list=sealed_deals",
            "/set-explorer": "/?list=set_values",
            "/index-overview-sv100": "/?list=index&index=sv100",
            "/index-overview-jp-pokemon100": "/?list=index&index=jp_pokemon100&market=JP",
            "/research": "/?list=sets",
            "/mobile?mode=tracked&tracked_tag=owned": "/?list=track_owned",
        }
        for path, target in cases.items():
            with self.subTest(path=path):
                response = self.client.get(path, headers=desktop, follow_redirects=False)
                self.assertEqual(response.status_code, 302)
                self.assertEqual(response.headers["location"], target)

    def test_phones_get_the_phone_app_lists_for_old_standalone_pages(self):
        # The standalone pages were never laid out for phones (Sealed Deals was 1,644 px wide
        # at 390 px), so phones go to the same ?list= view; "/" is the phone app there.
        phone = {"user-agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148"}
        cases = {
            "/sealed-deals": "/?list=sealed_deals",
            "/budget-builder": "/?list=budget",
            "/set-explorer": "/?list=set_values",
            "/index-overview-sv100": "/?list=index&index=sv100",
            "/research": "/?list=sets",
        }
        for path, target in cases.items():
            with self.subTest(path=path):
                response = self.client.get(path, headers=phone, follow_redirects=False)
                self.assertEqual(response.status_code, 302)
                self.assertEqual(response.headers["location"], target)

    def test_phones_and_data_routes_are_never_forwarded(self):
        # Old dashboard links and the home page keep their own phone handling.
        phone = {"user-agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148"}
        for path in ("/", "/dashboard?tab=breakouts", "/home-preview?list=budget"):
            with self.subTest(path=path):
                response = self.client.get(path, headers=phone, follow_redirects=False)
                self.assertNotEqual(response.status_code, 302)
        desktop = {"user-agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/120"}
        self.assertIsNone(api.desktop_app_redirect(
            type("R", (), {"method": "GET", "headers": desktop, "query_params": {},
                           "url": type("U", (), {"path": "/index-overview-data", "query": ""})()})()))

    def test_dashboard_route_serves_mobile_app_for_mobile_user_agents(self):
        phone = {"user-agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148"}
        for path in ("/", "/dashboard"):
            response = self.client.get(path, headers=phone)
            self.assertEqual(response.status_code, 200, path)
            self.assertIn("text/html", response.headers["content-type"])
            self.assertIn("mobile_app_plan.md", response.text, path)

    def test_old_research_tabs_open_the_mobile_app_on_phones(self):
        # Step 1.4: Browse Set, Set Strength and Browse Pokémon have views in the app (OLD_TABS
        # in mobile_app.html), so phones no longer get dashboard.html for them.
        for tab in ("group_products", "group_signals", "time_to_buy", "browse_species"):
            response = self.client.get(
                f"/dashboard?tab={tab}",
                headers={"user-agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148"},
            )

            self.assertEqual(response.status_code, 200, tab)
            self.assertIn("mobile_app_plan.md", response.text, tab)
            self.assertIn(f"{tab}:", response.text, tab)

    @patch.object(market_data_routes, "snapshot_history", return_value=None)  # snapshots not built: raw path
    @patch.object(market_data_routes, "prices_from", return_value="prices")
    @patch.object(market_data_routes, "q")
    def test_hold_check_route_returns_verdict(self, q_mock, _prices_from_mock, _history_mock):
        from datetime import date, timedelta
        start = date(2025, 9, 1)
        q_mock.return_value = (["date", "marketPrice"], [(start + timedelta(days=i), 20.0) for i in range(400)])

        response = self.client.get("/hold_check?productId=1&subTypeName=Normal&buy_price=20")

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["verdict"], "unlikely")
        self.assertEqual(body["buy_price"], 20.0)
        self.assertEqual(q_mock.call_args[0][1], [3, 1, "Normal"])

    @patch.object(market_data_routes, "q")
    @patch.object(market_data_routes, "snapshot_history")
    def test_hold_check_and_all_chart_read_the_snapshots(self, history_mock, q_mock):
        from datetime import date, timedelta
        start = date(2024, 2, 1)
        # Weekly points for the first year, then daily, as snapshot_history returns them.
        weekly = [[(start + timedelta(days=7 * i)).isoformat(), 20.0, 20.0, 20.0] for i in range(52)]
        daily_start = start + timedelta(days=364)
        daily = [[(daily_start + timedelta(days=i)).isoformat(), 20.0, 20.0, 20.0] for i in range(400)]
        history_mock.return_value = weekly + daily

        hold = self.client.get("/hold_check?productId=1&subTypeName=Normal").json()
        chart = self.client.get("/series?productId=1&subTypeName=Normal&days=5000").json()

        self.assertEqual(hold["verdict"], "unlikely")
        # Weekly points count for 7 days each, so the windows add up to calendar days.
        self.assertGreater(hold["history_windows"], 52 + 200)
        self.assertEqual(len(chart["rows"]), 452)
        self.assertEqual(chart["rows"][0][0], start.isoformat())
        q_mock.assert_not_called()  # nothing read from the raw price history

    @patch.object(market_data_routes, "db_has_table", return_value=False)
    def test_graded_prices_unavailable_before_first_snapshot(self, _has_table):
        response = self.client.get("/graded_prices?productId=1&subTypeName=Normal")

        self.assertEqual(response.json(), {"available": False})

    @patch.object(market_data_routes, "db_has_table", return_value=True)
    @patch.object(market_data_routes, "q")
    def test_graded_prices_returns_latest_with_pricecharting_link(self, q_mock, _has_table):
        cols = ["snapshot_date", "pc_id", "set_name", "product_name", "ungraded", "grade9", "grade9_5", "psa10", "cgc10", "bgs10", "sgc10", "sales_volume", "grade7", "grade8"]
        q_mock.return_value = (cols, [
            ("2026-10-08", 42, "Pokemon Base Set", "Charizard #4", 300.0, 900.0, None, 9000.0, 1200.0, None, None, 50, 500.0, 700.0),
            # Grade 7 above grade 8 on purpose: the ladder passes prices through as they are.
            ("2026-10-09", 42, "Pokemon Base Set", "Charizard #4", 310.0, 950.0, None, 9100.0, 1250.0, None, None, 51, 720.0, 700.0),
        ])

        body = self.client.get("/graded_prices?productId=1&subTypeName=Unlimited Holofoil").json()

        self.assertTrue(body["available"])
        self.assertEqual(body["url"], "https://www.pricecharting.com/game/42")
        self.assertEqual(body["snapshot_date"], "2026-10-09")
        self.assertEqual(body["prices"]["psa10"], 9100.0)
        self.assertEqual((body["prices"]["grade7"], body["prices"]["grade8"]), (720.0, 700.0))
        self.assertEqual(len(body["history"]), 2)

    def test_hold_check_route_rejects_unknown_channel(self):
        response = self.client.get("/hold_check?productId=1&subTypeName=Normal&channel=etsy")

        self.assertEqual(response.status_code, 400)

    def test_set_logos_lists_only_existing_png_logos(self):
        response = self.client.get("/set-logos.json")

        self.assertEqual(response.status_code, 200)
        ids = response.json()["groupIds"]
        self.assertTrue(all(isinstance(group_id, int) for group_id in ids))
        self.assertEqual(ids, sorted(ids))

    def test_mobile_page_has_no_seeded_sample_products(self):
        response = self.client.get("/mobile")

        self.assertNotIn("Charizard ex", response.text)
        self.assertNotIn("Pikachu Felt Hat", response.text)

    def test_mobile_route_serves_mobile_app_and_retired_pages_forward(self):
        # /mobile is the mobile app; the old phone page and concept page were deleted in the
        # mobile clean-up (2026-10-31) and their addresses forward to /mobile.
        response = self.client.get("/mobile")
        self.assertEqual(response.status_code, 200)
        self.assertIn("mobile_app_plan.md", response.text)
        for path in ("/mobile-classic", "/mobile-rebuild"):
            retired = self.client.get(path, follow_redirects=False)
            self.assertEqual(retired.status_code, 301, path)
            self.assertEqual(retired.headers["location"], "/mobile", path)

    def test_new_mobile_app_preview_opens_on_any_device(self):
        # /m-next is the new mobile app's preview (docs/mobile_app_plan.md); it is not routed
        # by user agent, so desktop and phone browsers both get it.
        for agent in ("Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile"):
            response = self.client.get("/m-next", headers={"user-agent": agent}, follow_redirects=False)
            self.assertEqual(response.status_code, 200)
            self.assertIn("text/html", response.headers["content-type"])
            self.assertIn("mobile_app_plan.md", response.text)
            self.assertIn("not financial advice", response.text)

    def test_both_apps_load_the_shared_list_definitions(self):
        # Lists, storage keys and shared help text live once in app_common.js (2026-12-11), so the
        # desktop and phone apps can't drift apart. Both pages load it before their own script,
        # and every list key the phone orders must be defined there.
        import re
        dashboards = Path(__file__).resolve().parents[1] / "scripts" / "dashboards"
        common = (dashboards / "app_common.js").read_text(encoding="utf-8")
        defined = re.findall(r'^  \{ key: "([a-z_0-9]+)", group:', common, re.M)
        self.assertGreaterEqual(len(defined), 20)
        self.assertEqual(len(defined), len(set(defined)))
        for page in ("desktop_home.html", "mobile_app.html"):
            html = (dashboards / page).read_text(encoding="utf-8")
            tag = html.index('<script src="/app-common.js?v=')
            self.assertLess(tag, html.index("const LISTS = appLists("), page)
            for name in ("LIST_DEFS", "SAVE_TAGS", "TOKEN_KEY", "LOCAL_TAGS_KEY", "TARGETS_KEY", "function hotTag"):
                self.assertNotRegex(html, rf"\n    (const |let )?{name}\b", f"{page} redeclares {name}")
        mobile = (dashboards / "mobile_app.html").read_text(encoding="utf-8")
        order = mobile[mobile.index("const LISTS = appLists(["):mobile.index("], {", mobile.index("const LISTS = appLists(["))]
        self.assertEqual(sorted(re.findall(r'"([a-z_0-9]+)"', order)), sorted(defined))

    def test_list_counts_counts_each_list_and_skips_failures(self):
        # /list_counts (2026-12-12): one small answer for the desktop menu counts instead of
        # downloading every list. Counts are row counts of the same routes; a failing list is
        # left out; the answer is reused for 10 minutes.
        rows = lambda n: {"columns": ["a"], "rows": [[i] for i in range(n)]}
        api._list_counts_cache.clear()
        patches = [patch.object(api, name, return_value=rows(i + 1)) for i, name in enumerate(api.LIST_COUNT_ROUTES)]
        patches += [
            patch.object(api, "group_signals", return_value=rows(216)),
            patch.object(api, "set_baskets", side_effect=RuntimeError("no snapshot")),
            patch.object(api, "sealed_deals", return_value={"items": [{}] * 1491}),
        ]
        for p in patches:
            p.start()
        try:
            first = self.client.get("/list_counts?product_kind=sealed&category_id=3")
            counts = first.json()["counts"]
            self.assertEqual(counts["top_movers"], 1)
            self.assertEqual(counts["set_dips"], len(api.LIST_COUNT_ROUTES))
            self.assertEqual(counts["sets"], 216)
            self.assertEqual(counts["sealed_deals"], 1491)
            self.assertNotIn("set_values", counts)
            self.assertEqual(api.top_movers.call_args.kwargs, {"product_kind": "sealed", "category_id": 3})
            self.client.get("/list_counts?product_kind=sealed&category_id=3")
            self.assertEqual(api.group_signals.call_count, 1)  # second call served from memory
        finally:
            for p in patches:
                p.stop()
            api._list_counts_cache.clear()

    def test_app_common_script_is_served(self):
        response = self.client.get("/app-common.js")
        self.assertEqual(response.status_code, 200)
        self.assertIn("javascript", response.headers["content-type"])
        self.assertIn("const LIST_DEFS", response.text)

    def test_large_answers_are_gzipped_for_browsers_that_accept_it(self):
        # GZipMiddleware (2026-12-12): app-common.js is well over the 1,000-byte threshold.
        zipped = self.client.get("/app-common.js", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(zipped.headers.get("content-encoding"), "gzip")
        self.assertIn("const LIST_DEFS", zipped.text)  # the client unzips it transparently
        plain = self.client.get("/app-common.js", headers={"Accept-Encoding": "identity"})
        self.assertIsNone(plain.headers.get("content-encoding"))

    def test_mobile_app_shares_saved_lists_and_targets_with_desktop(self):
        # Step 1.2: a card saved or given a target on one app must show on the other: both take
        # their storage keys and list tags from app_common.js and call the same routes.
        import re
        dashboards = Path(__file__).resolve().parents[1] / "scripts" / "dashboards"
        common = (dashboards / "app_common.js").read_text(encoding="utf-8")
        mobile = (dashboards / "mobile_app.html").read_text(encoding="utf-8")
        for name in ("SAVE_TAGS", "TOKEN_KEY", "LOCAL_TAGS_KEY", "TARGETS_KEY"):
            self.assertRegex(common, rf"\nconst {name} = ")
        for route in ("/graded_prices", "/store_link", "/tracking/tags", "/tracking/items/resolve"):
            self.assertIn(route, mobile)
        # Step 1.3: five saved lists under My lists, shown on both apps.
        track = r'\{ key: "(track_[a-z]+)", group: "My lists", track: true, tag: "([a-z]+)"'
        self.assertEqual(len(re.findall(track, common)), 5)

    def test_site_start_runs_the_startup_jobs_once(self):
        # The start-up jobs (search warm-up, Track record picks, Market mood) moved from the
        # deprecated @app.on_event("startup") to a lifespan handler on 2026-12-26.
        with patch.object(api, "_start_background_jobs") as start:
            with TestClient(api.app):
                start.assert_called_once_with()
        self.assertEqual(start.call_count, 1)
        self.assertFalse(api.app.router.on_startup, "no on_event startup hooks left")

    def test_tag_routes_answer_400_for_bad_items_and_merge_nothing(self):
        # Found 2026-12-12: POST /tracking/tags/merge answered 500 when an item lacked a field.
        # Bad items now answer 400 naming the item, and nothing from that request is saved.
        user = Mock(user_id=4242)
        with patch.object(tracking_routes, "require_tracking_user", return_value=user):
            good = {"category_id": 3, "product_id": 101, "sub_type_name": "Holofoil", "tag": "watching"}
            bad_lists = [
                [good, {"category_id": 3, "sub_type_name": "Holofoil", "tag": "own"}],  # no product_id
                [good, {"product_id": 102}],                                            # no tag
                [good, {"product_id": "abc", "tag": "own"}],                            # not a number
                [good, {"product_id": 102, "tag": "   "}],                              # blank tag
                [good, "not an object"],
            ]
            for items in bad_lists:
                response = self.client.post("/tracking/tags/merge", json={"items": items})
                self.assertEqual(response.status_code, 400, items)
                self.assertIn("items[1]", response.json()["detail"])
            self.assertEqual(tracking_store.get_tags_for_user(4242), [])

            # category_id and sub_type_name keep their defaults (3 and ""), as PUT always had.
            response = self.client.post("/tracking/tags/merge", json={"items": [good, {"product_id": "102", "tag": "own"}]})
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["count"], 2)
            saved = {(t["category_id"], t["product_id"], t["sub_type_name"], t["tag"]) for t in tracking_store.get_tags_for_user(4242)}
            self.assertEqual(saved, {(3, 101, "Holofoil", "watching"), (3, 102, "", "own")})

            self.assertEqual(self.client.put("/tracking/tags", json={"tag": "own"}).status_code, 400)
            self.assertEqual(self.client.put("/tracking/tags", json={"product_id": 103, "tag": "own"}).status_code, 200)

    def test_deleted_old_pages_still_forward_to_the_app(self):
        # The standalone pages, index pages and area landing pages were deleted 2026-12-12; old
        # links and bookmarks must keep landing in the matching app view, on phones too.
        phone = {"User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) Mobile/15E148"}
        expected = {
            "/sealed-deals": "/?list=sealed_deals", "/budget-builder": "/?list=budget",
            "/set-explorer": "/?list=set_values", "/index-overview": "/?list=indexes",
            "/index-overview-sv100": "/?list=index&index=sv100",
            "/index-overview-jp-pokemon100": "/?list=index&index=jp_pokemon100&market=JP",
            "/buy": "/?list=sealed_deals", "/discover": "/?list=sma30_holds", "/research": "/?list=sets",
            "/track": "/?list=track_all", "/learn": "/?list=guide",
        }
        for path, target in expected.items():
            for headers in ({}, phone):
                response = self.client.get(path, headers=headers, follow_redirects=False)
                self.assertEqual(response.status_code, 302, path)
                self.assertEqual(response.headers["location"], target, path)
        for gone in ("/dashboard-common.js",):
            self.assertEqual(self.client.get(gone).status_code, 404, gone)

    def test_site_shell_script_serves_area_config(self):
        response = self.client.get("/site-shell.js")

        self.assertEqual(response.status_code, 200)
        self.assertIn("javascript", response.headers["content-type"])
        for area in ("buy", "discover", "research", "track", "learn"):
            self.assertIn(f'key: "{area}"', response.text)

    def test_admin_hub_requires_admin(self):
        response = self.client.get("/admin")

        self.assertEqual(response.status_code, 401)

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_admin_hub_serves_html_for_admin(self, _get_session_user_mock):
        response = self.client.get("/admin", cookies={"pm_tracking_token": "token"})

        self.assertEqual(response.status_code, 200)
        self.assertIn("Store operations", response.text)

    def test_collector_hub_moved_to_the_shop(self):
        # Moved to poke6s.com on 2026-11-20 (storefront/tests/test_free_tools.py tests it there).
        response = self.client.get("/collector-hub", follow_redirects=False)

        self.assertEqual(response.status_code, 301)
        self.assertEqual(response.headers["location"], "https://poke6s.com/collector-hub")

    def test_placeholder_library_and_its_files_moved_to_the_shop(self):
        # Moved to poke6s.com on 2026-11-20 (storefront/app/placeholder_library.py). Old page,
        # file and download addresses forward to the same names there.
        from storefront.app import placeholder_library

        cases = {
            "/placeholders": "https://poke6s.com/placeholders",
            "/collector-assets/checklists-mega/by_set/mep.html":
                "https://poke6s.com/placeholders/files/checklists-mega/by_set/mep.html",
            "/placeholder-downloads/combined-printable-csv":
                "https://poke6s.com/placeholders/download/combined-printable-csv",
        }
        for old, new in cases.items():
            response = self.client.get(old, follow_redirects=False)
            self.assertEqual(response.status_code, 301, old)
            self.assertEqual(response.headers["location"], new)
        # The forwarded names exist on the shop.
        self.assertIn("checklists-mega", placeholder_library.BUCKETS)
        self.assertIn("combined-printable-csv", placeholder_library.DOWNLOADS)
        self.assertEqual(self.client.get("/collector-manifest").status_code, 404)

    def test_every_route_is_in_the_route_reference(self):
        # docs/api_routes.md is the handover map of the server; a new route must be listed there.
        doc = (Path(__file__).resolve().parents[1] / "docs" / "api_routes.md").read_text(encoding="utf-8")
        missing = []

        def all_routes(routes):
            # Routers added with app.include_router (tracking_routes.py) appear as one entry
            # holding the router (FastAPI 0.139); list the routes inside them too.
            for route in routes:
                if hasattr(route, "original_router"):
                    yield from all_routes(route.original_router.routes)
                else:
                    yield route

        paths = [getattr(route, "path", "") for route in all_routes(api.app.routes)]
        self.assertIn("/tracking/google_session", paths)  # the included router was walked
        for route in all_routes(api.app.routes):
            path = getattr(route, "path", "")
            if not path or path in ("/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc"):
                continue
            base = path.split("{")[0]
            if path.startswith("/index-overview-") and path != "/index-overview-data":
                base = "/index-overview-<index>"
            if base not in doc:
                missing.append(path)
        self.assertEqual(missing, [], "add these routes to docs/api_routes.md")

    def test_binder_art_moved_to_the_shop(self):
        # Moved to poke6s.com on 2026-11-20 (storefront/tests/test_free_tools.py tests it there).
        response = self.client.get("/binder-art", follow_redirects=False)

        self.assertEqual(response.status_code, 301)
        self.assertEqual(response.headers["location"], "https://poke6s.com/binder-art")

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_retired_squarespace_tools_send_old_bookmarks_to_admin(self, _get_session_user_mock):
        # Retired 2026-11-20 (storefront plan D11); their upload and download routes are gone.
        for path in ("/pricing-upload", "/single-listings-upload"):
            response = self.client.get(path, cookies={"pm_tracking_token": "token"}, follow_redirects=False)
            self.assertEqual(response.status_code, 301)
            self.assertEqual(response.headers["location"], "/admin")
        for path in ("/single-listings/followup-download", "/single-listings/draft-download"):
            self.assertEqual(self.client.get(path, cookies={"pm_tracking_token": "token"}).status_code, 404)
        response = self.client.post("/pricing-upload/compare", cookies={"pm_tracking_token": "token"})
        self.assertIn(response.status_code, (404, 405))

    def test_retired_end_of_day_and_embed_send_old_bookmarks_to_admin(self):
        # Retired 2026-11-20 (owner): admin-only research views. Signed in or not, the old
        # addresses land on /admin, and the End of Day data routes are gone.
        for path in ("/eod-dashboard", "/embed"):
            response = self.client.get(path, follow_redirects=False)
            self.assertEqual(response.status_code, 301)
            self.assertEqual(response.headers["location"], "/admin")
        self.assertEqual(self.client.head("/embed", follow_redirects=False).status_code, 301)
        for path in ("/eod/market_details", "/eod/index_list", "/eod/index_components?index=1",
                     "/eod/series?code=1"):
            self.assertEqual(self.client.get(path).status_code, 404)

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_bug_reports_page_serves_html(self, _get_session_user_mock):
        response = self.client.get("/bug-reports", cookies={"pm_tracking_token": "token"})

        self.assertEqual(response.status_code, 200)
        self.assertIn("text/html", response.headers["content-type"])
        self.assertIn("Bug Reports", response.text)

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "collector1", "user_id": 2})())
    def test_admin_pages_block_non_admin_users(self, _get_session_user_mock):
        response = self.client.get("/bug-reports", cookies={"pm_tracking_token": "token"})

        self.assertEqual(response.status_code, 403)


    def test_images_route_serves_logo_asset(self):
        response = self.client.get("/images/Logo.png")

        self.assertEqual(response.status_code, 200)

    def test_categories_route_exposes_english_and_japanese(self):
        response = self.client.get("/categories")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload["items"][0]["category_id"], 3)
        self.assertEqual(payload["items"][1]["category_id"], 85)

    # health_snapshot_from is stubbed so the test runs on a clean checkout without data/ files.
    @patch.object(api, "health_snapshot_from", return_value="health_snapshot")
    @patch.object(api, "prices_from", return_value="read_parquet('/tmp/mock.parquet')")
    @patch.object(api, "q", return_value=(["rows", "latest"], [(321, "2026-03-30")]))
    def test_health_route_reports_snapshot_details(self, q_mock, _prices_from_mock, _health_snapshot_mock):
        response = self.client.get("/health?category_id=85")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload["rows"], 321)
        self.assertEqual(payload["latest"], "2026-03-30")
        self.assertEqual(payload["source"], "parquet")
        self.assertEqual(payload["category_id"], 85)
        self.assertEqual(payload["category"], "Pokemon Japanese")
        q_mock.assert_called_once()

    @patch.object(psa_service.requests, "get")
    def test_psa_cert_lookup_rejects_invalid_cert_format(self, requests_get_mock):
        response = self.client.get("/api/psa/cert/not-a-cert")

        self.assertEqual(response.status_code, 400)
        self.assertIn("4-20 digits", response.text)
        requests_get_mock.assert_not_called()

    @patch.object(
        api,
        "get_psa_certification",
        return_value={
            "cert_number": "12345678",
            "is_valid_request": True,
            "server_message": "Request successful",
            "raw_response_json": {
                "IsValidRequest": True,
                "ServerMessage": "Request successful",
                "Subject": "Pikachu",
                "Brand": "Base Set",
                "Grade": "10",
            },
            "lookup_status": "success",
            "last_checked_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        },
    )
    @patch.object(psa_service.requests, "get")
    def test_psa_cert_lookup_uses_fresh_cache(self, requests_get_mock, _cached_row_mock):
        response = self.client.get("/api/psa/cert/12345678")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertTrue(payload["cached"])
        self.assertEqual(payload["source"], "cache")
        self.assertEqual(payload["lookup_status"], "success")
        self.assertEqual(payload["card"]["card_name"], "Pikachu")
        requests_get_mock.assert_not_called()

    # Live PSA lookups are admin-only; these tests act as a signed-in admin.
    @patch.object(api, "require_admin_user", new=lambda **_: None)
    @patch.dict("os.environ", {"POKEMON_MOMENTUM_PSA_ACCESS_TOKEN": "test-token"})
    @patch.object(api, "upsert_psa_certification")
    @patch.object(api, "get_psa_certification", return_value=None)
    @patch.object(psa_service.requests, "get")
    def test_psa_cert_lookup_returns_not_found_payload(self, requests_get_mock, _cache_get_mock, upsert_mock):
        upstream_response = Mock(status_code=200)
        upstream_response.content = b'{"IsValidRequest": true, "ServerMessage": "No data found"}'
        upstream_response.json.return_value = {
            "IsValidRequest": True,
            "ServerMessage": "No data found",
        }
        requests_get_mock.return_value = upstream_response
        upsert_mock.return_value = {
            "cert_number": "12345678",
            "is_valid_request": True,
            "server_message": "No data found",
            "raw_response_json": {
                "IsValidRequest": True,
                "ServerMessage": "No data found",
            },
            "lookup_status": "not_found",
            "last_checked_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        }

        response = self.client.get("/api/psa/cert/12345678")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertFalse(payload["cached"])
        self.assertEqual(payload["source"], "psa")
        self.assertEqual(payload["lookup_status"], "not_found")
        self.assertIsNone(payload["card"])
        self.assertEqual(payload["server_message"], "No data found")
        self.assertEqual(requests_get_mock.call_args.kwargs["headers"]["Authorization"], "bearer test-token")
        self.assertEqual(upsert_mock.call_args.kwargs["lookup_status"], "not_found")

    # Live PSA lookups are admin-only; these tests act as a signed-in admin.
    @patch.object(api, "require_admin_user", new=lambda **_: None)
    @patch.dict("os.environ", {"POKEMON_MOMENTUM_PSA_ACCESS_TOKEN": "test-token"})
    @patch.object(api, "upsert_psa_certification")
    @patch.object(api, "get_psa_certification", return_value=None)
    @patch.object(psa_service.requests, "get")
    def test_psa_cert_lookup_returns_normalized_success(self, requests_get_mock, _cache_get_mock, upsert_mock):
        upstream_response = Mock(status_code=200)
        upstream_response.content = b'{"PSACert":{"CertNumber":"87654321"}}'
        upstream_response.json.return_value = {
            "PSACert": {
                "CertNumber": "87654321",
                "Year": "1999",
                "Brand": "Pokemon",
                "Category": "TCG Cards",
                "CardNumber": "4/102",
                "Subject": "Charizard",
                "Variety": "Holo",
                "GradeDescription": "Mint",
                "CardGrade": "9",
                "ItemStatus": "OK",
            }
        }
        requests_get_mock.return_value = upstream_response
        upsert_mock.return_value = {
            "cert_number": "87654321",
            "is_valid_request": True,
            "server_message": "",
            "raw_response_json": upstream_response.json.return_value,
            "lookup_status": "success",
            "last_checked_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        }

        response = self.client.get("/api/psa/cert/87654321")

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload["lookup_status"], "success")
        self.assertEqual(payload["card"]["card_name"], "Charizard")
        self.assertEqual(payload["card"]["set_name"], "Pokemon")
        self.assertEqual(payload["card"]["grade"], "9")
        self.assertEqual(payload["card"]["year"], "1999")
        self.assertEqual(payload["card"]["card_number"], "4/102")
        self.assertEqual(payload["card"]["variety"], "Holo")
        self.assertEqual(payload["card"]["grade_description"], "Mint")
        self.assertEqual(payload["card"]["item_status"], "OK")

    # Live PSA lookups are admin-only; these tests act as a signed-in admin.
    @patch.object(api, "require_admin_user", new=lambda **_: None)
    @patch.dict("os.environ", {"POKEMON_MOMENTUM_PSA_ACCESS_TOKEN": "test-token"})
    @patch.object(api, "get_psa_certification", return_value=None)
    @patch.object(psa_service.requests, "get")
    def test_psa_cert_lookup_surfaces_upstream_error(self, requests_get_mock, _cache_get_mock):
        upstream_response = Mock(status_code=500, content=b"")
        requests_get_mock.return_value = upstream_response

        response = self.client.get("/api/psa/cert/12345678")

        self.assertEqual(response.status_code, 502)
        self.assertIn("PSA lookup failed upstream", response.text)

    @patch.object(budget_builders, "screener_snapshot_from", return_value="pokemon_screener_snapshot")
    @patch.object(budget_builders, "category_config", return_value=budget_builders.category_config(3))
    @patch.object(
        budget_builders,
        "q",
        return_value=(
            [
                "latest_date",
                "groupId",
                "groupName",
                "productId",
                "productName",
                "imageUrl",
                "rarity",
                "number",
                "productClass",
                "productKind",
                "subTypeName",
                "latest_price",
                "roc_7d_pct",
                "roc_30d_pct",
                "roc_90d_pct",
                "price_vs_sma30_pct",
                "price_vs_sma90_pct",
                "acceleration_7d_vs_30d",
                "trend_score",
                "recent_observations_7d",
                "recent_distinct_prices_7d",
                "recent_distinct_prices_30d",
                "last_change_date",
                "good_buys_default_flag",
                "early_uptrends_default_flag",
                "under_the_radar_default_flag",
                "breakout_90d_flag",
            ],
            [
                ("2026-05-27", 101, "Surging Sparks", 1, "Card Alpha", "https://img/1.png", "Illustration Rare", "101/191", "card", "card", "Holofoil", 42.0, 5.4, 7.5, 12.0, 4.0, 5.0, 2.4, 41.0, 8, 4, 11, "2026-05-27", 0, 1, 1, 0),
                ("2026-05-27", 102, "Twilight Masquerade", 2, "Card Beta", "https://img/2.png", "Special Illustration Rare", "205/167", "card", "card", "Holofoil", 58.0, 6.1, 10.0, 18.0, 6.0, 7.0, 3.1, 47.0, 8, 5, 12, "2026-05-27", 1, 1, 0, 1),
                ("2026-05-27", 101, "Surging Sparks", 3, "Card Gamma", "https://img/3.png", "Ultra Rare", "188/191", "card", "card", "Holofoil", 35.0, 4.8, 6.2, 9.0, 2.0, 4.0, 2.2, 32.0, 8, 4, 8, "2026-05-27", 1, 0, 1, 0),
                ("2026-05-27", 103, "Journey Together", 4, "Card Delta", "https://img/4.png", "Illustration Rare", "121/159", "card", "card", "Holofoil", 27.0, 3.9, 5.4, 8.0, 3.0, 3.0, 1.8, 22.0, 8, 4, 7, "2026-05-27", 0, 0, 1, 0),
            ],
        ),
    )
    def test_budget_builder_returns_spread_out_recommendations(self, _q_mock, _category_config_mock, _snapshot_mock):
        payload = budget_builders.budget_builder_recommendations(
            budget=150,
            min_price=5,
            limit=4,
            max_per_set=1,
            rarities="illustration_rare,special_illustration_rare,ultra_rare",
            category_id=3,
        )

        self.assertEqual(payload["budget"], 150.0)
        self.assertEqual(payload["count"], 3)
        self.assertEqual(payload["set_count"], 3)
        self.assertLessEqual(payload["spent"], 150.0)
        self.assertEqual([item["groupId"] for item in payload["items"]], [101, 102, 103])
        self.assertIn("under the radar", payload["items"][0]["reasons"])

    @patch.object(budget_builders, "db_has_table", return_value=True)
    @patch.object(budget_builders, "products_from", return_value="pokemon_products")
    @patch.object(budget_builders, "groups_from", return_value="pokemon_groups")
    def test_graded_budget_builder_picks_slabs_with_pricecharting_links(self, *_mocks):
        columns = ["productId", "subTypeName", "grade", "latest_price", "pc_id", "sales_volume", "price_7d_ago",
                   "window_start_price", "window_avg", "price_changes_14d", "price_changes_window", "productName",
                   "imageUrl", "rarity", "number", "groupId", "groupName", "latest_date", "first_date",
                   "history_days", "is_kept"]
        def row(pid, grade, name, price, group, kept=False):
            return (pid, "Holofoil", grade, price, 9000 + pid, 300, price * 0.9, price * 0.85, price * 0.95, 4, 8,
                    name, "", "Ultra Rare", "1/1", group, f"Set {group}", "2026-11-05", "2026-10-09", 22, kept)
        rows = [row(1, "10", "Card Alpha", 80.0, 101, kept=True), row(2, "10", "Card Beta", 60.0, 102),
                row(2, "9", "Card Beta", 25.0, 102), row(3, "9", "Card Gamma", 40.0, 103), row(4, "10", "Card Delta", 30.0, 104)]
        with patch.object(budget_builders, "q", return_value=(columns, rows)) as q_mock:
            payload = budget_builders.graded_budget_builder(budget=250, grades="9-10", limit=4, keep_keys="1||Holofoil||10",
                                                exclude_keys="4||Holofoil||10", category_id=3)
        sql = q_mock.call_args.args[0]
        self.assertIn("grade IN ('9', '10')", sql)
        self.assertIn("ORDER BY is_kept DESC", sql)
        items = payload["items"]
        self.assertEqual(items[0]["key"], "1||Holofoil||10")
        self.assertTrue(items[0]["kept"])
        self.assertEqual(items[0]["grade_label"], "PSA 10")
        self.assertEqual(items[0]["pc_url"], "https://www.pricecharting.com/game/9001")  # every price links back
        keys = [item["key"] for item in items]
        self.assertNotIn("4||Holofoil||10", keys)                 # swapped out
        self.assertEqual(len({item["productId"] for item in items}), len(items))  # one grade per card
        self.assertLessEqual(payload["spent"], 250.0)
        self.assertEqual(payload["window_days"], 27)
        self.assertEqual(budget_builders._graded_keys("5||Holofoil||10,bad,6||Normal||7"), {(5, "Holofoil", "10")})

    def test_index_leaves_out_cards_with_flip_flopping_prices(self):
        """Run the unstable-card rule on a tiny in-memory price table."""
        import duckdb
        con = duckdb.connect()
        con.execute("CREATE TABLE prices (categoryId INT, groupId INT, productId INT, subTypeName VARCHAR, date DATE, marketPrice DOUBLE)")
        flipper = [400, 10000, 400, 10000, 400, 10000]   # five 3x+ jumps
        steady = [400, 410, 420, 430, 1300, 1310]         # one 3x jump: a real move, kept
        for product_id, prices in ((1, flipper), (2, steady)):
            for day, price in enumerate(prices):
                con.execute("INSERT INTO prices VALUES (3, 10, ?, 'Holofoil', DATE '2026-11-01' + ?::INT, ?)", [product_id, day, price])
        sql = "WITH " + market_indexes._unstable_cards_cte("prices", 3, "10") + " SELECT productId, flips, peak_price FROM unstable"
        self.assertEqual(con.execute(sql).fetchall(), [(1, 5, 10000.0)])

    def test_budget_builder_gives_popular_pokemon_a_small_bonus(self):
        base = {"latest_price": 20.0, "roc_7d_pct": 3.0, "roc_30d_pct": 5.0, "trend_score": 30.0,
                "price_vs_sma30_pct": 4.0, "recent_distinct_prices_7d": 4, "recent_distinct_prices_30d": 8}
        plain = budget_builders._budget_candidate_score({**base, "productName": "Dondozo - 207/198"}, 100)
        popular = budget_builders._budget_candidate_score({**base, "productName": "Umbreon VMAX (Alternate Art)"}, 100)
        self.assertEqual(round(popular - plain, 3), budget_builders.POPULAR_POKEMON_BONUS)
        self.assertIn("popular pokemon", budget_builders._budget_candidate_reasons({**base, "productName": "Mewtwo ex"}))
        self.assertFalse(budget_builders._is_popular_pokemon("Mewthree"))  # whole words only

    @patch.object(budget_builders, "screener_snapshot_from", return_value="pokemon_screener_snapshot")
    @patch.object(budget_builders, "category_config", return_value=budget_builders.category_config(3))
    def test_budget_builder_keeps_cards_and_refills_the_rest(self, _category_config_mock, _snapshot_mock):
        """Keep stays in whatever it costs; new picks skip what was shown before (exclude_keys)."""
        columns = ["latest_date", "groupId", "groupName", "productId", "productName", "imageUrl", "rarity",
                   "number", "productClass", "productKind", "subTypeName", "latest_price", "roc_7d_pct",
                   "roc_30d_pct", "roc_90d_pct", "price_vs_sma30_pct", "price_vs_sma90_pct",
                   "acceleration_7d_vs_30d", "trend_score", "recent_observations_7d",
                   "recent_distinct_prices_7d", "recent_distinct_prices_30d", "last_change_date",
                   "good_buys_default_flag", "early_uptrends_default_flag", "under_the_radar_default_flag",
                   "breakout_90d_flag"]
        def row(group_id, product_id, name, price):
            return ("2026-05-27", group_id, f"Set {group_id}", product_id, name, "", "Illustration Rare", "1/1",
                    "card", "card", "Holofoil", price, 4.0, 6.0, 9.0, 3.0, 4.0, 2.0, 30.0, 8, 4, 8,
                    "2026-05-27", 0, 0, 0, 0)
        rows = [row(101, 1, "Card Alpha", 30.0), row(102, 2, "Card Beta", 25.0), row(103, 3, "Card Gamma", 20.0),
                row(104, 4, "Card Delta", 15.0), row(105, 5, "Card Epsilon", 60.0)]
        with patch.object(budget_builders, "q", return_value=(columns, rows)) as q_mock:
            payload = budget_builders.budget_builder_recommendations(
                budget=100, min_price=5, limit=3, max_per_set=2,
                keep_keys="5||Holofoil", exclude_keys="1||Holofoil", category_id=3)

        # The kept card is looked up by its key, apart from the filtered candidate query.
        self.assertIn("s.productId IN (5)", q_mock.call_args_list[1].args[0])
        ids = [item["productId"] for item in payload["items"]]
        self.assertEqual(ids[0], 5)
        self.assertTrue(payload["items"][0]["kept"])
        self.assertEqual(payload["kept_count"], 1)
        self.assertNotIn(1, ids)            # shown before, so skipped
        self.assertEqual(len(ids), 3)       # the kept card counts toward the card number
        self.assertEqual(len(set(ids)), 3)  # and isn't picked twice
        self.assertLessEqual(payload["spent"], 100.0)
        self.assertEqual(payload["keep_keys"], ["5||Holofoil"])
        self.assertFalse(any(item["kept"] for item in payload["items"][1:]))

    @patch.object(budget_builders, "screener_snapshot_from", return_value="pokemon_screener_snapshot")
    @patch.object(budget_builders, "category_config", return_value=budget_builders.category_config(3))
    def test_budget_builder_rotates_recent_picks(self, _category_config_mock, _snapshot_mock):
        """A card shown by default yesterday sits out today; a day's picks stay the same all day."""
        columns = ["latest_date", "groupId", "groupName", "productId", "productName", "imageUrl", "rarity",
                   "number", "productClass", "productKind", "subTypeName", "latest_price", "roc_7d_pct",
                   "roc_30d_pct", "roc_90d_pct", "price_vs_sma30_pct", "price_vs_sma90_pct",
                   "acceleration_7d_vs_30d", "trend_score", "recent_observations_7d",
                   "recent_distinct_prices_7d", "recent_distinct_prices_30d", "last_change_date",
                   "good_buys_default_flag", "early_uptrends_default_flag", "under_the_radar_default_flag",
                   "breakout_90d_flag"]
        def row(product_id, roc_7d, price_date="2031-01-07"):
            return (price_date, 100 + product_id, f"Set {product_id}", product_id, f"Card {product_id}", "",
                    "Illustration Rare", "1/1", "card", "card", "Holofoil", 20.0, roc_7d, 6.0, 9.0, 3.0, 4.0,
                    2.0, 30.0, 8, 4, 8, price_date, 0, 0, 0, 0)
        # Card 1 is clearly strongest, card 2 a close second, card 3 well behind.
        rows = [row(1, 12.0), row(2, 10.0), row(3, 2.0)]
        tracking_store.record_budget_picks("raw", 3, "2031-01-06", ["1||Holofoil"])  # shown yesterday
        tracking_store.record_budget_picks("raw", 3, "2031-01-01", ["2||Holofoil"])  # too long ago to count
        with patch.object(budget_builders, "q", return_value=(columns, rows)):
            first = budget_builders.budget_builder_recommendations(budget=100, min_price=5, limit=2, category_id=3)
            again = budget_builders.budget_builder_recommendations(budget=100, min_price=5, limit=2, category_id=3)
        ids = [item["productId"] for item in first["items"]]
        self.assertEqual(ids, [2, 3])              # card 1 rests a day despite the best score
        self.assertEqual(first["rotated_out"], 1)
        self.assertEqual([item["productId"] for item in again["items"]], ids)  # stable within the day
        # Today's default picks are recorded for tomorrow's rotation.
        recorded = tracking_store.recent_budget_picks("raw", 3, "2031-01-08", 1)
        self.assertEqual({key for key in recorded if key in {"1||Holofoil", "2||Holofoil", "3||Holofoil"}},
                         {"2||Holofoil", "3||Holofoil"})
        # A Keep or "New picks" view is not recorded.
        with patch.object(budget_builders, "q", return_value=(columns, [row(1, 12.0, "2031-01-08"), row(3, 2.0, "2031-01-08")])):
            budget_builders.budget_builder_recommendations(budget=100, min_price=5, limit=1, exclude_keys="2||Holofoil", category_id=3)
        self.assertNotIn("1||Holofoil", tracking_store.recent_budget_picks("raw", 3, "2031-01-09", 1))

    @patch.object(budget_builders, "_select_budget_candidates", return_value=[])
    @patch.object(budget_builders, "screener_snapshot_from", return_value="pokemon_screener_snapshot")
    @patch.object(budget_builders, "q", return_value=([], []))
    def test_budget_builder_supports_max_price_and_no_limit(self, q_mock, _snapshot_mock, select_mock):
        payload = budget_builders.budget_builder_recommendations(
            budget=1500,
            min_price=5,
            max_price=50,
            limit=0,
            category_id=85,
        )

        sql = q_mock.call_args.args[0]
        self.assertIn("COALESCE(s.latest_price, 0) <= 50.0", sql)
        self.assertEqual(select_mock.call_args.kwargs["limit"], 500)
        self.assertEqual(payload["max_price"], 50.0)

    @patch.object(budget_builders, "screener_snapshot_from", return_value="pokemon_screener_snapshot")
    @patch.object(budget_builders, "category_config", return_value=budget_builders.category_config(3))
    @patch.object(
        budget_builders,
        "q",
        return_value=(
            [
                "latest_date",
                "groupId",
                "groupName",
                "productId",
                "productName",
                "imageUrl",
                "rarity",
                "number",
                "productClass",
                "productKind",
                "subTypeName",
                "latest_price",
                "roc_7d_pct",
                "roc_30d_pct",
                "roc_90d_pct",
                "price_vs_sma30_pct",
                "price_vs_sma90_pct",
                "acceleration_7d_vs_30d",
                "trend_score",
                "recent_observations_7d",
                "recent_distinct_prices_7d",
                "recent_distinct_prices_30d",
                "last_change_date",
                "good_buys_default_flag",
                "early_uptrends_default_flag",
                "under_the_radar_default_flag",
                "breakout_90d_flag",
            ],
            [
                ("2026-05-27", 101, "Surging Sparks", 1, "Card Alpha", "https://img/1.png", "Illustration Rare", "101/191", "card", "card", "Holofoil", 42.0, 5.4, 7.5, 12.0, 4.0, 5.0, 2.4, 41.0, 8, 4, 11, "2026-05-27", 0, 1, 1, 0),
                ("2026-05-27", 102, "Twilight Masquerade", 2, "Card Beta", "https://img/2.png", "Special Illustration Rare", "205/167", "card", "card", "Holofoil", 58.0, 6.1, 10.0, 18.0, 6.0, 7.0, 3.1, 47.0, 8, 5, 12, "2026-05-27", 1, 1, 0, 1),
                ("2026-05-27", 103, "Journey Together", 4, "Card Delta", "https://img/4.png", "Illustration Rare", "121/159", "card", "card", "Holofoil", 27.0, 3.9, 5.4, 8.0, 3.0, 3.0, 1.8, 22.0, 8, 4, 7, "2026-05-27", 0, 0, 1, 0),
            ],
        ),
    )
    def test_budget_builder_can_exclude_owned_card(self, _q_mock, _category_config_mock, _snapshot_mock):
        payload = budget_builders.budget_builder_recommendations(
            budget=150,
            min_price=5,
            limit=4,
            max_per_set=2,
            rarities="illustration_rare,special_illustration_rare",
            exclude_keys="1||Holofoil",
            category_id=3,
        )

        self.assertEqual([item["productId"] for item in payload["items"]], [2, 4])
        self.assertEqual(payload["exclude_keys"], ["1||Holofoil"])

    @patch.object(budget_builders, "screener_snapshot_from", return_value="pokemon_screener_snapshot")
    @patch.object(budget_builders, "category_config", return_value=budget_builders.category_config(3))
    @patch.object(
        budget_builders,
        "q",
        return_value=(
            [
                "latest_date",
                "groupId",
                "groupName",
                "productId",
                "productName",
                "imageUrl",
                "rarity",
                "number",
                "productClass",
                "productKind",
                "subTypeName",
                "latest_price",
                "roc_7d_pct",
                "roc_30d_pct",
                "roc_90d_pct",
                "price_vs_sma30_pct",
                "price_vs_sma90_pct",
                "acceleration_7d_vs_30d",
                "trend_score",
                "recent_observations_7d",
                "recent_distinct_prices_7d",
                "recent_distinct_prices_30d",
                "last_change_date",
                "good_buys_default_flag",
                "early_uptrends_default_flag",
                "under_the_radar_default_flag",
                "breakout_90d_flag",
            ],
            [
                ("2026-05-27", 101, "Surging Sparks", 1, "Pikachu", "https://img/1.png", "Illustration Rare", "101/191", "card", "card", "Holofoil", 42.0, 8.4, 9.5, 12.0, 4.0, 5.0, 2.4, 41.0, 8, 4, 11, "2026-05-27", 0, 1, 1, 0),
                ("2026-05-27", 102, "Journey Together", 2, "Pikachu", "https://img/2.png", "Illustration Rare", "121/159", "card", "card", "Reverse Holofoil", 39.0, 8.1, 9.1, 11.0, 4.0, 5.0, 2.3, 40.0, 8, 4, 10, "2026-05-27", 0, 1, 1, 0),
                ("2026-05-27", 103, "Twilight Masquerade", 3, "Raichu", "https://img/3.png", "Illustration Rare", "77/167", "card", "card", "Holofoil", 31.0, 7.2, 8.4, 10.0, 4.0, 5.0, 2.0, 36.0, 8, 4, 9, "2026-05-27", 0, 1, 1, 0),
            ],
        ),
    )
    def test_budget_builder_duplicate_toggle_can_allow_repeat_names(self, _q_mock, _category_config_mock, _snapshot_mock):
        without_duplicates = budget_builders.budget_builder_recommendations(
            budget=150,
            min_price=5,
            limit=3,
            max_per_set=2,
            rarities="illustration_rare",
            allow_duplicates=False,
            category_id=3,
        )
        with_duplicates = budget_builders.budget_builder_recommendations(
            budget=150,
            min_price=5,
            limit=3,
            max_per_set=2,
            rarities="illustration_rare",
            allow_duplicates=True,
            category_id=3,
        )

        self.assertEqual([item["productId"] for item in without_duplicates["items"]], [1, 3])
        self.assertEqual([item["productId"] for item in with_duplicates["items"]], [1, 2, 3])
        self.assertFalse(without_duplicates["allow_duplicates"])
        self.assertTrue(with_duplicates["allow_duplicates"])

    def test_search_short_queries_return_empty_payload(self):
        response = self.client.get("/search", params={"query": "a"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["items"], [])
        self.assertEqual(response.json()["total_count"], 0)

    def test_search_sql_supports_card_and_set_token_queries(self):
        with patch.object(catalog_routes.search_index, "query", return_value=(["kind"], [])) as q_mock:
            catalog_routes.search(query="zekrom brilliant stars", limit=12, category_id=3)

        sql = "\n".join(call.args[1] for call in q_mock.call_args_list)
        self.assertIn("zekrom", sql.lower())
        self.assertIn("brilliant", sql.lower())
        self.assertIn("p.name_lc LIKE", sql)
        self.assertIn("p.set_lc LIKE", sql)
        self.assertIn("AND", sql)

    def test_search_sql_supports_set_code_tokens_on_product_matches(self):
        with patch.object(catalog_routes.search_index, "query", return_value=(["kind"], [])) as q_mock:
            catalog_routes.search(query="zekrom jtg", limit=12, category_id=3)

        sql = "\n".join(call.args[1] for call in q_mock.call_args_list)
        self.assertIn("p.code_lc LIKE", sql)
        self.assertIn("jtg", sql.lower())

    def test_universe_sql_can_filter_specific_product_and_subtype(self):
        with patch.object(catalog_routes, "q", return_value=(["productId"], [(1,)])) as q_mock, patch.object(
            catalog_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(catalog_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"), patch.object(
            catalog_routes, "category_config", return_value=catalog_routes.category_config(3)
        ):
            payload = catalog_routes.universe(product_id=123, sub_type_name="Normal", limit=10, category_id=3)

        sql = q_mock.call_args[0][0]
        self.assertIn("s.productId = 123", sql)
        self.assertIn("COALESCE(s.subTypeName, '') = 'Normal'", sql)
        self.assertEqual(payload["rows"], [(1,)])

    def test_universe_sql_can_filter_multiple_keys(self):
        with patch.object(catalog_routes, "q", return_value=(["productId"], [(1,), (2,)])) as q_mock, patch.object(
            catalog_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(catalog_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"), patch.object(
            catalog_routes, "category_config", return_value=catalog_routes.category_config(3)
        ):
            catalog_routes.universe(keys="123||Normal,456||Reverse Holofoil", limit=10, category_id=3)

        sql = q_mock.call_args[0][0]
        self.assertIn("(s.productId = 123 AND COALESCE(s.subTypeName, '') = 'Normal')", sql)
        self.assertIn("(s.productId = 456 AND COALESCE(s.subTypeName, '') = 'Reverse Holofoil')", sql)

    def test_product_picker_sql_supports_offset(self):
        with patch.object(catalog_routes, "q", return_value=(["productId"], [])) as q_mock, patch.object(
            catalog_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(catalog_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"), patch.object(
            catalog_routes, "category_config", return_value=catalog_routes.category_config(3)
        ):
            catalog_routes.product_picker(limit=1000, offset=2000, category_id=3)

        sql = q_mock.call_args[0][0]
        self.assertIn("OFFSET 2000", sql)
        self.assertIn("LIMIT 1000", sql)

    def test_groups_sql_supports_offset(self):
        with patch.object(catalog_routes, "q", return_value=(["groupId"], [])) as q_mock, patch.object(
            catalog_routes, "prices_from", return_value="prices_source"
        ), patch.object(catalog_routes, "groups_from", return_value="groups_source"), patch.object(
            catalog_routes, "product_signal_from", return_value="product_signal_source"
        ), patch.object(
            catalog_routes, "category_config", return_value=catalog_routes.category_config(85)
        ):
            catalog_routes.groups(limit=500, offset=1000, category_id=85)

        sql = q_mock.call_args[0][0]
        self.assertIn("OFFSET 1000", sql)
        self.assertIn("LIMIT 500", sql)

    @patch.object(feedback_routes, "create_bug_report", return_value=17)
    def test_bug_report_submission_persists_structured_payload(self, create_bug_report_mock):
        response = self.client.post(
            "/bug_reports",
            json={
                "title": "Tracked prices missing",
                "details": "Tracked items on mobile were rendering n/a after refresh.",
                "expected": "Tracked prices should stay visible.",
                "page_path": "/dashboard",
                "page_url": "https://market.poke6s.com/dashboard",
                "category_id": 3,
                "tab": "tracked_items",
                "segment": "cards",
                "chart_mode": "product",
                "product_key": "123||Normal",
                "group_id": 456,
                "search_query": "venusaur",
                "reporter_username": "adam",
                "user_agent": "pytest",
            },
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"ok": True, "id": 17})
        payload = create_bug_report_mock.call_args[0][0]
        self.assertEqual(payload["title"], "Tracked prices missing")
        self.assertEqual(payload["tab"], "tracked_items")
        self.assertIn('"discord_status": "not_configured"', payload["context_json"])

    def test_bug_report_submission_rejects_short_details(self):
        response = self.client.post(
            "/bug_reports",
            json={
                "title": "Nope",
                "details": "too short",
            },
        )

        self.assertEqual(response.status_code, 400)
        self.assertIn("Details must be at least 10 characters", response.text)

    def test_mobile_review_note_requires_admin(self):
        response = self.client.post("/m-next/review-notes", data={"details": "A private review note"})
        self.assertEqual(response.status_code, 401)

    @patch.object(feedback_routes, "create_bug_report", return_value=42)
    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_mobile_review_note_saves_context_and_multiple_files(self, _get_session_user_mock, create_mock):
        with TemporaryDirectory() as tmpdir, patch.object(feedback_routes, "REVIEW_NOTE_ATTACHMENTS_DIR", Path(tmpdir)):
            response = self.client.post(
                "/m-next/review-notes",
                cookies={"pm_tracking_token": "token"},
                data={
                    "details": "The card buttons overlap here.",
                    "context": '{"page_url":"https://market.poke6s.com/m-next?list=top_movers","list":"top_movers","product_key":"123||Normal"}',
                },
                files=[
                    ("files", ("screen.png", b"png bytes", "image/png")),
                    ("files", ("notes.txt", b"extra details", "text/plain")),
                ],
            )
            saved_files = list(Path(tmpdir).iterdir())

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"ok": True, "id": 42, "attachments": 2})
        self.assertEqual(len(saved_files), 2)
        payload = create_mock.call_args[0][0]
        self.assertEqual(payload["reporter_username"], "owner@example.com")
        self.assertEqual(payload["tab"], "top_movers")
        self.assertEqual(payload["product_key"], "123||Normal")
        context = __import__("json").loads(payload["context_json"])
        self.assertTrue(context["review_note"])
        self.assertEqual([item["filename"] for item in context["attachments"]], ["screen.png", "notes.txt"])

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_mobile_review_attachment_download_is_admin_only(self, _get_session_user_mock):
        stored_name = "a" * 32
        with TemporaryDirectory() as tmpdir, patch.object(feedback_routes, "REVIEW_NOTE_ATTACHMENTS_DIR", Path(tmpdir)):
            (Path(tmpdir) / stored_name).write_bytes(b"private file")
            response = self.client.get(
                f"/m-next/review-attachments/{stored_name}",
                cookies={"pm_tracking_token": "token"},
            )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, b"private file")
        self.assertEqual(response.headers["x-content-type-options"], "nosniff")

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_supplier_pages_moved_to_the_store_admin(self, _get_session_user_mock):
        """Supplier Profitability moved 2026-11-21, Supplier Pricing 2026-11-22; the code and its
        tests are in storefront/admin/ (supplier_profit.py, supplier_quotes.py) and
        storefront/tests/ (test_admin_suppliers.py, test_admin_supplier_quotes.py)."""
        for path in ("/supplier-profitability", "/supplier-pricing"):
            response = self.client.get(path, cookies={"pm_tracking_token": "token"}, follow_redirects=False)
            self.assertEqual(response.status_code, 302)
            self.assertEqual(response.headers["location"], f"{api.STORE_ADMIN_URL}{path}")
        self.assertEqual(self.client.get("/supplier-profitability/fx", cookies={"pm_tracking_token": "token"}).status_code, 404)
        for gone in ("/supplier-profitability/data", "/supplier-pricing/enrich", "/supplier-pricing/save"):
            self.assertEqual(self.client.post(gone, json={}, cookies={"pm_tracking_token": "token"}).status_code, 404, gone)

    @patch.object(feedback_routes, "create_bug_report", return_value=43)
    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_review_note_records_the_desktop_app_page_and_ignores_unknown_pages(self, _get_session_user_mock, create_mock):
        for page_path, expected in (("/", "/"), ("/admin", "/m-next")):
            response = self.client.post(
                "/m-next/review-notes",
                headers={"Authorization": "Bearer token"},
                data={"details": "Tooltip needs a tap on iPad.", "context": f'{{"page_path":"{page_path}","list":"sma30_holds"}}'},
            )
            self.assertEqual(response.status_code, 200)
            self.assertEqual(create_mock.call_args[0][0]["page_path"], expected)

    def test_desktop_app_has_the_owner_review_note_tab(self):
        html = (Path(__file__).resolve().parents[1] / "scripts" / "dashboards" / "desktop_home.html").read_text(encoding="utf-8")
        self.assertIn('id="reviewTab"', html)
        self.assertIn("showReviewTab();", html)
        self.assertIn('page_path: "/"', html)

    @patch.object(feedback_routes, "list_bug_reports", return_value=[{"id": 1, "title": "Example"}])
    def test_bug_report_list_route_returns_items(self, list_bug_reports_mock):
        with patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})()):
            response = self.client.get("/bug_reports?limit=50", cookies={"pm_tracking_token": "token"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"items": [{"id": 1, "title": "Example"}]})
        list_bug_reports_mock.assert_called_once_with(limit=50)

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "collector1", "user_id": 2})())
    def test_bug_report_list_route_blocks_non_admin(self, _get_session_user_mock):
        response = self.client.get("/bug_reports?limit=50", cookies={"pm_tracking_token": "token"})

        self.assertEqual(response.status_code, 403)

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@example.com", "user_id": 1})())
    def test_tracking_session_status_returns_admin_flag(self, _get_session_user_mock):
        response = self.client.get("/tracking/session", headers={"Authorization": "Bearer token"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["user"]["username"], "owner@example.com")
        self.assertTrue(response.json()["user"]["is_admin"])

    def test_admin_requires_exact_admin_email(self):
        # The admin list is set for tests in tests/conftest.py (owner@example.com).
        self.assertTrue(tracking_routes.is_admin_username("OWNER@example.com "))
        for lookalike in ("owner", "owner@evil.example", "owner@example.com.evil.example", ""):
            self.assertFalse(tracking_routes.is_admin_username(lookalike), lookalike)

    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "owner@evil.example", "user_id": 3})())
    def test_admin_pages_reject_lookalike_usernames(self, _get_session_user_mock):
        response = self.client.get("/supplier-pricing", cookies={"pm_tracking_token": "token"})

        self.assertEqual(response.status_code, 403)

    def test_pin_sign_in_is_retired(self):
        response = self.client.post(
            "/tracking/session",
            json={"username": "owner@evil.example", "pin": "1234", "action": "create"},
        )

        self.assertEqual(response.status_code, 410)

    @patch.object(tracking_routes, "GOOGLE_CLIENT_ID", "google-client-id")
    def test_tracking_auth_config_exposes_google_client_state(self):
        response = self.client.get("/tracking/auth_config")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {"google_enabled": True, "google_client_id": "google-client-id"},
        )

    @patch.object(tracking_routes, "create_session", return_value="session-token")
    @patch.object(tracking_routes, "get_user_by_username", return_value={"id": 7, "username": "collector@example.com"})
    @patch.object(tracking_routes, "verify_google_identity_token", return_value={"email": "collector@example.com", "sub": "abc123"})
    def test_tracking_google_session_reuses_existing_user(
        self,
        verify_google_identity_token_mock,
        get_user_by_username_mock,
        create_session_mock,
    ):
        response = self.client.post("/tracking/google_session", json={"credential": "google-token"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["token"], "session-token")
        self.assertEqual(response.json()["user"]["username"], "collector@example.com")
        self.assertFalse(response.json()["user"]["is_admin"])
        verify_google_identity_token_mock.assert_called_once_with("google-token")
        get_user_by_username_mock.assert_called_once_with("collector@example.com")
        create_session_mock.assert_called_once_with(7)

    @patch.object(tracking_routes, "create_session", return_value="session-token")
    @patch.object(tracking_routes, "create_google_user", return_value=11)
    @patch.object(tracking_routes, "get_user_by_username", return_value=None)
    @patch.object(tracking_routes, "verify_google_identity_token", return_value={"email": "newuser@example.com", "sub": "abc123"})
    def test_tracking_google_session_creates_missing_user(
        self,
        verify_google_identity_token_mock,
        get_user_by_username_mock,
        create_google_user_mock,
        create_session_mock,
    ):
        response = self.client.post("/tracking/google_session", json={"credential": "google-token"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["user"]["username"], "newuser@example.com")
        verify_google_identity_token_mock.assert_called_once_with("google-token")
        get_user_by_username_mock.assert_called_once_with("newuser@example.com")
        create_google_user_mock.assert_called_once_with("newuser@example.com")
        create_session_mock.assert_called_once_with(11)

    @patch.object(tracking_routes, "delete_user")
    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "collector@example.com", "user_id": 9})())
    def test_tracking_account_delete_requires_session_but_not_pin(self, _get_session_user_mock, delete_user_mock):
        response = self.client.request("DELETE", "/tracking/account", headers={"Authorization": "Bearer token"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"ok": True})
        delete_user_mock.assert_called_once_with(9)

    @patch.object(tracking_routes, "list_saved_views_for_user", return_value=[{
        "id": 12,
        "name": "Stamped Movers",
        "category_id": 3,
        "ticker_enabled": True,
        "created_at": "2026-05-13T09:03:00+00:00",
        "updated_at": "2026-05-13T09:03:00+00:00",
        "state_json": '{"category_id": 3, "tab": "group_products", "segment": "cards"}',
    }])
    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "collector@example.com", "user_id": 9})())
    def test_tracking_saved_views_list_returns_saved_view_payload(self, _get_session_user_mock, list_saved_views_mock):
        response = self.client.get("/tracking/views", headers={"Authorization": "Bearer token"})

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload["items"][0]["name"], "Stamped Movers")
        self.assertEqual(payload["items"][0]["state"]["tab"], "group_products")
        self.assertTrue(payload["items"][0]["ticker_enabled"])
        list_saved_views_mock.assert_called_once_with(9)

    @patch.object(tracking_routes, "save_saved_view", return_value={
        "id": 12,
        "name": "Stamped Movers",
        "category_id": 3,
        "ticker_enabled": True,
        "created_at": "2026-05-13T09:03:00+00:00",
        "updated_at": "2026-05-13T09:03:00+00:00",
        "state_json": '{"category_id": 3, "tab": "group_products", "segment": "cards", "browse_set_filters": ["hits"]}',
    })
    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "collector@example.com", "user_id": 9})())
    def test_tracking_saved_views_upsert_normalizes_state(self, _get_session_user_mock, save_saved_view_mock):
        response = self.client.post(
            "/tracking/views",
            headers={"Authorization": "Bearer token"},
            json={
                "name": "Stamped Movers",
                "ticker_enabled": True,
                "state": {
                    "category_id": 3,
                    "tab": "group_products",
                    "segment": "cards",
                    "browse_set_filters": ["hits"],
                },
            },
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["item"]["state"]["browse_set_filters"], ["hits"])
        save_saved_view_mock.assert_called_once()
        self.assertEqual(save_saved_view_mock.call_args.kwargs["name"], "Stamped Movers")
        self.assertTrue(save_saved_view_mock.call_args.kwargs["ticker_enabled"])

    @patch.object(tracking_routes, "delete_saved_view")
    @patch.object(tracking_routes, "get_session_user", return_value=type("SessionUser", (), {"username": "collector@example.com", "user_id": 9})())
    def test_tracking_saved_views_delete_scopes_to_signed_in_user(self, _get_session_user_mock, delete_saved_view_mock):
        response = self.client.request("DELETE", "/tracking/views/12", headers={"Authorization": "Bearer token"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"ok": True})
        delete_saved_view_mock.assert_called_once_with(9, 12)

    def test_small_dips_rules(self):
        with patch.object(screener_routes, "q", return_value=(["groupName"], [])) as q_mock, patch.object(
            screener_routes, "product_signal_from", return_value="signal_snapshot"
        ), patch.object(screener_routes, "screener_snapshot_from", return_value="screener_snap"):
            screener_routes.small_dips(category_id=3, max_price=80)
        sql = q_mock.call_args[0][0]
        self.assertIn("roc_90d_pct >= 15.0", sql)
        # Reworked 2026-12-05: no run-ups over 60%, smoothest climb first.
        self.assertIn("roc_90d_pct <= 60.0", sql)
        self.assertIn("move_climb_drawdown_pct FROM screener_snap", sql)
        self.assertIn("ORDER BY climb_drawdown_pct ASC NULLS LAST, roc_90d_pct DESC", sql)
        self.assertIn("off_high_pct BETWEEN 3.0 AND 12.0", sql)
        self.assertIn("price_vs_sma30_pct BETWEEN -6.0 AND 1.0", sql)
        self.assertIn("roc_7d_pct <= 0", sql)
        self.assertIn("productKind = 'card'", sql)
        self.assertIn("AND latest_price <= 80", sql)

    def test_small_dips_works_without_the_screener_snapshot(self):
        def missing(_cid):
            raise screener_routes.HTTPException(status_code=500, detail="missing")

        with patch.object(screener_routes, "q", return_value=(["groupName"], [])) as q_mock, patch.object(
            screener_routes, "product_signal_from", return_value="signal_snapshot"
        ), patch.object(screener_routes, "screener_snapshot_from", side_effect=missing):
            screener_routes.small_dips(category_id=3)
        sql = q_mock.call_args[0][0]
        self.assertIn("CAST(NULL AS DOUBLE) AS climb_drawdown_pct", sql)
        self.assertNotIn("LEFT JOIN", sql)

    def test_good_buys_reads_own_dips_and_set_dips_reads_whole_set_dips(self):
        with patch.object(screener_routes, "q", return_value=(["groupName"], [])) as q_mock, patch.object(
            screener_routes, "product_signal_from", return_value="signal_snapshot"
        ):
            screener_routes.good_buys(category_id=3, min_price=25, max_price=80)
            own_sql = q_mock.call_args[0][0]
            screener_routes.set_dips(category_id=3, product_kind="sealed")
            set_sql = q_mock.call_args[0][0]

        self.assertIn("pullback_kind = 'own'", own_sql)
        self.assertIn("AND latest_price >= 25", own_sql)
        self.assertIn("AND latest_price <= 80", own_sql)
        self.assertIn("ultra rare", own_sql.lower())
        self.assertIn("pullback_kind = 'set'", set_sql)
        self.assertIn("productKind = 'sealed'", set_sql)
        # Whole-set Dips is grouped by set, biggest set first (2026-12-07); Pullbacks keeps its order.
        self.assertIn("ORDER BY COUNT(*) OVER (PARTITION BY groupId) DESC, groupName", set_sql)
        self.assertIn("ORDER BY vs_band_pts ASC", own_sql)
        self.assertNotIn("ultra rare", set_sql.lower())


    def test_top_movers_defaults_require_stronger_recent_activity(self):
        with patch.object(screener_routes, "q", return_value=(["productId"], [])) as q_mock, patch.object(
            screener_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(screener_routes, "category_config", return_value=screener_routes.category_config(3)):
            screener_routes.top_movers(category_id=3)

        sql = q_mock.call_args[0][0]
        self.assertIn("COALESCE(top_mover_signal_days, 0) >= 4", sql)
        self.assertIn("COALESCE(top_mover_recent_observations, 0) >= 5", sql)
        self.assertIn("COALESCE(top_mover_recent_distinct_prices, 0) >= 4", sql)
        self.assertIn("top_mover_last_change_date >= latest_date - INTERVAL 3 DAY", sql)
        self.assertIn("ORDER BY", sql)
        self.assertIn("top_mover_recent_distinct_prices DESC", sql)
        self.assertIn("top_mover_signal_days DESC", sql)
        # Only gains that clear fees (15%+) are listed (2026-12-04).
        self.assertIn("roc_30d_pct >= 15.0", sql)

    def test_top_movers_live_query_uses_quality_tiebreakers(self):
        with patch.object(screener_routes, "q", return_value=(["productId"], [])) as q_mock, patch.object(
            screener_routes, "prices_from", return_value="prices_source"
        ), patch.object(screener_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"), patch.object(
            screener_routes, "category_config", return_value=screener_routes.category_config(3)
        ):
            screener_routes.top_movers(category_id=3, recent_variation_window_days=10)

        sql = q_mock.call_args[0][0]
        self.assertIn("COALESCE(rv.recent_observations, 0) >= 5", sql)
        self.assertIn("COALESCE(rv.recent_distinct_prices, 0) >= 4", sql)
        self.assertIn("ra.last_change_date >= (SELECT max_date FROM d) - INTERVAL 3 DAY", sql)
        self.assertIn("ORDER BY", sql)
        self.assertIn("rv.recent_distinct_prices DESC", sql)
        self.assertIn("a.signal_days DESC", sql)
        self.assertIn("(b.p_now / b.p_prior - 1) * 100 >= 15.0", sql)

    def test_time_to_buy_uses_recent_variance_floor_logic(self):
        with patch.object(screener_routes, "q", return_value=(["groupName"], [])) as q_mock, patch.object(
            screener_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(screener_routes, "prices_from", return_value="prices_source"), patch.object(
            screener_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"
        ), patch.object(screener_routes, "category_config", return_value=screener_routes.category_config(3)):
            screener_routes.time_to_buy(category_id=3, group_id=123, product_kind="card")

        sql = q_mock.call_args[0][0]
        self.assertIn("latest_price <= latest_sma30", sql)
        self.assertIn("recent_low", sql)
        self.assertIn("recent_high", sql)
        self.assertIn("variance_to_current_pct", sql)
        self.assertIn("recent_distinct_prices_30d", sql)
        self.assertIn(">= 10", sql)
        self.assertIn("AND COALESCE(m.productKind, s.productKind, '') = 'card'", sql)
        self.assertIn("AND s.groupId = 123", sql)

    def test_time_to_buy_requires_a_selected_set(self):
        result = screener_routes.time_to_buy(category_id=3)
        self.assertEqual(result.get("rows"), [])
        self.assertEqual(result.get("columns"), [])

    def test_time_to_buy_can_filter_to_one_set(self):
        with patch.object(screener_routes, "q", return_value=(["groupName"], [])) as q_mock, patch.object(
            screener_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(screener_routes, "prices_from", return_value="prices_source"), patch.object(
            screener_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"
        ), patch.object(screener_routes, "category_config", return_value=screener_routes.category_config(85)):
            screener_routes.time_to_buy(category_id=85, group_id=606)

        sql = q_mock.call_args[0][0]
        self.assertIn("AND s.groupId = 606", sql)

    def test_group_products_honors_product_kind_filter(self):
        with patch.object(catalog_routes, "q", return_value=(["productId"], [])) as q_mock, patch.object(
            catalog_routes, "prices_from", return_value="prices_source"
        ), patch.object(catalog_routes, "product_signal_from", return_value="signal_source"), patch.object(
            catalog_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"
        ), patch.object(catalog_routes, "category_config", return_value=catalog_routes.category_config(3)):
            catalog_routes.group_products(groupId=99, product_kind="sealed")

        sql = q_mock.call_args[0][0]
        self.assertIn("AND m.productKind = 'sealed'", sql)

    def test_group_products_can_apply_server_side_browse_set_filters(self):
        cols = ["productName", "groupName", "rarity", "subTypeName", "productId"]
        rows = [
            ("Common Card", "Black Bolt", "Common", "", 1),
            ("Special Card", "Black Bolt", "Special Illustration Rare", "", 2),
        ]
        with patch.object(catalog_routes, "q", return_value=(cols, rows)), patch.object(
            catalog_routes, "prices_from", return_value="prices_source"
        ), patch.object(catalog_routes, "product_signal_from", return_value="signal_source"), patch.object(
            catalog_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"
        ), patch.object(catalog_routes, "category_config", return_value=catalog_routes.category_config(3)):
            result = catalog_routes.group_products(groupId=99, product_kind="card", filters="ir_plus")

        self.assertEqual(len(result["rows"]), 1)
        self.assertEqual(result["rows"][0][0], "Special Card")
        self.assertIn("common", result["available_filters"])
        self.assertIn("ir_plus", result["available_filters"])

    def test_starting_to_move_lists_read_their_snapshot_flags(self):
        """Early Movers, Under the Radar and Breakouts read the nightly flags (move_lists.py)."""
        for route, key in ((screener_routes.early_uptrends, "early_uptrends"), (screener_routes.under_the_radar, "under_the_radar"),
                           (screener_routes.breakouts, "breakouts"), (screener_routes.confirmed_uptrends, "confirmed_uptrends"),
                           (screener_routes.sma30_holds, "sma30_holds")):
            with patch.object(screener_routes, "q", return_value=(["productId"], [])) as q_mock, patch.object(
                screener_routes, "screener_snapshot_from", return_value="screener_snapshot"
            ), patch.object(screener_routes, "category_config", return_value=screener_routes.category_config(85)):
                route(product_kind="card", category_id=85)
            sql = q_mock.call_args[0][0]
            self.assertIn(f"{key}_default_flag = 1", sql, key)
            self.assertIn(f"ORDER BY {key}_default_rank", sql, key)
            self.assertIn("AND productKind = 'card'", sql, key)
            self.assertIn("FROM screener_snapshot", sql, key)

    def test_starting_to_move_lists_are_empty_without_the_snapshot(self):
        with patch.object(screener_routes, "q") as q_mock, patch.object(
            screener_routes, "screener_snapshot_from", side_effect=screener_routes.HTTPException(status_code=404, detail="missing")
        ):
            self.assertEqual(screener_routes.breakouts(category_id=3), {"columns": [], "rows": []})
        q_mock.assert_not_called()

    def test_under_the_radar_uses_precomputed_default_ranking(self):
        with patch.object(screener_routes, "q", return_value=(["productId"], [])) as q_mock, patch.object(
            screener_routes, "screener_snapshot_from", return_value="screener_snapshot"
        ), patch.object(screener_routes, "category_config", return_value=screener_routes.category_config(3)):
            screener_routes.under_the_radar(category_id=3)

        sql = q_mock.call_args[0][0]
        self.assertIn("under_the_radar_default_flag = 1", sql)
        self.assertIn("ORDER BY under_the_radar_default_rank", sql)
        self.assertNotIn("recent_prices AS", sql)

    def test_time_to_buy_returns_available_browse_set_filters(self):
        cols = ["productName", "groupName", "rarity", "subTypeName", "productId"]
        rows = [
            ("Ball Variant", "White Flare", "Common", "Poke Ball Pattern", 1),
            ("Hit Variant", "White Flare", "Double Rare", "", 2),
        ]
        with patch.object(screener_routes, "q", return_value=(cols, rows)), patch.object(
            screener_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(screener_routes, "prices_from", return_value="prices_source"), patch.object(
            screener_routes, "build_metadata_cte", return_value="metadata AS (SELECT 1)"
        ), patch.object(screener_routes, "category_config", return_value=screener_routes.category_config(3)):
            result = screener_routes.time_to_buy(category_id=3, group_id=123, product_kind="card", filters="pokeball_holo")

        self.assertEqual(len(result["rows"]), 1)
        self.assertEqual(result["rows"][0][0], "Ball Variant")
        self.assertIn("pokeball_holo", result["available_filters"])

    def test_tracking_items_resolve_assembles_rows_server_side(self):
        universe_payload = {
            "columns": [
                "productId",
                "subTypeName",
                "groupId",
                "groupName",
                "productName",
                "imageUrl",
                "rarity",
                "number",
                "productClass",
                "productKind",
                "latest_price",
                "latest_date",
            ],
            "rows": [
                [123, "Normal", 77, "Test Set", "Test Card", "img.png", "Rare", "12/99", "card", "card", 9.5, "2026-04-14"],
            ],
        }
        with patch.object(catalog_routes, "universe", return_value=universe_payload):
            result = catalog_routes.tracking_items_resolve(
                {
                    "category_id": 3,
                    "segment": "cards",
                    "tracked_tag": "favorite",
                    "tracked_sort": "productName",
                    "items": [
                        {"category_id": 3, "product_id": 123, "sub_type_name": "Normal", "tag": "favorite"},
                        {"category_id": 3, "product_id": 123, "sub_type_name": "Normal", "tag": "watchlist"},
                    ],
                }
            )

        self.assertEqual(result["columns"][0], "productId")
        self.assertEqual(len(result["rows"]), 1)
        self.assertEqual(result["rows"][0][2], "Test Card")
        self.assertEqual(result["rows"][0][-1], "Favorite, Watchlist")

    def test_browse_species_returns_sorted_species_rows(self):
        search_payload = {
            "items": [
                {
                    "kind": "product",
                    "productId": 2,
                    "groupId": 10,
                    "groupName": "Set B",
                    "productName": "Pikachu - 010/100",
                    "imageUrl": "b.png",
                    "rarity": "Common",
                    "number": "010/100",
                    "productClass": "card",
                    "productKind": "card",
                    "subTypeName": "Normal",
                    "latest_price": 2.5,
                    "latest_date": "2026-04-14",
                    "title": "Pikachu - 010/100",
                },
                {
                    "kind": "product",
                    "productId": 1,
                    "groupId": 9,
                    "groupName": "Set A",
                    "productName": "Pikachu - 002/100",
                    "imageUrl": "a.png",
                    "rarity": "Rare",
                    "number": "002/100",
                    "productClass": "card",
                    "productKind": "card",
                    "subTypeName": "Normal",
                    "latest_price": 4.0,
                    "latest_date": "2026-04-14",
                    "title": "Pikachu - 002/100",
                },
                {"kind": "set", "groupId": 99, "title": "Pikachu Set"},
            ]
        }
        with patch.object(catalog_routes, "search", return_value=search_payload):
            result = catalog_routes.browse_species("Pikachu")

        self.assertEqual(result["species_query"], "pikachu")
        self.assertEqual(len(result["rows"]), 2)
        self.assertEqual(result["rows"][0][0], 1)
        self.assertEqual(result["rows"][1][0], 2)

    def _store_db(self, rows):
        """A throwaway store database with just the columns /store_link reads."""
        import sqlite3, tempfile
        folder = tempfile.mkdtemp()
        path = catalog_routes.Path(folder) / "store.db"
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE products (sku TEXT, title TEXT, slug TEXT, tcgplayer_product_ids TEXT,"
                     " visible INTEGER, track_stock INTEGER, stock INTEGER, price_cents INTEGER)")
        conn.executemany("INSERT INTO products VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
        conn.commit()
        conn.close()
        return path

    def test_store_link_points_at_the_store_product_page(self):
        path = self._store_db([("ENG-DR-ART", "DR art set", "dr-art", "635053|649711", 1, 1, 2, 3499)])
        with patch.object(catalog_routes, "STORE_DB", path):
            result = catalog_routes.store_link(product_id=649711)
        self.assertEqual(result, {"listed": True, "sku": "ENG-DR-ART", "title": "DR art set",
                                  "url": f"{catalog_routes.OUR_STORE_URL}/p/dr-art"})

    def test_store_link_hides_hidden_sold_out_and_partial_id_matches(self):
        path = self._store_db([
            ("HIDDEN", "Hidden", "hidden", "111", 0, 1, 5, 100),
            ("SOLD-OUT", "Sold out", "sold-out", "222", 1, 1, 0, 100),
            ("LONGER-ID", "Longer id", "longer", "13333", 1, 1, 5, 100),
        ])
        with patch.object(catalog_routes, "STORE_DB", path):
            for product_id in (111, 222, 3333):
                self.assertEqual(catalog_routes.store_link(product_id=product_id), {"listed": False})

    def test_store_link_counts_untracked_stock_as_in_stock(self):
        path = self._store_db([("PREORDER", "Pre-order", "pre", "444", 1, 0, 0, 100)])
        with patch.object(catalog_routes, "STORE_DB", path):
            self.assertTrue(catalog_routes.store_link(product_id=444)["listed"])

    def test_store_link_without_a_store_database_shows_no_button(self):
        with patch.object(catalog_routes, "STORE_DB", catalog_routes.Path("/nonexistent/store.db")):
            self.assertEqual(catalog_routes.store_link(product_id=1), {"listed": False})

    def test_set_baskets_sql_stays_card_only(self):
        with patch.object(market_data_routes, "q", return_value=(["groupId"], [])) as q_mock, patch.object(
            market_data_routes, "product_signal_from", return_value="product_signal_snapshot"
        ), patch.object(market_data_routes, "groups_from", return_value="groups_source"), patch.object(
            market_data_routes, "build_set_basket_filter", return_value="1=1"
        ), patch.object(market_data_routes, "build_generation_case", return_value="'SV'"), patch.object(
            # Release dates come from the groups metadata file, which a clean checkout lacks.
            market_data_routes, "add_release_dates", side_effect=lambda cols, rows, category_id: (cols, rows)
        ), patch.object(
            market_data_routes, "category_config", return_value=market_data_routes.category_config(3)
        ):
            market_data_routes.set_baskets(category_id=3)

        sql = q_mock.call_args[0][0]
        self.assertIn("COALESCE(s.productKind, '') = 'card'", sql)
        self.assertIn("top3_price", sql)

    def test_sealed_pack_override_matches_moltres_upc(self):
        override = sealed_packs._find_pack_composition_override("Team Rocket's Moltres ex Ultra-Premium Collection")

        self.assertIsNotNone(override)
        self.assertEqual(override["product_type"], "Ultra Premium Collection")
        self.assertEqual(
            override["packs"],
            [
                {"set": "Destined Rivals", "count": 2},
                {"set": "Journey Together", "count": 4},
                {"set": "Temporal Forces", "count": 2},
                {"set": "Paradox Rift", "count": 2},
                {"set": "Obsidian Flames", "count": 3},
                {"set": "Paldea Evolved", "count": 3},
                {"set": "Scarlet and Violet", "count": 2},
            ],
        )

    def test_named_etb_pack_count_overrides_cover_user_verified_examples(self):
        crown_pc = sealed_packs._find_pack_count_override_by_name("Pokemon Center Elite Trainer Box Crown Zenith")
        crown_regular = sealed_packs._find_pack_count_override_by_name("Elite Trainer Box Crown Zenith")
        fusion_pc = sealed_packs._find_pack_count_override_by_name("Pokemon Center Elite Trainer Box Fusion Strike")
        fusion_regular = sealed_packs._find_pack_count_override_by_name("Sword & Shield Fusion Strike Elite Trainer Box")
        solgaleo_regular = sealed_packs._find_pack_count_override_by_name("Sun & Moon Elite Trainer Box Solgaleo")
        celestial_regular = sealed_packs._find_pack_count_override_by_name("Sun & Moon Celestial Storm Elite Trainer Box")
        brilliant_regular = sealed_packs._find_pack_count_override_by_name("Sword & Shield Brilliant Stars Elite Trainer Box")
        silver_regular = sealed_packs._find_pack_count_override_by_name("Sword & Shield Silver Tempest Elite Trainer Box")
        sv_pc = sealed_packs._find_pack_count_override_by_name("Pokemon Center Elite Trainer Box Scarlet & Violet Miraidon")
        sv_regular = sealed_packs._find_pack_count_override_by_name("Pokemon Scarlet & Violet Elite Trainer Box Miraidon")
        mega_pc = sealed_packs._find_pack_count_override_by_name("Pokemon Center Elite Trainer Box Mega Evolution Lucario")
        mega_regular = sealed_packs._find_pack_count_override_by_name("Pokemon Mega Evolution Elite Trainer Box Lucario")

        self.assertEqual(crown_pc["pack_count"], 12)
        self.assertEqual(crown_regular["pack_count"], 10)
        self.assertEqual(fusion_pc["pack_count"], 8)
        self.assertEqual(fusion_regular["pack_count"], 6)
        self.assertEqual(solgaleo_regular["pack_count"], 6)
        self.assertEqual(celestial_regular["pack_count"], 6)
        self.assertEqual(brilliant_regular["pack_count"], 8)
        self.assertEqual(silver_regular["pack_count"], 8)
        self.assertEqual(sv_pc["pack_count"], 11)
        self.assertEqual(sv_regular["pack_count"], 9)
        self.assertEqual(mega_pc["pack_count"], 11)
        self.assertEqual(mega_regular["pack_count"], 9)

    def test_sealed_deals_prefers_name_based_etb_override_when_product_id_is_unknown(self):
        with patch.object(market_data_routes, "q", return_value=(
            ["latest_date", "groupId", "groupName", "productId", "productName", "imageUrl", "rarity", "number", "productClass", "productKind", "subTypeName", "latest_price"],
            [("2026-04-01", 1, "Crown Zenith", 999999, "Pokemon Center Elite Trainer Box Crown Zenith", "", None, None, "sealed_etb", "sealed", "", 119.99)],
        )), patch.object(market_data_routes, "_product_signal_source_resilient", return_value="signal_source"), patch.object(
            market_data_routes, "category_config", return_value=market_data_routes.category_config(3)
        ):
            payload = market_data_routes.sealed_deals(category_id=3, limit=10)

        self.assertEqual(len(payload["items"]), 1)
        self.assertEqual(payload["items"][0]["pack_count"], 12)
        self.assertEqual(payload["items"][0]["productType"], "Pokemon Center ETB")
