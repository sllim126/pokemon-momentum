"""Set logos: the apps load small copies, not the full-size originals (2026-12-14).

The originals in images/logos/ are up to 1.4 MB each; a cold Sets view used to download 40 MB
of them. scripts/utilities/sync_set_logos.py writes images/logos/small/<groupId>.webp, and
both apps load those through app_common.js setLogoImg. These tests fail when a logo was added
without running the script, or when a page goes back to the full-size files.
"""

import unittest
from pathlib import Path

from fastapi.testclient import TestClient
from PIL import Image

from scripts.dashboards import api
from scripts.utilities import sync_set_logos

ROOT = Path(__file__).resolve().parents[1]
LOGOS = ROOT / "images" / "logos"
SMALL = LOGOS / "small"
DASHBOARDS = ROOT / "scripts" / "dashboards"


class SetLogoThumbnailTests(unittest.TestCase):
    def test_every_logo_has_a_small_copy_and_no_copy_is_left_over(self):
        originals = {p.stem for p in LOGOS.glob("*.png") if p.stem.isdigit()}
        copies = {p.stem for p in SMALL.glob("*.webp")}
        self.assertTrue(originals, "no set logos found")
        self.assertEqual(sorted(originals - copies), [],
                         "logos without a small copy: run python3 scripts/utilities/sync_set_logos.py --thumbs")
        self.assertEqual(sorted(copies - originals), [], "small copies whose logo is gone")

    def test_small_copies_are_small(self):
        box_w, box_h = sync_set_logos.THUMB_BOX
        for path in SMALL.glob("*.webp"):
            with self.subTest(path.name):
                self.assertLess(path.stat().st_size, 40 * 1024)
                with Image.open(path) as image:
                    self.assertLessEqual(image.width, box_w)
                    self.assertLessEqual(image.height, box_h)

    def test_small_copies_are_served_as_webp(self):
        sample = next(SMALL.glob("*.webp"))
        response = TestClient(api.app).get(f"/images/logos/small/{sample.name}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["content-type"], "image/webp")

    def test_both_apps_load_the_small_copies(self):
        for page in ("desktop_home.html", "mobile_app.html"):
            with self.subTest(page):
                html = (DASHBOARDS / page).read_text()
                self.assertIn("setLogoImg(", html)
                self.assertNotIn('src: `/images/logos/${', html)
        self.assertIn("/images/logos/small/${groupId}.webp", (DASHBOARDS / "app_common.js").read_text())


if __name__ == "__main__":
    unittest.main()
