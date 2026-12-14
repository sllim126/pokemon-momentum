"""Copy set logos into the folder the site serves them from.

Logos are kept by hand in `images/set logos/` (original names) and copied to
`images/logos/<groupId>.<ext>`, which every page loads as /images/logos/<groupId>.png.
LOGO_MAP below says which file belongs to which TCGplayer set (groupId).

Where logos come from:
- older ones were downloaded by hand from Bulbapedia's image archive
  (archives.bulbagarden.net); that site blocks scripted downloads, so do it in a browser
- since 2026-10-13, the Pokemon TCG developer API (https://api.pokemontcg.io/v2/sets)
  lists every set with an `images.logo` URL; download the file, save it here as
  `ptcg_<setId>_logo.png`, and add it to LOGO_MAP. Brand-new sets can take a few weeks
  to appear there (ME06 Delta Reign was missing on 2026-10-13).

Small copies (since 2026-12-14): the apps show logos at 56 x 28 (desktop Sets) and 44 x 44
(phone), but the originals are up to 1,600 px wide and 1.4 MB; a cold Sets view downloaded
40 MB of them. So this script also writes `images/logos/small/<groupId>.webp`, at most
THUMB_BOX pixels (sharp on 3x screens), a few KB each, and the apps load those
(app_common.js setLogoImg, which falls back to the original PNG if a copy is missing). The
originals stay: the store's Binder Art Maker prints them full size. A copy is remade when
its original is newer, and removed when its original is gone. tests/test_set_logo_thumbs.py
fails if a logo has no small copy.

Run after adding a logo (needs Pillow; the host's python3 has it):
    python3 scripts/utilities/sync_set_logos.py            # copy logos, then make small copies
    python3 scripts/utilities/sync_set_logos.py --thumbs   # small copies only
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path


# The repository this script sits in (so it also works from a git worktree).
ROOT = Path(__file__).resolve().parents[2]
SOURCE_DIR = ROOT / "images" / "set logos"
TARGET_DIR = ROOT / "images" / "logos"
THUMB_DIR = TARGET_DIR / "small"
THUMB_BOX = (200, 120)  # fits 56 x 28 and 44 x 44 at 3x pixel density, keeping the shape
THUMB_QUALITY = 85      # WebP quality; logos keep their transparency


# One source logo can intentionally fan out to multiple related set/group ids
# when the special subset uses the same visual brand as its parent release.
# The dashboard and set explorer both look for /images/logos/<groupId>.<ext>.
LOGO_MAP = {
    "Base_Set_2_Logo.png": [605],
    "Jungle_Logo.png": [635],
    "Fossil_Logo.png": [630],
    "Team_Rocket_Logo.png": [1373],
    "1600px-Gym_Heroes_Logo.png": [1441],
    "Gym_Challenge_Logo.png": [1440],
    "Neo_Genesis_Logo_EN.png": [1396],
    "1600px-Neo_Discovery_Logo_EN.png": [1434],
    "1358px-Neo_Revelation_Logo_EN.png": [1389],
    "1599px-Neo_Destiny_Logo_EN.png": [1444],
    "1599px-Legendary_Collection_Logo.png": [1374],
    "E1_Logo_EN.png": [1375],
    "1599px-E2_Logo_EN.png": [1397],
    "1598px-E3_Logo_EN.png": [1372],
    "EX1_Logo_EN.png": [1393],
    "EX2_Logo_EN.png": [1392],
    "EX3_Logo_EN.png": [1376],
    "EX4_Logo_EN.png": [1377],
    "EX5_Logo_EN.png": [1416],
    "EX6_Logo_EN.png": [1419],
    "EX7_Logo_EN.png": [1428],
    "EX8_Logo_EN.png": [1404],
    "EX9_Logo_EN.png": [1410],
    "EX10_Logo_EN.png": [1398],
    "EX11_Logo_EN.png": [1429],
    "EX12_Logo_EN.png": [1378],
    "EX13_Logo_EN.png": [1379],
    "EX14_Logo_EN.png": [1395],
    "EX15_Logo_EN.png": [1411],
    "EX16_Logo_EN.png": [1383],
    "DP1_Logo_EN.png": [1430],
    "DP2_Logo_EN.png": [1368],
    "DP3_Logo_EN.png": [1380],
    "DP4_Logo_EN.png": [1405],
    "DP5_Logo_EN.png": [1390],
    "DP6_Logo_EN.png": [1417],
    "DP7_Logo_EN.png": [1369],
    "PL1_Logo_EN.png": [1406],
    "PL2_Logo_EN.png": [1367],
    "PL3_Logo_EN.png": [1384],
    "PL4_Logo_EN.png": [1391],
    "HS1_Logo_EN.png": [1402],
    "HS2_Logo_EN.png": [1399],
    "HS3_Logo_EN.png": [1403],
    "HS4_Logo_EN.png": [1381],
    "BW1_Logo_EN.png": [1400],
    "BW2_Logo_EN.png": [1424],
    "BW3_Logo_EN.png": [1385],
    "BW4_Logo_EN.png": [1412],
    "BW5_Logo_EN.png": [1386],
    "BW6_Logo_EN.png": [1394],
    "BW7_Logo_EN.png": [1408],
    "BW8_Logo_EN.png": [1413],
    "BW9_Logo_EN.png": [1382],
    "BW10_Logo_EN.png": [1370],
    "BW11_Logo_EN.png": [1409, 1465],
    "Dragon_Vault_Logo_EN.png": [1426],
    "XY1_Logo_EN.png": [1387],
    "XY2_Logo_EN.png": [1464],
    "XY3_Logo_EN.png": [1481],
    "XY4_Logo_EN.png": [1494],
    "XY5_Logo_EN.png": [1509],
    "Double_Crisis_Logo_EN.png": [1525],
    "XY6_Logo_EN.png": [1534],
    "XY7_Logo_EN.png": [1576],
    "XY8_Logo_EN.png": [1661],
    "XY9_Logo_EN.png": [1701],
    "Generations_Logo_EN.png": [1728, 1729],
    "XY10_Logo_EN.png": [1780],
    "XY11_Logo_EN.png": [1815],
    "XY12_Logo_EN.png": [1842],
    "Kalos_Starter_Set_Logo_EN.png": [1522],
    "SM1_Logo_EN.png": [1863],
    "SM2_Logo_EN.png": [1919],
    "SM3_Logo_EN.png": [1957],
    "Shining_Legends_Logo_EN.png": [2054],
    "SM4_Logo_EN.png": [2071],
    "SM5_Logo_EN.png": [2178],
    "SM6_Logo_EN.png": [2209],
    "SM7_Logo_EN.png": [2278],
    "Dragon_Majesty_Logo_EN.png": [2295],
    "SM8_Logo_EN.png": [2328],
    "SM9_Logo_EN.png": [2377],
    "SM10_Logo_EN.png": [2420],
    "SM11_Logo_EN.png": [2464],
    "Hidden_Fates_Logo_EN.png": [2480, 2594],
    "SM12_Logo_EN.png": [2534],
    "1600px-Detective_Pikachu_movie_logo.png": [2409],
    "SWSH1_Logo_EN.png": [2585],
    "SWSH2_Logo_EN.png": [2626],
    "SWSH3_Logo_EN.png": [2675],
    "Champion_Path_Logo_EN.png": [2685],
    "SWSH4_Logo_EN.png": [2701],
    "Shining_Fates_Logo_EN.png": [2754, 2781],
    "SWSH5_Logo_EN.png": [2765],
    "SWSH6_Logo_EN.png": [2807],
    "SWSH7_Logo_EN.png": [2848],
    "Celebrations_Logo_EN.png": [2867, 2931],
    "SWSH8_Logo_EN.png": [2906],
    "SWSH9_Logo_EN.png": [2948, 3020],
    "Pokemon_Go_Logo.png": [3064],
    "SWSH10_Logo_EN.png": [3040, 3068],
    "SWSH11_Logo_EN.png": [3118, 3172],
    "SWSH12_Logo_EN.png": [3170, 17674],
    "Crown_Zenith_Logo_EN.png": [17688, 17689],
    "SV1_Logo_EN.png": [22873],
    "SV2_Logo_EN.png": [23120],
    "SV3_Logo_EN.png": [23228],
    "SV3.5_Logo_EN.png": [23237],
    "SV4_Logo_EN.png": [23286],
    "SV4.5_Logo_EN.png": [23353],
    "SV5_Logo_EN.png": [23381],
    "SV6_Logo_EN.png": [23473],
    "1600px-SV6.5_Logo_EN.png": [23529],
    "1599px-SV7_Logo_EN.png": [23537],
    "SV8_Logo_EN.png": [23651],
    "1600px-SV8.5_Logo_EN.png": [23821],
    "1598px-SV9_Logo_EN.png": [24073],
    "1600px-SV10_Logo_EN.png": [24269],
    "1600px-SV10.5_BLK_Logo_EN.png": [24325],
    "1599px-SV10.5_WHT_Logo_EN.png": [24326],
    "1600px-ME1_Logo_EN.png": [24380],
    "1600px-ME2_Logo_EN.png": [24448],
    "1600px-ME2.5_Logo_EN.png": [24541],
    "1600px-ME3_Logo_EN.png": [24587],
    "1598px-ME4_Logo_EN.png": [24655],
    "1600px-SouthernIslandsLogo.png": [648],
    "1599px-Pokémon_Rumble_logo.png": [1433],
    # Downloaded 2026-10-13 from the Pokemon TCG developer API (pokemontcg.io; images
    # served by Scrydex), whose set list includes each set's logo URL.
    "ptcg_me5_logo.png": [24688],     # ME05: Pitch Black
    "ptcg_me55_logo.png": [24722],    # ME: 30th Celebration
    "ptcg_me55c_logo.png": [24837],   # ME: 30th Celebration Classic Collection
    "ptcg_col1_logo.png": [1415],     # Call of Legends
    # Shared badges for families of small sets that have no logo of their own.
    "ptcg_pop_organized_play_logo.png": [1422, 1447, 1442, 1452, 1439, 1432, 1414, 1450, 1446],  # POP Series 1-9
    "ptcg_black_star_promo_logo.png": [1418, 1423, 1421, 1453, 1407, 1451, 1861, 2545, 22872],  # Black Star promo sets
    "ptcg_mcdonalds_logo.png": [1401, 1427, 1692, 1694, 2148, 2364, 2555],  # McDonald's Promos
}


def make_thumbnails() -> int:
    """Write images/logos/small/<groupId>.webp for every images/logos/<groupId>.png."""
    from PIL import Image  # only this step needs Pillow

    THUMB_DIR.mkdir(parents=True, exist_ok=True)
    made = 0
    originals = {p.stem: p for p in TARGET_DIR.glob("*.png") if p.stem.isdigit()}
    for stem, original in sorted(originals.items()):
        thumb = THUMB_DIR / f"{stem}.webp"
        if thumb.exists() and thumb.stat().st_mtime >= original.stat().st_mtime:
            continue
        with Image.open(original) as image:
            image = image.convert("RGBA")
            image.thumbnail(THUMB_BOX, Image.Resampling.LANCZOS)
            image.save(thumb, "WEBP", quality=THUMB_QUALITY, method=6)
        made += 1
    removed = 0
    for thumb in THUMB_DIR.glob("*.webp"):
        if thumb.stem not in originals:
            thumb.unlink()
            removed += 1
    total_kb = sum(p.stat().st_size for p in THUMB_DIR.glob("*.webp")) / 1024
    print(f"Small copies: {made} made, {removed} removed; {len(originals)} in {THUMB_DIR} ({total_kb:.0f} KB)")
    return 0


def main() -> int:
    if "--thumbs" in sys.argv[1:]:
        return make_thumbnails()
    TARGET_DIR.mkdir(parents=True, exist_ok=True)
    copied = 0
    missing = []

    for source_name, group_ids in LOGO_MAP.items():
        source_path = SOURCE_DIR / source_name
        if not source_path.exists():
            missing.append(source_name)
            continue
        ext = source_path.suffix.lower()
        for group_id in group_ids:
            target_path = TARGET_DIR / f"{group_id}{ext}"
            shutil.copy2(source_path, target_path)
            copied += 1

    print(f"Copied {copied} logo files into {TARGET_DIR}")
    if missing:
        print("\nMissing source files:")
        for name in missing:
            print(f"- {name}")
    return make_thumbnails()


if __name__ == "__main__":
    raise SystemExit(main())
