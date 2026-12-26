import unittest

from scripts.common.pricecharting import (
    chinese_rows, choose_lorcana_subtype, choose_subtype, fill_ids_from_siblings, match_rows, parse_money, parse_row, printing_tags,
)


def row(pc_id, name, tcg_id, psa10="$10.00", volume="5"):
    return parse_row({
        "id": str(pc_id), "console-name": "Pokemon Test", "product-name": name, "tcg-id": str(tcg_id),
        "loose-price": "$1.00", "manual-only-price": psa10, "sales-volume": volume,
    })


class PriceChartingParsingTests(unittest.TestCase):
    def test_parse_money(self):
        self.assertEqual(parse_money("$1,234.50"), 1234.5)
        self.assertIsNone(parse_money(""))
        self.assertIsNone(parse_money("$0.00"))

    def test_printing_tags(self):
        self.assertEqual(printing_tags("Regice [Reverse Holo] #45"), ["reverse holo"])
        self.assertEqual(printing_tags("Charizard #4"), [])


class ChooseSubtypeTests(unittest.TestCase):
    def test_tags_pick_matching_printing(self):
        subtypes = {"Normal", "Reverse Holofoil"}
        self.assertEqual(choose_subtype([], subtypes), "Normal")
        self.assertEqual(choose_subtype(["reverse holo"], subtypes), "Reverse Holofoil")

    def test_first_edition(self):
        subtypes = {"1st Edition Holofoil", "Unlimited Holofoil"}
        self.assertEqual(choose_subtype(["1st edition"], subtypes), "1st Edition Holofoil")
        self.assertEqual(choose_subtype([], subtypes), "Unlimited Holofoil")

    def test_untagged_row_is_sole_first_edition_unless_a_sibling_claims_it(self):
        self.assertEqual(choose_subtype([], {"1st Edition"}), "1st Edition")
        self.assertIsNone(choose_subtype([], {"1st Edition"}, sibling_has_first_edition=True))

    def test_printing_we_do_not_track_is_skipped(self):
        self.assertIsNone(choose_subtype(["reverse holo"], {"Holofoil"}))


class MatchRowsTests(unittest.TestCase):
    def test_one_row_per_printing_preferring_fewest_tags(self):
        rows = [row(1, "Pikachu #1", 100), row(2, "Pikachu [Prize Pack] #1", 100, volume="999"), row(3, "Pikachu [Reverse Holo] #1", 100)]

        matched, stats = match_rows(rows, {100: {"Normal", "Reverse Holofoil"}})

        by_subtype = {r["subTypeName"]: r["pc_id"] for r in matched}
        self.assertEqual(by_subtype, {"Normal": 1, "Reverse Holofoil": 3})
        self.assertEqual(stats["duplicates_dropped"], 1)

    def test_rows_outside_catalog_are_counted_not_matched(self):
        matched, stats = match_rows([row(1, "Mew #1", 999)], {100: {"Normal"}})

        self.assertEqual(matched, [])
        self.assertEqual(stats["not_in_catalog"], 1)


class LorcanaPrintingTests(unittest.TestCase):
    def test_foil_tag_picks_cold_foil_untagged_picks_normal(self):
        subtypes = {"Normal", "Cold Foil"}
        self.assertEqual(choose_lorcana_subtype(["foil"], subtypes), "Cold Foil")
        self.assertEqual(choose_lorcana_subtype([], subtypes), "Normal")

    def test_foil_only_cards_use_their_one_printing(self):
        self.assertEqual(choose_lorcana_subtype(["enchanted holo"], {"Holofoil"}), "Holofoil")
        self.assertEqual(choose_lorcana_subtype(["enchanted"], {"Holofoil"}), "Holofoil")

    def test_unclear_rows_are_left_unmatched(self):
        # Three printings: a "[Foil]" row could be Cold Foil or Holofoil.
        self.assertIsNone(choose_lorcana_subtype(["foil"], {"Normal", "Cold Foil", "Holofoil"}))
        # A foil row for a card TCGplayer lists only as Normal.
        self.assertIsNone(choose_lorcana_subtype(["foil"], {"Normal"}))

    def test_match_rows_takes_the_lorcana_chooser(self):
        rows = [row(1, "Anna - Ice Breaker #72", 500), row(2, "Anna - Ice Breaker [Foil] #72", 500)]
        matched, _ = match_rows(rows, {500: {"Normal", "Cold Foil"}}, chooser=choose_lorcana_subtype)
        self.assertEqual({r["subTypeName"]: r["pc_id"] for r in matched}, {"Normal": 1, "Cold Foil": 2})


class FillIdsFromSiblingsTests(unittest.TestCase):
    def test_row_without_id_takes_its_siblings_id(self):
        rows = [row(1, "Anna - Ice Breaker #72", 500), parse_row({"id": "2", "console-name": "Pokemon Test", "product-name": "Anna - Ice Breaker [Foil] #72"})]
        self.assertEqual(fill_ids_from_siblings(rows), 1)
        self.assertEqual(rows[1]["tcg_id"], 500)

    def test_disagreeing_siblings_fill_nothing(self):
        rows = [
            row(1, "Mickey #1", 500),
            row(2, "Mickey [D23] #1", 600),
            parse_row({"id": "3", "console-name": "Pokemon Test", "product-name": "Mickey [Foil] #1"}),
        ]
        self.assertEqual(fill_ids_from_siblings(rows), 0)
        self.assertIsNone(rows[2]["tcg_id"])

    def test_siblings_must_share_the_set(self):
        rows = [row(1, "Anna #72", 500), parse_row({"id": "2", "console-name": "Other Set", "product-name": "Anna [Foil] #72"})]
        self.assertEqual(fill_ids_from_siblings(rows), 0)


class LorcanaTableTests(unittest.TestCase):
    def test_lorcana_has_its_own_table_and_file(self):
        """The Pokemon graded pages read pricecharting_prices with no game filter, so admin-only
        Lorcana rows must never be written there."""
        from scripts.download import fetch_pricecharting as fp

        self.assertEqual(fp.GAMES["pokemon"]["table"], "pricecharting_prices")
        self.assertEqual(fp.GAMES["lorcana"]["table"], "pricecharting_lorcana_prices")
        self.assertEqual(fp.GAMES["lorcana"]["category_ids"], (71,))
        self.assertNotEqual(fp.GAMES["lorcana"]["pc_category"], fp.GAMES["pokemon"]["pc_category"])
        self.assertFalse(fp.GAMES["lorcana"]["chinese"])


if __name__ == "__main__":
    unittest.main()


class ChineseRowsTests(unittest.TestCase):
    def test_keeps_priced_chinese_cards_only(self):
        def make(set_name, loose):
            return parse_row({"id": "1", "console-name": set_name, "product-name": "Pikachu [Master Ball] #25", "loose-price": loose})
        rows = [make("Pokemon Chinese CSV8C", "$4.00"), make("Pokemon Chinese CSV8C", ""), make("Pokemon Scarlet & Violet 151", "$4.00")]
        kept = chinese_rows(rows)
        self.assertEqual(len(kept), 1)
        self.assertEqual(kept[0]["set_name"], "Pokemon Chinese CSV8C")
        self.assertEqual(kept[0]["printing_tag"], "master ball")
