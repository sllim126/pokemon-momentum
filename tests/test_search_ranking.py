"""Search ranking when the search has a card number (scripts/dashboards/catalog_routes.py search()).

The cases are real ones from the live data (2026-12-02): "charizard 199" put the Cracked Ice
promo "Charizard - 1/99" above Charizard ex 199/165, "charizard 4/102" put the CoroCoro jumbo
promo above Base Set Charizard, and "charizard 4" ranked Vivid Voltage (set code SWSH04) first.
The search runs against a few made-up rows in an in-memory DuckDB instead of the site's data;
the prepared tables (search_index.py) are built from them by the real code.
"""

import unittest
from unittest import mock

import duckdb

from scripts.dashboards import catalog_routes, query_support, search_index

PRODUCTS = [
    # productId, groupId, productName, number, rarity
    (1, 10, "Charizard - 1/99 (Cracked Ice Holo)", "001/099", "Promo"),
    (2, 20, "Charizard ex - 199/165", "199/165", "Special Illustration Rare"),
    (3, 30, "Charizard - 4/102 (CoroCoro Promo)", "004/102", "Promo"),
    (4, 40, "Charizard", "004/102", "Holo Rare"),
    (5, 50, "Charizard", "025/185", "Rare"),
    (6, 20, "Mew ex - 151/165", "151/165", "Double Rare"),
]
GROUPS = [
    (10, "Miscellaneous Cards & Products", "MCAP"),
    (20, "SV: Scarlet & Violet 151", "MEW"),
    (30, "Jumbo Cards", "JUMBO"),
    (40, "Base Set", "BS"),
    (50, "SWSH04: Vivid Voltage", "SWSH04"),
]


class SearchTablesCase(unittest.TestCase):
    """Made-up cards and sets, searched through the real prepared tables."""

    def setUp(self):
        self.con = duckdb.connect()
        self.con.execute("CREATE TABLE groups_t (groupId BIGINT, name VARCHAR, abbreviation VARCHAR)")
        self.con.executemany("INSERT INTO groups_t VALUES (?, ?, ?)", GROUPS)
        names = {group_id: (name, abbreviation) for group_id, name, abbreviation in GROUPS}
        self.con.execute(
            """CREATE TABLE meta_t (productId BIGINT, groupId BIGINT, productName VARCHAR, number VARCHAR,
               rarity VARCHAR, groupName VARCHAR, groupAbbreviation VARCHAR, imageUrl VARCHAR,
               productClass VARCHAR, productKind VARCHAR)"""
        )
        self.con.executemany(
            "INSERT INTO meta_t VALUES (?, ?, ?, ?, ?, ?, ?, '', 'card', 'card')",
            [(pid, gid, name, number, rarity, *names[gid]) for pid, gid, name, number, rarity in PRODUCTS],
        )
        self.con.execute(
            """CREATE TABLE signal_t AS SELECT productId, 'Holofoil' AS subTypeName, groupId,
               10.0 AS latest_price, DATE '2026-12-01' AS latest_date FROM meta_t"""
        )

        self.source_key = ("first",)
        self.reads = 0

        def source_connection():
            self.reads += 1
            return self.con.cursor()

        for module, name, value in (
            (query_support, "get_con", source_connection),
            (query_support, "product_signal_from", lambda _category: "signal_t"),
            (query_support, "groups_from", lambda _category: "groups_t"),
            (query_support, "build_metadata_cte", lambda *_a, cte_name="metadata", **_k: f"{cte_name} AS (SELECT * FROM meta_t)"),
            (search_index, "_source_key", lambda _category: self.source_key),
            (search_index, "_indexes", {}),
        ):
            patcher = mock.patch.object(module, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def tearDown(self):
        self.con.close()

    def first_card(self, query):
        cards = [item for item in catalog_routes.search(query, limit=10)["items"] if item["kind"] == "product"]
        return cards[0]["productId"]


class SearchRankingTests(SearchTablesCase):
    def test_card_number_beats_a_name_that_folds_to_it(self):
        self.assertEqual(self.first_card("charizard 199"), 2)   # not 1/99 Cracked Ice

    def test_main_printing_beats_a_promo_with_the_number_in_its_name(self):
        self.assertEqual(self.first_card("charizard 4/102"), 4)  # not the CoroCoro jumbo

    def test_a_number_inside_a_set_code_does_not_count_as_the_set(self):
        self.assertEqual(self.first_card("charizard 4"), 4)      # not Vivid Voltage (SWSH04)

    def test_a_number_that_is_the_set_name_still_finds_the_set(self):
        self.assertEqual(self.first_card("charizard 151"), 2)

    def test_searches_without_numbers_are_unchanged(self):
        self.assertEqual(self.first_card("mew ex"), 6)

    def test_set_code_and_card_name_words_combine(self):
        self.assertEqual(self.first_card("charizard bs"), 4)

    def test_total_counts_every_match_not_just_the_rows_returned(self):
        result = catalog_routes.search("charizard", limit=2)
        self.assertEqual((len(result["items"]), result["total_count"]), (2, 5))

    def test_a_typo_falls_back_to_similar_names(self):
        result = catalog_routes.search("charzard", limit=10)
        self.assertTrue(result["fuzzy"])
        # The plain card name first, not "Charizard ex - 199/165" or a promo that ties with it.
        self.assertEqual(result["did_you_mean"][0], "Charizard")

    def test_a_typo_in_a_set_name_puts_the_set_first(self):
        first = catalog_routes.search("vivid voltaje", limit=10)["items"][0]
        self.assertEqual((first["kind"], first["groupId"]), ("set", 50))

    def test_code_cards_stay_out_of_typo_results(self):
        self.con.execute("UPDATE meta_t SET productKind = 'excluded' WHERE productId IN (4, 5)")
        found = {item["productId"] for item in catalog_routes.search("charzard", limit=10)["items"]}
        self.assertEqual(found & {4, 5}, set())


class SearchTablesRefreshTests(SearchTablesCase):
    """The prepared tables are reused until the data they came from changes."""

    def test_tables_are_built_once_and_rebuilt_when_the_data_changes(self):
        self.first_card("mew ex")
        self.first_card("charizard")
        self.assertEqual(self.reads, 1)
        self.con.execute("UPDATE meta_t SET productName = 'Mewtwo ex' WHERE productId = 6")
        self.source_key = ("second",)
        self.assertEqual(catalog_routes.search("mewtwo")["items"][0]["productId"], 6)
        self.assertEqual(self.reads, 2)

    def test_a_failed_rebuild_keeps_the_previous_tables(self):
        self.first_card("mew ex")
        self.source_key = ("second",)
        with mock.patch.object(search_index, "_build", side_effect=RuntimeError("half-written file")):
            self.assertEqual(self.first_card("mew ex"), 6)
        self.assertEqual(search_index._indexes[3][0], ("first",))   # so the next search tries again


if __name__ == "__main__":
    unittest.main()
