"""One place that names every per-market table and file, so English and Japanese never drift apart.

A market is a TCGplayer category: 3 = Pokemon (English, slug "pokemon"), 85 = Pokemon Japan
(slug "pokemon_jp"). Every table is "<slug>_<name>" (pokemon_prices is the exception: one
price table holds both, filtered by categoryId). Use get_category_config(id) rather than
writing a table name by hand; tests/test_category_config.py pins the names.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class CategoryConfig:
    """Central naming contract for per-category files, tables, and labels."""
    category_id: int
    slug: str
    label: str

    @property
    def groups_csv(self) -> str:
        return f"{self.slug}_groups.csv"

    @property
    def products_csv(self) -> str:
        return f"{self.slug}_products.csv"

    @property
    def prices_csv(self) -> str:
        return f"{self.slug}_prices_all_days.csv"

    @property
    def prices_named_csv(self) -> str:
        return f"{self.slug}_prices_named.csv"

    @property
    def groups_table(self) -> str:
        return f"{self.slug}_groups"

    @property
    def products_table(self) -> str:
        return f"{self.slug}_products"

    @property
    def prices_named_table(self) -> str:
        return f"{self.slug}_prices_named"

    @property
    def product_signal_table(self) -> str:
        return f"{self.slug}_product_signal_snapshot"

    @property
    def product_signal_csv(self) -> str:
        return f"{self.slug}_product_signal_snapshot.csv"

    @property
    def group_signal_table(self) -> str:
        return f"{self.slug}_group_signal_snapshot"

    @property
    def group_signal_csv(self) -> str:
        return f"{self.slug}_group_signal_snapshot.csv"

    @property
    def sparkline_snapshot_table(self) -> str:
        return f"{self.slug}_sparkline_snapshot"

    @property
    def sparkline_snapshot_csv(self) -> str:
        return f"{self.slug}_sparkline_snapshot.csv"

    @property
    def health_snapshot_table(self) -> str:
        return f"{self.slug}_health_snapshot"

    @property
    def health_snapshot_csv(self) -> str:
        return f"{self.slug}_health_snapshot.csv"

    @property
    def odd_sale_overrides_table(self) -> str:
        """Days whose market price is ignored as an odd sale, with the price held instead
        (scripts/indicators/build_odd_sale_overrides.py)."""
        return f"{self.slug}_odd_sale_overrides"

    @property
    def series_snapshot_table(self) -> str:
        return f"{self.slug}_series_snapshot"

    @property
    def series_snapshot_csv(self) -> str:
        return f"{self.slug}_series_snapshot.csv"

    @property
    def long_series_snapshot_table(self) -> str:
        return f"{self.slug}_long_series_snapshot"

    @property
    def long_series_snapshot_csv(self) -> str:
        return f"{self.slug}_long_series_snapshot.csv"

    @property
    def market_mood_snapshot_table(self) -> str:
        return f"{self.slug}_market_mood_snapshot"

    @property
    def screener_snapshot_table(self) -> str:
        return f"{self.slug}_screener_snapshot"

    @property
    def screener_snapshot_csv(self) -> str:
        return f"{self.slug}_screener_snapshot.csv"


# TCGplayer's category id for Disney Lorcana, for code that treats Lorcana differently.
LORCANA_CATEGORY_ID = 71


def get_category_config(category_id: int) -> CategoryConfig:
    """Resolve known categories to friendly names and stable storage prefixes."""
    if category_id == 3:
        return CategoryConfig(category_id=3, slug="pokemon", label="Pokemon")
    if category_id == 85:
        return CategoryConfig(category_id=85, slug="pokemon_jp", label="Pokemon Japanese")
    if category_id == 71:
        # Disney Lorcana (docs/lorcana_market_plan.md). Its prices share the pokemon_prices
        # table (keyed by categoryId, like Japanese); its own tables use the lorcana_ prefix.
        return CategoryConfig(category_id=71, slug="lorcana", label="Lorcana")
    return CategoryConfig(category_id=category_id, slug=f"category_{category_id}", label=f"Category {category_id}")
