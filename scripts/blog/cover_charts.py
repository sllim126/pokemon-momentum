"""Cover charts (16:9) for blog posts that have no cover picture.

Card-picture covers (e.g. the Japanese post's English and Japanese Gardevoir side by side) are
made from TCGplayer's card images and stored only in data/storefront/images, never committed:
official Pokémon art stays out of the public repo (docs/blog_guide.md).

One chart per post, built from the numbers already in that post, in the storefront's dark
theme (colours from master_sets_part2_charts.py: English #4096f0 and Japanese #d95926 pass the
dataviz palette check on the #0e1828 surface). No titles: a cover sits under the post's own
title. Covers are cropped to 16:9 from the top (store.css .article-img), so these are drawn at
16:9 to begin with.

- booster-box-per-card: "Best Booster Box Deal" (prices of 2026-12-06, from the post).
- pokemon-tax-prismatic: "The Pokémon Tax", every Prismatic Evolutions Special Illustration
  Rare on TAX_DATE, read from prices_db.duckdb. Change TAX_DATE when the post's prices are
  refreshed, so the cover matches the text.

Run inside the app container (the folder must exist first):

    mkdir -p .chart_tmp
    docker-compose exec -T pokemon-momentum python scripts/blog/cover_charts.py

PNGs land in .chart_tmp/; store them with storefront/app/images.store_original, put the returned
name in the post's `cover:` line, then delete .chart_tmp.
"""
import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BG, TEXT, MUTED, FAINT, GRID = "#0e1828", "#eaf1ff", "#93a6c8", "#6f82a6", "#1d2a40"
EN, JP, REST = "#4096f0", "#d95926", "#3a4a66"
OUT = "/app/.chart_tmp/"
TAX_DATE = "2026-12-13"  # same date as the Pokémon tax post's prices
plt.rcParams.update({"font.family": "DejaVu Sans", "text.color": TEXT, "axes.labelcolor": MUTED,
                     "xtick.color": MUTED, "ytick.color": TEXT, "font.size": 20})


def canvas(note):
    """A 1600x900 figure with the shared dark frame and a source line at the bottom."""
    fig, ax = plt.subplots(figsize=(16, 9), dpi=100)
    fig.patch.set_facecolor(BG); ax.set_facecolor(BG)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.tick_params(length=0)
    fig.text(0.03, 0.03, note + "  poke6s.com", fontsize=15, color=FAINT)
    return fig, ax


def booster_box_per_card():
    rows = [  # (label, price per card in dollars, colour)
        ("Chaos Rising box", 0.47, EN), ("Perfect Order box", 0.48, EN), ("Pitch Black box", 0.48, EN),
        ("Delta Reign box", 0.54, EN), ("Mega Brave box (Japanese)", 0.47, JP),
        ("Prismatic Evolutions bundles", 1.22, REST), ("Ascended Heroes bundles", 1.23, REST),
        ("White Flare bundles", 1.45, REST), ("Black Bolt bundles", 1.53, REST)]
    fig, ax = canvas("Price per card, TCGplayer market prices, Dec 6, 2026.")
    fig.subplots_adjust(left=0.30, right=0.95, top=0.93, bottom=0.12)
    ys = range(len(rows))[::-1]
    for y, (label, v, color) in zip(ys, rows):
        ax.barh(y, v, height=0.7, color=color, edgecolor=BG, linewidth=2)
        ax.text(v + 0.02, y, f"{round(v * 100)}¢" if v < 1 else f"${v:.2f}", va="center", fontsize=20, color=TEXT)
    ax.set_yticks(list(ys)); ax.set_yticklabels([r[0] for r in rows])
    ax.set_xticks([]); ax.set_xlim(0, 1.75)
    fig.savefig(OUT + "booster-box-per-card.png", facecolor=BG); plt.close(fig)


def pokemon_tax_prismatic():
    con = duckdb.connect("/app/data/processed/prices_db.duckdb", read_only=True)
    rows = con.execute(
        """select regexp_replace(p.name, '\\s*-\\s*\\d+/\\d+.*$', ''), max(n.marketPrice)
           from pokemon_products p join pokemon_prices_named n using (productId)
           where p.groupId = 23821 and p.rarity = 'Special Illustration Rare'
             and n.date = ? and n.marketPrice > 0
           group by p.productId, p.name order by 2 desc""", [TAX_DATE]).fetchall()
    day = f"{int(TAX_DATE[8:])}"; month = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"][int(TAX_DATE[5:7]) - 1]
    fig, ax = canvas(f"Every Prismatic Evolutions Special Illustration Rare, same pull rate. TCGplayer, {month} {day}, {TAX_DATE[:4]}.")
    fig.subplots_adjust(left=0.06, right=0.97, top=0.93, bottom=0.12)
    for x, (name, v) in enumerate(rows):
        ax.bar(x, v, width=0.8, color=JP if x == 0 else EN, edgecolor=BG, linewidth=2)
    top_name, top = rows[0]
    ax.text(0.9, top * 0.95, f"{top_name}  ${top:,.0f}", fontsize=26, fontweight="bold", color=TEXT, va="top")
    low_name, low = rows[-1]
    ax.annotate(f"{low_name}  ${low:,.0f}", xy=(len(rows) - 1, low), xytext=(len(rows) - 1, top * 0.25),
                ha="right", fontsize=20, color=MUTED, arrowprops=dict(arrowstyle="-", color=MUTED))
    ax.set_xticks([]); ax.set_yticks([]); ax.set_xlim(-0.6, len(rows) - 0.4)
    fig.savefig(OUT + "pokemon-tax-prismatic.png", facecolor=BG); plt.close(fig)


if __name__ == "__main__":
    booster_box_per_card()
    pokemon_tax_prismatic()
