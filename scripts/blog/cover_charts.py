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
- surging-sparks-etb: a graph inside "What Happens When a Set Goes Out of Print?" (not a cover),
  the Elite Trainer Box from release day to OOP_DATE, read from prices_db.duckdb.
- thirtieth-etb-vs-special-sets: "30th Celebration, Three Months In". Each recent English special
  set's Elite Trainer Box, change from its second week to ten weeks in (numbers from the post's
  table); 30th Celebration in orange, the others muted.
- christmas-sealed: a graph inside "Do Pokémon Card Prices Dip After Christmas?". The typical (median) English
  sealed product worth $20+ on Dec 11, each day as a change from its own Dec 11 price, from
  Dec 11 to Jan 22 for 2024 and 2025 and to XMAS_END for 2026; read from prices_db.duckdb.
  Change XMAS_END when the post's prices are refreshed.

Run inside the market container, naming the charts to draw (none: all of them). The container
runs the live clone, so feed the script on stdin; it writes to the store's data folder, which the
store container shares:

    docker-compose exec -T pokemon-momentum python - thirtieth_etb_vs_special_sets < scripts/blog/cover_charts.py

PNGs land in data/storefront/chart_tmp/; store them with storefront/app/images.store_original, put
the returned name in the post's `cover:` line, then delete chart_tmp from the market container
(the files are root's): docker-compose exec -T pokemon-momentum rm -rf /app/data/storefront/chart_tmp
"""
import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BG, TEXT, MUTED, FAINT, GRID = "#0e1828", "#eaf1ff", "#93a6c8", "#6f82a6", "#1d2a40"
EN, JP, REST = "#4096f0", "#d95926", "#3a4a66"
OUT = "/app/data/storefront/chart_tmp/"
TAX_DATE = "2026-12-13"  # same date as the Pokémon tax post's prices
OOP_DATE = "2026-12-18"  # last day in the out of print post's Surging Sparks graph
XMAS_END = "2026-12-26"  # last day of the 2026 line in the after-Christmas cover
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


def surging_sparks_etb():
    """Line of the Surging Sparks ETB's daily price, labelled at its turning points."""
    import datetime as dt
    con = duckdb.connect("/app/data/processed/prices_db.duckdb", read_only=True)
    rows = con.execute(
        """select date, max(marketPrice) from pokemon_prices_named
           where productId = 565630 and marketPrice > 0 and date between '2024-11-08' and ?
           group by 1 order by 1""", [OOP_DATE]).fetchall()
    end = dt.date.fromisoformat(OOP_DATE)
    fig, ax = canvas(f"Surging Sparks Elite Trainer Box, release day to {end:%b} {end.day}, {end.year}. TCGplayer market price.")
    fig.subplots_adjust(left=0.08, right=0.91, top=0.93, bottom=0.15)
    ax.plot([d for d, _ in rows], [v for _, v in rows], color=EN, linewidth=3)
    first_top = max((x for x in rows if x[0] < dt.date(2025, 9, 1)), key=lambda x: x[1])
    dip = min((x for x in rows if first_top[0] < x[0] < dt.date(2026, 4, 1)), key=lambda x: x[1])
    second_top = max((x for x in rows if x[0] > dip[0]), key=lambda x: x[1])
    for (d, v), label, offset, ha in ((rows[0], "Release", (14, -26), "left"), (first_top, "", (0, 16), "center"),
                                      (dip, "", (0, -32), "center"), (second_top, "", (0, 16), "center"),
                                      (rows[-1], "", (14, -6), "left")):
        ax.plot([d], [v], "o", color=EN, markersize=11, markeredgecolor=BG, markeredgewidth=2)
        ax.annotate(f"{label} ${v:,.0f}".strip(), (d, v), xytext=offset, textcoords="offset points",
                    ha=ha, fontsize=22, fontweight="bold", color=TEXT)
        print("surging-sparks-etb", d, round(v, 2))
    ax.set_ylim(0, 165); ax.set_yticks([50, 100, 150]); ax.set_yticklabels(["$50", "$100", "$150"], color=MUTED)
    ax.grid(axis="y", color=GRID, linewidth=1.5); ax.set_axisbelow(True)
    ticks = [dt.date(2024, 11, 1), dt.date(2025, 5, 1), dt.date(2025, 11, 1), dt.date(2026, 5, 1), dt.date(2026, 11, 1)]
    ax.set_xticks(ticks); ax.set_xticklabels([f"{t:%b %Y}" for t in ticks])
    fig.savefig(OUT + "surging-sparks-etb.png", facecolor=BG); plt.close(fig)


def thirtieth_etb_vs_special_sets():
    rows = [  # (set, change from second week to ten weeks in, from the post's table)
        ("Prismatic Evolutions", 34), ("Black Bolt", 2), ("White Flare", -2),
        ("Ascended Heroes", -2), ("30th Celebration", -30)]
    fig, ax = canvas("Elite Trainer Box, second week to ten weeks in. TCGplayer market prices.")
    fig.subplots_adjust(left=0.27, right=0.93, top=0.93, bottom=0.12)
    ys = range(len(rows))[::-1]
    for y, (label, v) in zip(ys, rows):
        ax.barh(y, v, height=0.65, color=JP if label.startswith("30th") else REST, edgecolor=BG, linewidth=2)
        ax.text(v + (1.5 if v >= 0 else -1.5), y, f"{v:+d}%".replace("-", "\u2212"), va="center", ha="left" if v >= 0 else "right",
                fontsize=24, fontweight="bold", color=TEXT)
    ax.axvline(0, color=MUTED, linewidth=1.5)
    ax.set_yticks(list(ys)); ax.set_yticklabels([r[0] for r in rows], fontsize=22)
    ax.set_xticks([]); ax.set_xlim(-42, 46)
    fig.savefig(OUT + "thirtieth-etb-vs-special-sets.png", facecolor=BG); plt.close(fig)


def christmas_sealed():
    """Typical sealed product vs its own Dec 11 price, around Christmas 2024, 2025 and 2026."""
    import datetime as dt
    con = duckdb.connect("/app/data/processed/prices_db.duckdb", read_only=True)
    fig, ax = canvas("Typical English sealed product ($20+), change from its Dec 11 price. TCGplayer market prices.")
    fig.subplots_adjust(left=0.08, right=0.88, top=0.93, bottom=0.15)
    ax.axhline(0, color=FAINT, linewidth=1.5, linestyle=(0, (4, 4)))
    for year, color, width in ((2024, MUTED, 3), (2025, JP, 3), (2026, EN, 5)):
        start = dt.date(year, 12, 11)
        end = dt.date.fromisoformat(XMAS_END) if year == 2026 else dt.date(year + 1, 1, 22)
        rows = con.execute(
            """with x as (select n.productId, n.date, max(n.marketPrice) m from pokemon_prices_named n
                 join pokemon_products p using (productId)
                 where (p.number is null or p.number = '') and lower(p.name) not like '%case%'
                   and lower(p.name) not like '%code card%' and n.marketPrice > 0
                   and n.date between ? and ? group by 1, 2),
               b as (select productId, m m0 from x where date = ? and m >= 20)
               select date, median(m / m0 - 1) from x join b using (productId) group by 1 order by 1""",
            [start, end, start]).fetchall()
        xs = [(d - start).days for d, _ in rows]; ys = [100 * v for _, v in rows]
        ax.plot(xs, ys, color=color, linewidth=width, solid_capstyle="round")
        ax.annotate(f"{year}", (xs[-1], ys[-1]), xytext=(12, -8), textcoords="offset points",
                    fontsize=24, fontweight="bold", color=TEXT)
        print("christmas-sealed", year, rows[0][0], rows[-1][0], round(ys[-1], 1), "xmas", round(ys[14], 1))
    # The three medians sit exactly on 0% until Christmas, so the 2026 line hides the other two there.
    ax.text(0.3, 0.25, "All three years: no change", fontsize=20, color=MUTED, va="bottom")
    ax.axvline(14, color=GRID, linewidth=2)
    ax.set_xlim(0, 42); ax.set_xticks([0, 14, 28, 42])
    ax.set_xticklabels(["Dec 11", "Christmas", "Jan 8", "Jan 22"])
    ax.set_ylim(-1.5, 6); ax.set_yticks([0, 2, 4, 6])
    ax.set_yticklabels(["0%", "+2%", "+4%", "+6%"], color=MUTED)
    ax.grid(axis="y", color=GRID, linewidth=1.5); ax.set_axisbelow(True)
    fig.savefig(OUT + "christmas-sealed.png", facecolor=BG); plt.close(fig)


if __name__ == "__main__":
    import os
    import sys
    os.makedirs(OUT, exist_ok=True)
    charts = {f.__name__: f for f in (booster_box_per_card, pokemon_tax_prismatic, surging_sparks_etb,
                                      thirtieth_etb_vs_special_sets, christmas_sealed)}
    for name in sys.argv[1:] or charts:
        charts[name]()
