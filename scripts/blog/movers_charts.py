"""Charts for "The Biggest Single-Card Movers of 2026" (Dec 22, 2026).

- movers-2026-typical-card: the cover. The typical card (median) among the 212 Scarlet & Violet
  and Mega Evolution singles worth $20+ on January 1-14, 2026, as a change from its own
  January price, day by day through END_DATE. One series, so no legend.
- movers-2026-peaks: under "Up, then back down". Five cards whose prices are $150 to $1,500,
  so each gets its own panel in dollars (small multiples, not one shared axis), each line a
  14-day rolling median like the post's peaks, with the peak and the last value labelled.

Same card set and windows as the post's text (see the post's data note); colours and frame as
cover_charts.py (dark #0e1828 surface, English blue #4096f0, no chart titles: the text around
each chart says what it shows).

Run inside the market container, writing to the store's data folder (it is shared with the
store container, which stores the PNGs as article images):

    docker-compose exec -T pokemon-momentum python - < scripts/blog/movers_charts.py

PNGs land in data/storefront/chart_tmp/; store them with storefront/app/images.store_original,
then delete chart_tmp from the market container (the files are root's):

    docker-compose exec -T pokemon-momentum rm -rf /app/data/storefront/chart_tmp
"""
import datetime as dt
import os

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BG, TEXT, MUTED, FAINT, GRID = "#0e1828", "#eaf1ff", "#93a6c8", "#6f82a6", "#1d2a40"
EN = "#4096f0"
OUT = "/app/data/storefront/chart_tmp/"
END_DATE = "2026-12-18"  # last day of the post's December window
PEAK_CARDS = [  # (productId, label) in the post's order
    (534919, "Mew ex, Paldean Fates"), (610516, "Umbreon ex, Prismatic Evolutions"),
    (517045, "Charizard ex, 151"), (633031, "Team Rocket's Mewtwo ex"),
    (633032, "Cynthia's Garchomp ex")]
plt.rcParams.update({"font.family": "DejaVu Sans", "text.color": TEXT, "axes.labelcolor": MUTED,
                     "xtick.color": MUTED, "ytick.color": MUTED, "font.size": 20})
MONTHS = [dt.date(2026, m, 1) for m in (1, 3, 5, 7, 9, 11)]


def frame(ax):
    """Recessive axes: no spines or ticks, a faint horizontal grid behind the data."""
    ax.set_facecolor(BG)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.tick_params(length=0)
    ax.grid(axis="y", color=GRID, linewidth=1.5)
    ax.set_axisbelow(True)


def typical_card(con):
    rows = con.execute("""
        with g as (select groupId from pokemon_groups
                   where (name like 'SV%' or name like 'ME%') and publishedOn::date < '2026-01-01'
                     and name not ilike '%promo%' and name not ilike '%energ%'),
        base as (select p.productId, p.subTypeName, median(marketPrice) jan
                 from pokemon_prices_named p join g using (groupId) join pokemon_products pr using (productId)
                 where pr.number <> '' and date between '2026-01-01' and '2026-01-14'
                 group by all having median(marketPrice) >= 20),
        daily as (select date, median(marketPrice / jan - 1) m
                  from pokemon_prices_named p join base b using (productId, subTypeName)
                  where date between '2026-01-01' and ? and marketPrice > 0 group by date)
        -- 7-day average so a single odd day doesn't make a spike
        select date, avg(m) over (order by date rows between 6 preceding and current row)
        from daily order by date""", [END_DATE]).fetchall()
    days = [d for d, _ in rows]
    vals = [v * 100 for _, v in rows]
    fig, ax = plt.subplots(figsize=(16, 9), dpi=100)
    fig.patch.set_facecolor(BG)
    frame(ax)
    fig.subplots_adjust(left=0.08, right=0.90, top=0.93, bottom=0.15)
    ax.axhline(0, color=MUTED, linewidth=1.5)
    ax.plot(days, vals, color=EN, linewidth=3)
    peak = max(range(len(vals)), key=vals.__getitem__)
    for i, offset, ha in ((peak, (0, 16), "center"), (len(vals) - 1, (12, -8), "left")):
        ax.plot([days[i]], [vals[i]], "o", color=EN, markersize=11, markeredgecolor=BG, markeredgewidth=2)
        when = "Now" if i == len(vals) - 1 else f"{days[i]:%b} {days[i].day}"
        ax.annotate(f"{when}  {vals[i]:+.0f}%", (days[i], vals[i]), xytext=offset, textcoords="offset points",
                    ha=ha, fontsize=24, fontweight="bold", color=TEXT)
        print("typical card", days[i], round(vals[i], 1))
    ax.set_ylim(-10, 70)
    ax.set_yticks([0, 20, 40, 60])
    ax.set_yticklabels(["January", "+20%", "+40%", "+60%"])
    ax.set_xticks(MONTHS)
    ax.set_xticklabels([f"{m:%b}" for m in MONTHS])
    end = dt.date.fromisoformat(END_DATE)
    fig.text(0.03, 0.03, f"Typical $20+ Scarlet & Violet / Mega Evolution card vs its January price, "
             f"to {end:%b} {end.day}, {end.year}. TCGplayer.  poke6s.com", fontsize=15, color=FAINT)
    fig.savefig(OUT + "movers-2026-typical-card.png", facecolor=BG)
    plt.close(fig)


def peaks(con):
    fig, axes = plt.subplots(2, 3, figsize=(16, 10), dpi=100)
    fig.patch.set_facecolor(BG)
    fig.subplots_adjust(left=0.07, right=0.97, top=0.92, bottom=0.10, hspace=0.45, wspace=0.28)
    for ax, (pid, label) in zip(axes.flat, PEAK_CARDS):
        rows = con.execute("""
            with d as (select date, median(marketPrice) over (order by date rows between 13 preceding and current row) m
                       from pokemon_prices_named
                       where productId = ? and subTypeName = 'Holofoil' and marketPrice > 0
                         and date between '2025-12-19' and ?)
            select date, m from d where date >= '2026-01-01' order by date""", [pid, END_DATE]).fetchall()
        days = [d for d, _ in rows]
        vals = [v for _, v in rows]
        frame(ax)
        ax.plot(days, vals, color=EN, linewidth=2.5)
        top = max(range(len(vals)), key=vals.__getitem__)
        ax.set_ylim(0, vals[top] * 1.3)
        # The last value sits right of its point, in room left past the line's end, so the
        # label never lands on a falling line.
        ax.set_xlim(days[0] - dt.timedelta(days=25), days[-1] + dt.timedelta(days=75))
        for i, offset, ha in ((top, (0, 12), "center"), (len(vals) - 1, (10, -7), "left")):
            ax.plot([days[i]], [vals[i]], "o", color=EN, markersize=9, markeredgecolor=BG, markeredgewidth=2)
            ax.annotate(f"${vals[i]:,.0f}", (days[i], vals[i]), xytext=offset, textcoords="offset points",
                        ha=ha, fontsize=17, fontweight="bold", color=TEXT)
        print(label, "peak", days[top], round(vals[top]), "now", round(vals[-1]))
        ax.set_title(label, fontsize=17, color=TEXT, loc="left", pad=10)
        ax.yaxis.set_major_formatter(lambda v, _: f"${v:,.0f}")
        ax.tick_params(labelsize=14)
        ax.set_xticks(MONTHS[::2])
        ax.set_xticklabels([f"{m:%b}" for m in MONTHS[::2]])
    axes.flat[-1].set_visible(False)
    fig.text(0.03, 0.025, "14-day median TCGplayer market price, 2026.  poke6s.com", fontsize=15, color=FAINT)
    fig.savefig(OUT + "movers-2026-peaks.png", facecolor=BG)
    plt.close(fig)


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    con = duckdb.connect("/app/data/processed/prices_db.duckdb", read_only=True)
    typical_card(con)
    peaks(con)
