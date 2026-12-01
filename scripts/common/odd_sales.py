"""Spot single odd sales in a printing's daily market price, and hold the last good price instead.

Why: TCGplayer's market price averages recent sales, so on a rarely sold card one junk sale
(a damaged copy, a fake, a graded card sold as raw) can hold the price far off for months.
Venusaur 1st Ed. (Base Shadowless 015/102) sat at ~$72 from 2025-08-14 to 2026-07-30 while
listings were $750+; Entei Star (EX Unseen Forces) sat at $0.99 from 2026-05-06 to 08-01 with a
$1,600 listing. Their 90-day changes read +1,272% and +107,678%.

The rule (agreed with the owner 2026-10-17, refined 2026-12-01):

- A "level" is a run of days with the same market price.
- A card's normal price is the median of its last 10 accepted levels.
- A new level is suspicious when it is under 40% or over 250% of the normal price.
- Back-to-back suspicious levels in the same direction form one episode. The episode is ignored
  (the last good price is held) unless listings back it on at least half of its days: for a drop,
  the lowest listing is at most twice the price; for a spike, the middle listing is at least half
  the price. Checking the whole episode, not each level, stops one cheap listing on one day from
  vouching for months of junk (it let Venusaur's $74.99 through in the October trial).
- Never "let the next level confirm it": averaged wobbles around the junk price fooled that.

The cleaned price is used for % changes, indicators, lists and the 6-Month Hold. TCGplayer's own
price is kept and still shown on card pages and charts (owner, 2026-10-17 and 2026-12-01).
Graded and other legitimately volatile prices are not special-cased: a real move is backed by
listings, so it is accepted.
"""

from __future__ import annotations

from statistics import median

LOW_RATIO = 0.40  # a level under 40% of the normal price is a suspicious drop
HIGH_RATIO = 2.50  # over 250% is a suspicious spike
HISTORY_LEVELS = 10  # the normal price is the median of this many accepted levels
# A printing whose highest and lowest prices are within this ratio can't have a suspicious level
# (the normal price always lies between them), so the nightly step skips it.
MIN_SPREAD_TO_CHECK = HIGH_RATIO


def _levels(days: list[dict]) -> list[tuple[float, list[dict]]]:
    """Group consecutive days with the same market price: [(price, [day, ...]), ...]."""
    out: list[tuple[float, list[dict]]] = []
    for day in days:
        price = day["market"]
        if price is None:
            continue
        if out and out[-1][0] == price:
            out[-1][1].append(day)
        else:
            out.append((price, [day]))
    return out


def _backed(day: dict, price: float, kind: str) -> bool:
    """Whether that day's listings support the suspicious price."""
    if kind == "drop":
        return day.get("low") is not None and day["low"] <= 2 * price
    return day.get("mid") is not None and day["mid"] >= price / 2


def clean_prices(days: list[dict]) -> dict:
    """Clean one printing's history.

    `days` are dicts with "date", "market", "low" and "mid", oldest first. Returns
    {date: cleaned price} for the days whose price is ignored only; every other day keeps its
    market price.
    """
    accepted: list[float] = []
    last_good: float | None = None
    episode: list[tuple[dict, float]] = []
    direction: str | None = None
    ignored_days: dict = {}
    for price, rows in _levels(days):
        kind = None
        if accepted:
            normal = median(accepted[-HISTORY_LEVELS:])
            ratio = price / normal if normal else 1.0
            kind = "drop" if ratio < LOW_RATIO else "spike" if ratio > HIGH_RATIO else None
        ignored = False
        if kind is None:
            episode, direction = [], None
        else:
            if kind != direction:
                episode, direction = [], kind
            episode.extend((row, price) for row in rows)
            backed = sum(1 for row, level in episode if _backed(row, level, kind))
            ignored = backed * 2 < len(episode)
        if ignored:
            for row in rows:
                ignored_days[row["date"]] = last_good
        else:
            accepted.append(price)
            last_good = price
    return ignored_days
