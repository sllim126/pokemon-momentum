"""The "Starting to move" lists (Early Movers, Under the Radar, Breakouts), Confirmed Movers
and Consistent Movers.

Rules rewritten 2026-12-03 from the owner's own descriptions, after the old ones (three daily
rises in a row, small 7/30/90-day changes, a short hold above the 30-day average) turned out to
show few cards, mostly cheap ones moving 1-5%, and missed the move the owner wanted caught:
Lugia 78/124 Reverse Holo (XY Fates Collide), flat at about $10.85 from 9 September to 10
October, $12 by 16 October, $15 by the end of October, then $16.86 to $27.30 on 13 November
and $38 by the end of November. TCGplayer prices move in steps with flat days between, so a
"three rises in a row" rule almost never fires on a card like that.

The three lists, in the owner's words and as rules (all on cleaned daily prices, $5 and up):

- Early Movers: "cards that have been pretty stagnant/steady but then start increasing".
  Flat base (from 45 to 10 days ago the price stayed within EARLY_BASE_RANGE of its median),
  now EARLY_MIN_LIFT to EARLY_MAX_LIFT above that base, with at least EARLY_MIN_UP_STEPS rises
  in the last 14 days, not falling back (within 3% of its 5-day high), and trading
  (EARLY_MIN_CHANGES price changes in 30 days). Most traded first. Lugia: 16-25 October.
- Under the Radar: "not the most popular or with lots of price changes, but quietly growing
  ... starting to make some moves". A 90-day chart that looks nearly flat (owner, 2026-12-03:
  "I expected a lot more flat for the 90 day pricing"): up only RADAR_MIN_90D to RADAR_MAX_90D
  over 90 days, no 30-day stretch down more than RADAR_MIN_STEP, never more than
  RADAR_MAX_DRAWDOWN below its high, no 3-day jump over RADAR_MAX_JUMP; then up RADAR_MIN_14D or
  more in the last 14 days (starting to move); and only RADAR_MIN_CHANGES to RADAR_MAX_CHANGES
  price changes in 30 days (not a popular card). Biggest 14-day rise first. (The first version,
  2026-12-03, wanted a steady +15-80% climb instead: better later results, 31% up 10%+, but
  sloped charts, so not what the owner meant.)
- Breakouts: "flat or slowly increasing (or decreasing), then suddenly spikes and starts going
  higher: action RIGHT NOW". Up BREAKOUT_MIN_JUMP in the last 3 days, to BREAKOUT_OVER_HIGH
  above its earlier 90-day high, after rising no more than BREAKOUT_MAX_PRIOR_RISE in the month
  before, with BREAKOUT_MIN_CHANGES price changes in that month (so not one odd sale on a card
  that never trades). Biggest jump first. Lugia: 13-15 November.

Backtest (every day 1 Aug - 2 Dec 2026, a card counted once per 30 days; a typical $5+ card
moved +0.4% over the next 30 days, 52% rose and 17% rose 10%+): Early Movers ~120 cards a day,
30-day median +5.4%, 79% up, 30% up 10%+; Under the Radar ~60 a day, +4.3%, 78%, 25%;
Breakouts ~18 a day, +6.0%, 68%, 38%. The Track record (pick_tracker.py) keeps score from here.

Confirmed Movers (compute_confirmed, reworked 2026-12-03): the next step after Early Movers, so
the lists read as a chain, Early Movers -> Confirmed Movers -> Consistent Movers. The owner wants
the lists to find cards to buy at market and resell at a profit in the nearer future. The old
rule (5+ days with price over its 30-day average and 7-day over 30-day) held about 6,000 cards,
and the list showed the 200 with the longest streak (7+ months), so it never showed a move that
was new. Now: a card that was an Early Mover CONFIRMED_EARLY_MIN to CONFIRMED_EARLY_MAX days ago,
isn't one today (it has left its base), has stayed above its 30-day average for
CONFIRMED_MIN_HOLD days, is up CONFIRMED_MIN_30D to CONFIRMED_MAX_30D in 30 days, is within
CONFIRMED_NEAR_HIGH of its 10-day high (holding the move) and trades (EARLY_MIN_CHANGES). Steadiest
first (closest to its 10-day high, then biggest 30-day rise).
Backtest, picks 1 Feb - 2 Dec 2026, the top 25 a day, share up 15%+ (what clears ~13% selling
fees): 38% after 30 days, 55% after 60, 61% after 90, 64% after 180; any $5+ card that trades:
12%, 28%, 40%, 63%. The edge is in the first 1-3 months; by 6 months the market (which rose
through spring 2026) caught up. Early Movers picks, for comparison: 22%, 46%, 59%, 75%.

Consistent Movers (in compute(), reworked 2026-12-04): clean 90-day trends, the long-hold list
at the end of the chain. Up CONSISTENT_MIN_90D to CONSISTENT_MAX_90D over 90 days, up in the last
30 days and in the 30 before, never more than CONSISTENT_MAX_DIP below its high on the way, above
its 30-day average every day for CONSISTENT_MIN_HOLD days, trading (EARLY_MIN_CHANGES). Smoothest
first (smallest dip, then biggest 90-day rise). The old rule (30+ days above the 30-day average,
longest first) put year-long grinders at the top: good over 6 months (84% up 15%+) but weak
over 30 days (15%). Backtest, picks 1 Feb - 2 Dec 2026, top 25 a day, share up 15%+: 27% at 30
days, 54% at 60, 68% at 90, 85% at 180 (median +48%); any $5+ card: 12%, 27%, 39%, 62%. The
6-month figure leans on spring 2026, when the whole market rose; 90 days is the firmer result.

compute() works on a price matrix so the nightly build (build_screener_snapshot.py) and the
tests share one copy of the rules.
"""

from __future__ import annotations

import warnings

import numpy as np

MIN_PRICE = 5.0
WINDOW_DAYS = 100  # daily prices compute() needs: 90 days back plus the 3-day jump and slack
CHANGE_CENTS = 0.005  # a price "change" is a move of a cent or more

EARLY_BASE_RANGE = 0.10
EARLY_MIN_LIFT = 0.10
EARLY_MAX_LIFT = 0.40
EARLY_MIN_UP_STEPS = 2
EARLY_MIN_CHANGES = 6

RADAR_MIN_90D = 0.03
RADAR_MAX_90D = 0.20
RADAR_MIN_STEP = -0.02  # each 30-day stretch: down no more than 2%
RADAR_MAX_DRAWDOWN = 0.05
RADAR_MAX_JUMP = 0.10
RADAR_MIN_14D = 0.07  # 5% gave ~150 cards a day, 7% about 60 (and better results)
RADAR_MIN_CHANGES = 3
RADAR_MAX_CHANGES = 12

CONFIRMED_EARLY_MIN = 5  # days since it was an Early Mover
CONFIRMED_EARLY_MAX = 45
CONFIRMED_MIN_HOLD = 10  # days in a row above its 30-day average
CONFIRMED_MIN_30D = 0.10
CONFIRMED_MAX_30D = 0.50
CONFIRMED_NEAR_HIGH = 0.05  # within 5% of its 10-day high
CONFIRMED_WINDOW_DAYS = WINDOW_DAYS + CONFIRMED_EARLY_MAX  # compute_confirmed needs this many days

CONSISTENT_MIN_90D = 0.20
CONSISTENT_MAX_90D = 1.00
CONSISTENT_MAX_DIP = 0.10  # never more than 10% below its high over the 90 days
CONSISTENT_MIN_HOLD = 30  # days in a row above its 30-day average

BREAKOUT_MIN_JUMP = 0.15
BREAKOUT_OVER_HIGH = 0.05
BREAKOUT_MAX_PRIOR_RISE = 0.60
BREAKOUT_MIN_CHANGES = 5


def compute(prices: np.ndarray) -> dict[str, np.ndarray]:
    """Flags, ranks and the figures the lists show, for the last day of `prices`.

    prices: one row per printing, one column per calendar day, oldest first, the last column
    being the latest price date; days without a reading carry the last price forward (NaN
    before a printing's first price). Needs at least 94 columns; WINDOW_DAYS is plenty.

    Returns arrays (one entry per row): early/radar/consistent/breakout flags (bool) and ranks
    (1 = top of the list, 0 = not on it), drawdown_90d_pct (Consistent Movers: deepest dip below
    its high in 90 days), climb_drawdown_pct (Small Dips: the same for the 90 days before the
    last 10), plus base_price and lift_pct (Early Movers), rise_14d_pct and
    roc_90d_pct (Under the Radar), jump_3d_pct, prior_high_90d and breakout_pct (Breakouts), and changes_30d.
    Percentages are in percent (12.5 = +12.5%).
    """
    P = np.asarray(prices, dtype=float)
    if P.ndim != 2 or P.shape[1] < 94:
        raise ValueError(f"need a 2-D price matrix with at least 94 days, got {P.shape}")
    t = P.shape[1] - 1
    now = P[:, t]

    def back(k: int) -> np.ndarray:
        return P[:, t - k]

    def changes(first: int, last: int) -> np.ndarray:
        """Days with a price change of a cent or more between columns first..last."""
        return (np.abs(np.diff(P[:, first:last + 1], axis=1)) > CHANGE_CENTS).sum(axis=1)

    with warnings.catch_warnings(), np.errstate(invalid="ignore", divide="ignore"):
        # Rows with no prices in a window give all-NaN slices; their comparisons come out False.
        warnings.simplefilter("ignore", RuntimeWarning)
        priced = now >= MIN_PRICE
        changes_30d = changes(t - 30, t)

        # Early Movers: a flat base 45..10 days ago, then a lift off it.
        base_window = P[:, t - 45:t - 9]
        base = np.nanmedian(base_window, axis=1)
        base_range = (np.nanmax(base_window, axis=1) - np.nanmin(base_window, axis=1)) / base
        lift = now / base - 1
        last_14 = P[:, t - 14:t + 1]
        up_steps = (np.diff(last_14, axis=1) > last_14[:, :-1] * 0.005).sum(axis=1)  # rises of 0.5%+
        holding = now >= np.nanmax(P[:, t - 5:t + 1], axis=1) * 0.97
        early = (priced & (base_range <= EARLY_BASE_RANGE) & (lift >= EARLY_MIN_LIFT) & (lift <= EARLY_MAX_LIFT)
                 & (up_steps >= EARLY_MIN_UP_STEPS) & holding & (changes_30d >= EARLY_MIN_CHANGES))

        # Under the Radar: a nearly flat 90 days on a card that rarely trades, then a tick-up.
        roc_90 = now / back(90) - 1
        rise_14 = now / back(14) - 1
        steps = (back(60) / back(90) - 1, back(30) / back(60) - 1, now / back(30) - 1)
        last_90 = P[:, t - 90:t + 1]
        drawdown = np.nanmax(1 - last_90 / np.fmax.accumulate(last_90, axis=1), axis=1)
        # Small Dips' ranking (2026-12-05): the deepest dip during the climb, i.e. the 90 days
        # before the last 10, so the current small dip doesn't count against it.
        climb = P[:, t - 89:t - 9]
        climb_drawdown = np.nanmax(1 - climb / np.fmax.accumulate(climb, axis=1), axis=1)
        biggest_jump = np.nanmax(last_90[:, 3:] / last_90[:, :-3] - 1, axis=1)
        radar = (priced & (roc_90 >= RADAR_MIN_90D) & (roc_90 <= RADAR_MAX_90D)
                 & np.logical_and.reduce([s >= RADAR_MIN_STEP for s in steps])
                 & (drawdown <= RADAR_MAX_DRAWDOWN) & (biggest_jump <= RADAR_MAX_JUMP)
                 & (rise_14 >= RADAR_MIN_14D)
                 & (changes_30d >= RADAR_MIN_CHANGES) & (changes_30d <= RADAR_MAX_CHANGES))

        # Consistent Movers: a clean 90-day trend (drawdown from the Under the Radar block above).
        sma30 = np.stack([np.nanmean(P[:, d - 29:d + 1], axis=1) for d in range(t - CONSISTENT_MIN_HOLD + 1, t + 1)], axis=1)
        held_above = (P[:, t - CONSISTENT_MIN_HOLD + 1:t + 1] > sma30).all(axis=1)
        consistent = (priced & (roc_90 >= CONSISTENT_MIN_90D) & (roc_90 <= CONSISTENT_MAX_90D)
                      & (now > back(30)) & (back(30) > back(60)) & (drawdown <= CONSISTENT_MAX_DIP)
                      & held_above & (changes_30d >= EARLY_MIN_CHANGES))

        # Breakouts: a sudden jump to a new 90-day high after a calm month that still traded.
        jump = now / back(3) - 1
        prior_high = np.nanmax(P[:, t - 90:t - 3], axis=1)
        prior_rise = back(3) / back(33) - 1
        breakout = (priced & (jump >= BREAKOUT_MIN_JUMP) & (now >= prior_high * (1 + BREAKOUT_OVER_HIGH))
                    & (prior_rise <= BREAKOUT_MAX_PRIOR_RISE) & (changes(t - 33, t - 3) >= BREAKOUT_MIN_CHANGES))

    def rank(flag: np.ndarray, *keys: np.ndarray) -> np.ndarray:
        """1..n down the list for flagged rows, sorted by keys (first key first, all descending)."""
        out = np.zeros(len(flag), dtype=int)
        ids = np.where(flag)[0]
        order = np.lexsort(tuple(-np.nan_to_num(k[ids]) for k in reversed(keys)))
        out[ids[order]] = np.arange(1, len(ids) + 1)
        return out

    pct = lambda a: np.where(np.isfinite(a), a * 100, np.nan)  # noqa: E731
    return {
        "early": early,
        "early_rank": rank(early, changes_30d.astype(float), lift),
        "radar": radar,
        "radar_rank": rank(radar, rise_14),
        "consistent": consistent,
        "consistent_rank": rank(consistent, roc_90 / 100 - drawdown),  # smallest dip, then biggest rise
        "drawdown_90d_pct": pct(drawdown),
        "climb_drawdown_pct": pct(climb_drawdown),
        "breakout": breakout,
        "breakout_rank": rank(breakout, jump),
        "changes_30d": changes_30d,
        "base_price": base,
        "lift_pct": pct(lift),
        "roc_90d_pct": pct(roc_90),
        "rise_14d_pct": pct(rise_14),
        "jump_3d_pct": pct(jump),
        "prior_high_90d": prior_high,
        "breakout_pct": pct(now / prior_high - 1),
    }


def compute_confirmed(prices: np.ndarray) -> dict[str, np.ndarray]:
    """Confirmed Movers for the last day of `prices` (same layout as compute()).

    Needs CONFIRMED_WINDOW_DAYS columns: it re-runs the Early Movers rule for each of the last
    CONFIRMED_EARLY_MAX days to know which cards were Early Movers then. Returns the flag, the
    rank (1 = top, 0 = not on the list), days_since_early (days since it was last an Early
    Mover, NaN if not in the window), rise_30d_pct and from_high_pct (% below its 10-day high).
    """
    P = np.asarray(prices, dtype=float)
    if P.ndim != 2 or P.shape[1] < CONFIRMED_WINDOW_DAYS:
        raise ValueError(f"need at least {CONFIRMED_WINDOW_DAYS} days, got {P.shape}")
    t = P.shape[1] - 1
    now = P[:, t]
    # Early Movers on each of the last CONFIRMED_EARLY_MAX days (0 = today).
    early_days_ago = np.full(len(P), np.nan)
    for ago in range(CONFIRMED_EARLY_MAX, -1, -1):  # oldest first, so the latest day wins
        end = t - ago + 1
        flagged = compute(P[:, end - WINDOW_DAYS:end])["early"]
        early_days_ago[flagged] = ago
    with warnings.catch_warnings(), np.errstate(invalid="ignore", divide="ignore"):
        warnings.simplefilter("ignore", RuntimeWarning)
        # Days in a row above the 30-day average, counted back from today (up to 40 checked).
        sma30 = np.stack([np.nanmean(P[:, d - 29:d + 1], axis=1) for d in range(t - 40, t + 1)], axis=1)
        above = P[:, t - 40:t + 1] > sma30
        hold = np.argmin(np.concatenate([above[:, ::-1], np.zeros((len(P), 1), bool)], axis=1), axis=1)
        rise_30 = now / P[:, t - 30] - 1
        high_10 = np.nanmax(P[:, t - 10:t + 1], axis=1)
        near_high = now / high_10
        changes_30d = (np.abs(np.diff(P[:, t - 30:t + 1], axis=1)) > CHANGE_CENTS).sum(axis=1)
        confirmed = ((now >= MIN_PRICE) & (early_days_ago >= CONFIRMED_EARLY_MIN) & (early_days_ago <= CONFIRMED_EARLY_MAX)
                     & (hold >= CONFIRMED_MIN_HOLD) & (rise_30 >= CONFIRMED_MIN_30D) & (rise_30 <= CONFIRMED_MAX_30D)
                     & (near_high >= 1 - CONFIRMED_NEAR_HIGH) & (changes_30d >= EARLY_MIN_CHANGES))
    rank = np.zeros(len(P), dtype=int)
    ids = np.where(confirmed)[0]
    order = np.argsort(-np.nan_to_num(near_high[ids] + rise_30[ids] / 100))  # steadiest, then biggest rise
    rank[ids[order]] = np.arange(1, len(ids) + 1)
    return {
        "confirmed": confirmed,
        "confirmed_rank": rank,
        "days_since_early": early_days_ago,
        "rise_30d_pct": np.where(np.isfinite(rise_30), rise_30 * 100, np.nan),
        "from_high_pct": np.where(np.isfinite(near_high), (1 - near_high) * 100, np.nan),
    }
