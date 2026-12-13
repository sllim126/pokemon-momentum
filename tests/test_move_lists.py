"""The "Starting to move" lists (scripts/common/move_lists.py) on made-up price paths.

Each test builds 100 days of prices shaped like the owner's descriptions (a flat card that
lifts off, a quiet steady climber, a sudden spike) and checks which list catches it. Also: the
routes read the snapshot's flags in rank order.
"""

import unittest
from unittest import mock

import duckdb
import numpy as np

from scripts.common import move_lists
from scripts.dashboards import screener_routes

DAYS = move_lists.WINDOW_DAYS


def wiggle(price: float, days: int = DAYS) -> np.ndarray:
    """A flat price that still trades: a 2-cent wiggle every day."""
    return np.array([price + (0.02 if d % 2 else 0.0) for d in range(days)])


def run(*rows: np.ndarray) -> dict:
    return move_lists.compute(np.vstack(rows))


class EarlyMoversTests(unittest.TestCase):
    def test_flat_then_lifting_off_is_an_early_mover(self):
        lugia = wiggle(10.0)
        lugia[-8:] = [10.4, 10.4, 10.9, 10.9, 11.4, 11.4, 11.9, 12.0]  # steps up, +20% on the base
        out = run(lugia, wiggle(10.0))
        self.assertEqual(out["early"].tolist(), [True, False])  # the flat card isn't moving
        self.assertAlmostEqual(out["lift_pct"][0], 20.0, delta=0.5)  # $12 on a base of about $10.01
        self.assertEqual(out["early_rank"].tolist(), [1, 0])

    def test_already_far_off_its_base_is_not_early(self):
        gone = wiggle(10.0)
        gone[-8:] = [11, 12, 13, 14, 15, 15, 15.5, 16]  # +60%: past the early stage
        self.assertFalse(run(gone)["early"][0])

    def test_a_card_that_hardly_trades_is_not_an_early_mover(self):
        quiet = np.full(DAYS, 10.0)
        quiet[-8:] = [10.4, 10.4, 10.9, 10.9, 11.4, 11.4, 11.9, 11.9]  # 4 price changes in 30 days
        self.assertFalse(run(quiet)["early"][0])


class UnderTheRadarTests(unittest.TestCase):
    """Nearly flat for 90 days on a card that rarely trades, then a tick-up (owner, 2026-12-03)."""

    def waking(self) -> np.ndarray:
        """$10 for months, then three small steps in the last 10 days: +7.5%, 3 price changes."""
        prices = np.full(DAYS, 10.0)
        prices[-10:], prices[-6:], prices[-2:] = 10.3, 10.55, 10.75
        return prices

    def test_a_quiet_flat_card_starting_to_rise_is_under_the_radar(self):
        out = run(self.waking())
        self.assertTrue(out["radar"][0])
        self.assertAlmostEqual(out["rise_14d_pct"][0], 7.5, delta=0.1)

    def test_a_popular_card_is_not_under_the_radar(self):
        busy = self.waking() + np.array([0.02 if d % 2 else 0.0 for d in range(DAYS)])  # trades daily
        self.assertFalse(run(busy)["radar"][0])

    def test_a_card_already_climbing_is_not_under_the_radar(self):
        """A steady +47% over 90 days is a sloped chart, not a flat one (the first version's pick)."""
        prices = np.full(DAYS, 10.0)
        for step_day in range(DAYS - 1, DAYS - 92, -6):
            prices[step_day:] *= 1.026
        self.assertFalse(run(prices)["radar"][0])

    def test_flat_without_a_recent_rise_is_not_under_the_radar(self):
        creeping = np.full(DAYS, 10.0)
        creeping[-60:], creeping[-30:], creeping[-12:] = 10.2, 10.4, 10.6  # +6%, but +1.9% lately
        self.assertFalse(run(creeping)["radar"][0])


class BreakoutTests(unittest.TestCase):
    def test_a_sudden_jump_to_a_new_high_is_a_breakout(self):
        spike = wiggle(10.0)
        spike[-2:] = [11.5, 12.5]  # +25% in 3 days, above the 90-day high
        out = run(spike, wiggle(10.0))
        self.assertEqual(out["breakout"].tolist(), [True, False])
        self.assertAlmostEqual(out["jump_3d_pct"][0], 25.0, delta=0.5)

    def test_a_spike_on_a_card_that_never_trades_is_not_a_breakout(self):
        dead = np.full(DAYS, 10.0)
        dead[-1] = 13.0  # one odd sale, nothing before it
        self.assertFalse(run(dead)["breakout"][0])

    def test_a_card_that_already_ran_up_is_not_a_breakout(self):
        ran = wiggle(10.0)
        ran[-33:] = np.linspace(10, 18, 33)  # +80% over the month before the jump
        ran[-1] = ran[-4] * 1.2
        self.assertFalse(run(ran)["breakout"][0])

    def test_lugia_was_caught_twice(self):
        """Flat at $10.85, a lift in October (Early Movers), then $16.86 -> $27.30 (Breakouts)."""
        lift = wiggle(10.85)
        lift[-8:] = [11.25, 11.57, 11.57, 12.01, 12.01, 12.01, 12.01, 12.28]
        self.assertTrue(run(lift)["early"][0])
        spike = np.concatenate([wiggle(10.85, DAYS - 33), np.linspace(10.9, 15.5, 30), [16.86, 16.86, 27.30]])
        self.assertTrue(run(spike)["breakout"][0])


class ConsistentMoversTests(unittest.TestCase):
    """Clean 90-day trends: steady rise, no deep dip, still rising (owner, 2026-12-04)."""

    def smooth(self) -> np.ndarray:
        """$10 flat, then a steady climb to $14 over the last 90 days, trading every day."""
        prices = wiggle(10.0)
        prices[-90:] = np.linspace(10.1, 14.0, 90) + np.array([0.02 if d % 2 else 0.0 for d in range(90)])
        return prices

    def test_a_smooth_90_day_climb_is_a_consistent_mover(self):
        out = run(self.smooth(), wiggle(10.0))
        self.assertEqual(out["consistent"].tolist(), [True, False])
        self.assertLess(out["drawdown_90d_pct"][0], 1)

    def test_a_deep_dip_on_the_way_is_not_clean(self):
        dipped = self.smooth()
        dipped[-50:-40] *= 0.85  # 15% off its high for ten days
        self.assertFalse(run(dipped)["consistent"][0])

    def test_climb_drawdown_ignores_the_last_ten_days(self):
        """Small Dips ranks by the climb's smoothness: a dip in the last 10 days doesn't count."""
        recent = self.smooth()
        recent[-5:] *= 0.92  # today's small dip
        earlier = self.smooth()
        earlier[-50:-40] *= 0.85  # a 15% dip during the climb
        out = run(recent, earlier)
        self.assertLess(out["climb_drawdown_pct"][0], 1)
        self.assertAlmostEqual(out["climb_drawdown_pct"][1], 15.0, delta=0.5)
        self.assertGreater(out["drawdown_90d_pct"][0], 7)

    def test_a_trend_that_stopped_rising_is_not(self):
        stalled = self.smooth()
        stalled[-30:] = stalled[-31] - np.array([0.02 if d % 2 else 0.0 for d in range(30)])  # flat for a month
        self.assertFalse(run(stalled)["consistent"][0])


class ConfirmedMoversTests(unittest.TestCase):
    """Former Early Movers still holding the move (move_lists.compute_confirmed)."""

    DAYS = move_lists.CONFIRMED_WINDOW_DAYS

    def kept_going(self) -> np.ndarray:
        """Flat at ~$10 (trading), lifts off 25 days ago and keeps climbing to $13.50."""
        prices = wiggle(10.0, self.DAYS)
        prices[-25:] = np.linspace(10.3, 13.5, 25)
        return prices

    def test_an_early_mover_that_kept_going_is_confirmed(self):
        out = move_lists.compute_confirmed(np.vstack([self.kept_going(), wiggle(10.0, self.DAYS)]))
        self.assertEqual(out["confirmed"].tolist(), [True, False])
        self.assertTrue(5 <= out["days_since_early"][0] <= 45)
        self.assertGreater(out["rise_30d_pct"][0], 30)
        self.assertEqual(out["confirmed_rank"].tolist(), [1, 0])

    def test_one_that_fell_back_from_its_high_is_not(self):
        faded = self.kept_going()
        faded[-3:] = 12.0  # 11% under its 10-day high
        self.assertFalse(move_lists.compute_confirmed(faded[None, :])["confirmed"][0])


class MoveListRouteTests(unittest.TestCase):
    """The three routes read the snapshot's flags and keep its rank order."""

    def setUp(self):
        self.con = duckdb.connect()
        self.con.execute("""CREATE TABLE snap AS SELECT * FROM (VALUES
            (1, 1, 'Holofoil', 'card', 10.0, 1, 2), (2, 1, 'Holofoil', 'card', 20.0, 1, 1),
            (3, 1, 'Normal', 'sealed', 30.0, 0, NULL)) AS t(productId, groupId, subTypeName, productKind,
            latest_price, breakouts_default_flag, breakouts_default_rank)""")
        self.con.execute("""ALTER TABLE snap ADD COLUMN categoryId INTEGER DEFAULT 3""")
        self.con.execute("""ALTER TABLE snap ADD COLUMN latest_date DATE DEFAULT DATE '2026-12-02'""")
        for col in ("groupName", "productName", "imageUrl", "rarity", "number"):
            self.con.execute(f"ALTER TABLE snap ADD COLUMN {col} VARCHAR DEFAULT ''")
        for col in ("roc_7d_pct", "roc_30d_pct", "move_changes_30d", "move_base_price", "move_lift_pct",
                    "move_roc_90d_pct", "move_rise_14d_pct", "move_days_since_early", "move_drawdown_90d_pct", "move_rise_30d_pct", "move_from_high_pct", "move_jump_3d_pct", "move_prior_high_90d", "move_breakout_pct"):
            self.con.execute(f"ALTER TABLE snap ADD COLUMN {col} DOUBLE")
        self.con.execute("ALTER TABLE snap ADD COLUMN last_change_date DATE")
        self.con.execute("ALTER TABLE snap ADD COLUMN cross_date DATE")
        self.con.execute("ALTER TABLE snap ADD COLUMN hold_days INTEGER")

        def run_sql(sql, params=None):
            cursor = self.con.execute(sql, params or [])
            return [d[0] for d in cursor.description], cursor.fetchall()

        for name, value in {"q": run_sql, "screener_snapshot_from": lambda _cid: "snap"}.items():
            patcher = mock.patch.object(screener_routes, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def tearDown(self):
        self.con.close()

    def test_rank_order_and_columns(self):
        payload = screener_routes.breakouts(product_kind="card")
        rows = [dict(zip(payload["columns"], r)) for r in payload["rows"]]
        self.assertEqual([r["productId"] for r in rows], [2, 1])
        self.assertIn("jump_3d_pct", payload["columns"])
        self.assertIn("lift_pct", payload["columns"])
