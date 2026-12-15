from datetime import date, timedelta
from itertools import pairwise

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from de_fomc_media_stocks_databricks.fomc import (
    FOMC_DECISIONS,
    NEXT_DECISION_DATE,
    TARGET_HIGH_BEFORE,
    FomcDecision,
)
from de_fomc_media_stocks_databricks.securities import HISTORY_START, SECURITIES
from de_fomc_media_stocks_databricks.transforms import (
    daily_prices,
    date_dimension,
    event_windows,
    fomc_decision_dimension,
    rate_regime_returns,
    security_dimension,
)


def _weekdays(first: date, last: date) -> list[date]:
    days = [first + timedelta(days=n) for n in range((last - first).days + 1)]
    return [day for day in days if day.weekday() < 5]


def _growing(
    ticker: str, days: list[date], rate: float
) -> list[tuple[str, date, float]]:
    """Closing prices that rise by ``rate`` every day."""
    return [(ticker, day, 100 * (1 + rate) ** n) for n, day in enumerate(days)]


def _silver(spark: SparkSession, closes: list[tuple[str, date, float]]) -> DataFrame:
    return spark.createDataFrame(
        [(ticker, day, close, 0.0, 1.0) for ticker, day, close in closes],
        "ticker STRING, date DATE, close DOUBLE, div_cash DOUBLE, split_factor DOUBLE",
    )


def _windows(
    spark: SparkSession,
    closes: list[tuple[str, date, float]],
    decision_days: list[date],
) -> dict[tuple[str, date], Row]:
    """Event windows by (security_id, decision_date), through the real gold steps."""
    silver = _silver(spark, closes)
    dates = date_dimension(silver)
    securities = security_dimension(spark, SECURITIES)
    decisions = [FomcDecision(day, 0.0, 0.25) for day in decision_days]
    rows = event_windows(
        fomc_decision_dimension(spark, decisions, 0.25, dates),
        "decision_date",
        "decision_day",
        securities,
        dates,
        daily_prices(silver, securities, dates),
    ).collect()
    result = {(row.security_id, row.decision_date): row for row in rows}
    assert len(result) == len(rows)
    return result


def test_reference_file_is_consistent() -> None:
    days = [d.decision_date for d in FOMC_DECISIONS]

    assert days[0] >= HISTORY_START
    assert all(d.target_high - d.target_low == 0.25 for d in FOMC_DECISIONS)
    # Meetings are six to eight weeks apart: a longer gap is a forgotten row.
    gaps = [after - before for before, after in pairwise([*days, NEXT_DECISION_DATE])]
    assert all(timedelta(0) < gap <= timedelta(weeks=8) for gap in gaps)
    unscheduled = [d.decision_date for d in FOMC_DECISIONS if not d.is_scheduled]
    assert unscheduled == [date(2020, 3, 3), date(2020, 3, 15)]


def test_decisions_get_rate_change_and_trading_day(spark: SparkSession) -> None:
    days = _weekdays(date(2020, 1, 27), date(2022, 3, 16))
    dates = date_dimension(_silver(spark, _growing("SPY", days, 0.0)))

    rows = fomc_decision_dimension(
        spark, FOMC_DECISIONS, TARGET_HIGH_BEFORE, dates
    ).collect()

    found = {row.decision_date: row for row in rows}
    assert len(rows) == len(FOMC_DECISIONS)
    changes = {
        day: (found[day].rate_change_bps, found[day].action, found[day].event_date)
        for day in (
            date(2020, 1, 29),
            date(2020, 3, 3),
            date(2020, 3, 15),
            date(2022, 3, 16),
            date(2022, 5, 4),
        )
    }
    assert changes == {
        date(2020, 1, 29): (0, "hold", date(2020, 1, 29)),
        date(2020, 3, 3): (-50, "cut", date(2020, 3, 3)),
        date(2020, 3, 15): (-100, "cut", date(2020, 3, 16)),  # a Sunday
        date(2022, 3, 16): (25, "raise", date(2022, 3, 16)),
        date(2022, 5, 4): (50, "raise", None),  # no prices yet
    }


def test_window_compounds_each_part_and_subtracts_spy(spark: SparkSession) -> None:
    days = _weekdays(date(2020, 3, 2), date(2020, 3, 27))
    decision = date(2020, 3, 15)
    closes = [*_growing("SPY", days, 0.01), *_growing("WBD", days, 0.02)]

    windows = _windows(spark, closes, [decision])

    # Two symbols (DISCA, WBD), one row.
    row = windows["warner_bros_discovery", decision]
    assert row.event_date == date(2020, 3, 16)
    assert row.return_before == pytest.approx(1.02**5 - 1)
    assert row.return_decision_day == pytest.approx(0.02)
    assert row.return_after == pytest.approx(1.02**5 - 1)
    assert row.return_before_minus_spy == pytest.approx(1.02**5 - 1.01**5)
    assert row.return_decision_day_minus_spy == pytest.approx(0.01)
    assert row.return_after_minus_spy == pytest.approx(1.02**5 - 1.01**5)
    assert (row.days_before, row.days_decision_day, row.days_after) == (5, 1, 5)
    assert windows["spy", decision].return_after_minus_spy == pytest.approx(0.0)


def test_window_part_is_null_when_a_day_is_missing(spark: SparkSession) -> None:
    # Prices end two days after the decision.
    days = _weekdays(date(2020, 3, 2), date(2020, 3, 18))
    decision = date(2020, 3, 16)
    disney = [row for row in _growing("DIS", days, 0.02) if row[1].day != 11]

    windows = _windows(spark, [*_growing("SPY", days, 0.01), *disney], [decision])

    row = windows["disney", decision]
    # No return on the missing day or on the day after it.
    assert (row.days_before, row.return_before) == (3, None)
    assert row.return_before_minus_spy is None
    assert row.return_decision_day == pytest.approx(0.02)
    assert (row.days_after, row.return_after) == (2, None)


def test_window_follows_the_life_of_a_security(spark: SparkSession) -> None:
    days = _weekdays(date(2025, 12, 22), date(2026, 1, 16))
    listed = [day for day in days if day >= date(2026, 1, 5)]
    autumn = _weekdays(date(2026, 9, 21), date(2026, 10, 16))
    traded = [day for day in autumn if day <= date(2026, 10, 5)]
    closes = [
        *_growing("SPY", days + autumn, 0.01),
        *_growing("VSNT", listed, 0.02),
        *_growing("WBD", traded, 0.02),
        *_growing("SKYD", autumn, 0.02),
    ]
    before_listing, after_listing = date(2026, 1, 2), date(2026, 1, 6)
    before_end, after_end = date(2026, 10, 2), date(2026, 10, 7)

    windows = _windows(
        spark, closes, [before_listing, after_listing, before_end, after_end]
    )

    assert ("versant", before_listing) not in windows
    versant = windows["versant", after_listing]
    assert (versant.days_before, versant.return_before) == (0, None)
    assert versant.return_decision_day == pytest.approx(0.02)

    wbd = windows["warner_bros_discovery", before_end]
    assert wbd.return_before == pytest.approx(1.02**5 - 1)
    assert (wbd.days_after, wbd.return_after) == (1, None)
    assert ("warner_bros_discovery", after_end) not in windows

    # Renamed from PSKY on October 6: the window runs across the rename.
    skydance = windows["skydance_b", before_end]
    assert skydance.return_after == pytest.approx(1.02**5 - 1)


HOLD_RAISE_TWICE_CUT = [
    FomcDecision(date(2026, 1, 6), 1.0, 1.25),
    FomcDecision(date(2026, 1, 8), 1.25, 1.5),
    FomcDecision(date(2026, 1, 13), 1.5, 1.75),
    FomcDecision(date(2026, 1, 15), 1.25, 1.5),
    FomcDecision(date(2026, 2, 25), 1.0, 1.25),  # no prices yet
]


def _regimes(
    spark: SparkSession,
    closes: list[tuple[str, date, float]],
    decisions: list[FomcDecision],
) -> dict[tuple[str, int], Row]:
    """Regime returns by (security_id, phase_number), through the real gold steps."""
    silver = _silver(spark, closes)
    dates = date_dimension(silver)
    securities = security_dimension(spark, SECURITIES)
    rows = rate_regime_returns(
        fomc_decision_dimension(spark, decisions, 1.25, dates),
        securities,
        dates,
        daily_prices(silver, securities, dates),
    ).collect()
    result = {(row.security_id, row.phase_number): row for row in rows}
    assert len(result) == len(rows)
    return result


def test_regime_phases_start_the_day_after_a_new_action(spark: SparkSession) -> None:
    days = _weekdays(date(2026, 1, 2), date(2026, 1, 20))
    closes = [*_growing("SPY", days, 0.01), *_growing("DIS", days, 0.02)]

    regimes = _regimes(spark, closes, HOLD_RAISE_TWICE_CUT)

    phases = [regimes["disney", number] for number in (1, 2, 3)]
    assert max(number for _, number in regimes) == len(phases)
    assert [(p.regime, p.first_date, p.last_date, p.trading_days) for p in phases] == [
        ("hold", date(2026, 1, 7), date(2026, 1, 8), 2),
        # The second raise continues the phase.
        ("raise", date(2026, 1, 9), date(2026, 1, 15), 5),
        ("cut", date(2026, 1, 16), date(2026, 1, 20), 3),
    ]
    assert phases[1].total_return == pytest.approx(1.02**5 - 1)
    assert phases[1].average_daily_return == pytest.approx(0.02)
    assert phases[1].total_return_minus_spy == pytest.approx(1.02**5 - 1.01**5)
    assert regimes["spy", 2].total_return_minus_spy == pytest.approx(0.0)


def test_regime_return_needs_every_day_after_listing(spark: SparkSession) -> None:
    days = _weekdays(date(2026, 1, 2), date(2026, 1, 20))
    # Listed on January 5, so its first return is on January 6.
    versant = [row for row in _growing("VSNT", days, 0.02) if row[1].day >= 5]
    disney = [row for row in _growing("DIS", days, 0.02) if row[1].day != 12]
    closes = [*_growing("SPY", days, 0.01), *versant, *disney]

    regimes = _regimes(spark, closes, HOLD_RAISE_TWICE_CUT)

    assert regimes["versant", 1].total_return == pytest.approx(1.02**2 - 1)
    gap = regimes["disney", 2]
    assert gap.trading_days == 5
    assert gap.total_return is None
    assert gap.average_daily_return is None
    assert gap.total_return_minus_spy is None
    assert regimes["disney", 3].total_return == pytest.approx(1.02**3 - 1)


def test_regime_leaves_out_the_listing_day(spark: SparkSession) -> None:
    # Skydance was listed on August 7, 2025, inside the phase.
    days = _weekdays(date(2025, 8, 4), date(2025, 8, 12))
    listed = [day for day in days if day >= date(2025, 8, 7)]
    closes = [*_growing("SPY", days, 0.01), *_growing("SKYD", listed, 0.02)]

    regimes = _regimes(spark, closes, [FomcDecision(date(2025, 8, 4), 1.0, 1.25)])

    skydance = regimes["skydance_b", 1]
    assert (skydance.first_date, skydance.trading_days) == (date(2025, 8, 8), 3)
    assert skydance.total_return == pytest.approx(1.02**3 - 1)


def test_regime_stops_on_the_last_trading_day(spark: SparkSession) -> None:
    # Warner Bros. Discovery last traded on October 5, 2026, inside the first phase.
    days = _weekdays(date(2026, 9, 30), date(2026, 10, 12))
    traded = [day for day in days if day <= date(2026, 10, 5)]
    closes = [*_growing("SPY", days, 0.01), *_growing("WBD", traded, 0.02)]
    decisions = [
        FomcDecision(date(2026, 9, 30), 1.0, 1.25),
        FomcDecision(date(2026, 10, 7), 1.25, 1.5),
    ]

    regimes = _regimes(spark, closes, decisions)

    wbd = regimes["warner_bros_discovery", 1]
    assert (wbd.last_date, wbd.trading_days) == (date(2026, 10, 5), 3)
    assert wbd.total_return == pytest.approx(1.02**3 - 1)
    assert ("spy", 2) in regimes
    assert ("warner_bros_discovery", 2) not in regimes
