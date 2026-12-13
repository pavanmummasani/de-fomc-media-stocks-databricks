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
    fomc_decision_dimension,
    fomc_event_windows,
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
    rows = fomc_event_windows(
        fomc_decision_dimension(spark, decisions, 0.25, dates),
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
