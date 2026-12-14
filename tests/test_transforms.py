from datetime import date, timedelta

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from de_fomc_media_stocks_databricks.securities import SECURITIES
from de_fomc_media_stocks_databricks.transforms import (
    FRED_SERIES,
    MIN_SENSITIVITY_DAYS,
    SENSITIVITY_DAYS,
    clean_prices,
    clean_rates,
    daily_prices,
    daily_rates,
    date_dimension,
    rate_sensitivity,
    security_dimension,
)

Price = tuple[str, date, float, float, float]


def _prices(spark: SparkSession, rows: list[Price]) -> DataFrame:
    """Silver prices from (ticker, date, close, div_cash, split_factor)."""
    return spark.createDataFrame(
        [(t, d, c, c, c, c, 100, div, split) for t, d, c, div, split in rows],
        "ticker STRING, date DATE, open DOUBLE, high DOUBLE, low DOUBLE, "
        "close DOUBLE, volume BIGINT, div_cash DOUBLE, split_factor DOUBLE",
    )


def _returns(spark: SparkSession, rows: list[Price]) -> dict[tuple[str, date], float]:
    """Daily returns by (ticker, date)."""
    result = _daily_prices(spark, rows).collect()
    assert len(result) == len(rows)
    return {(row.ticker, row.date): row.daily_return for row in result}


def _daily_prices(spark: SparkSession, rows: list[Price]) -> DataFrame:
    """Gold prices, with every date in ``rows`` a trading day."""
    market = [("SPY", day, 1.0, 0.0, 1.0) for day in {row[1] for row in rows}]
    return daily_prices(
        _prices(spark, rows),
        security_dimension(spark, SECURITIES),
        date_dimension(_prices(spark, market)),
    )


def test_clean_prices_drops_loader_columns(spark: SparkSession) -> None:
    prices = _prices(spark, [("DIS", date(2026, 1, 2), 100.0, 0.0, 1.0)])
    raw = prices.selectExpr("*", "'x' AS _dlt_load_id", "'y' AS _dlt_id")

    cleaned = clean_prices(raw, security_dimension(spark, SECURITIES))

    assert cleaned.columns == prices.columns


def test_clean_prices_marks_securities_without_prices(spark: SparkSession) -> None:
    securities = security_dimension(spark, SECURITIES)
    current = {row.ticker for row in securities.where("is_current").collect()}
    prices = _prices(
        spark,
        [
            ("DIS", date(2026, 1, 2), 100.0, 0.0, 1.0),
            ("NOPE", date(2026, 1, 2), 1.0, 0.0, 1.0),
        ],
    )

    rows = clean_prices(prices, securities).collect()
    from_empty = clean_prices(prices.limit(0), securities).collect()

    assert {row.ticker for row in rows if row.date is None} == current - {"DIS"}
    assert {row.ticker for row in rows if row.date is not None} == {"DIS", "NOPE"}
    assert {row.ticker for row in from_empty if row.date is None} == current


def test_clean_rates_drops_holidays_and_marks_missing_series(
    spark: SparkSession,
) -> None:
    raw = spark.createDataFrame(
        [("DGS10", date(2026, 1, 1), None), ("DGS10", date(2026, 1, 2), 4.0)],
        "series_id STRING, date DATE, value DOUBLE",
    )

    rows = clean_rates(raw).collect()

    assert [row.date for row in rows if row.series_id == "DGS10"] == [date(2026, 1, 2)]
    missing = {row.series_id for row in rows if row.date is None}
    assert missing == set(FRED_SERIES) - {"DGS10"}


def test_clean_rates_marks_two_values_for_a_day(spark: SparkSession) -> None:
    day, next_day = date(2026, 1, 2), date(2026, 1, 5)
    raw = spark.createDataFrame(
        [("DGS10", day, 4.0), ("DGS10", day, 4.1), ("DGS10", next_day, 4.2)],
        "series_id STRING, date DATE, value DOUBLE",
    )

    rows = clean_rates(raw).where("series_id = 'DGS10'").collect()

    assert sorted((row.date, row.value is None) for row in rows) == [
        (day, True),
        (day, True),
        (next_day, False),
    ]


def test_security_dimension_marks_only_the_latest_symbol(spark: SparkSession) -> None:
    rows = security_dimension(spark, SECURITIES).collect()

    assert len(rows) == len(SECURITIES)
    current = {row.security_id: row.ticker for row in rows if row.is_current}
    assert current["skydance_b"] == "SKYD"
    assert current["paramount_a"] == "PARAA"
    assert current["warner_bros_discovery"] == "WBD"
    assert sum(row.is_current for row in rows) == len(current)


def test_date_dimension_covers_every_day_and_flags_trading(
    spark: SparkSession,
) -> None:
    prices = _prices(
        spark,
        [
            ("SPY", date(2026, 1, 2), 1.0, 0.0, 1.0),
            ("DIS", date(2026, 1, 2), 1.0, 0.0, 1.0),
            ("SPY", date(2026, 1, 5), 1.0, 0.0, 1.0),
        ],
    )

    rows = date_dimension(prices).orderBy("date").collect()

    assert [row.date.day for row in rows] == [1, 2, 3, 4, 5]
    assert [row.is_trading_day for row in rows] == [False, True, False, False, True]
    assert (rows[1].year, rows[1].quarter, rows[1].month) == (2026, 1, 1)
    assert rows[1].day_of_week == "Friday"
    assert [row.previous_trading_day for row in rows] == [
        None,
        None,
        *[date(2026, 1, 2)] * 3,
    ]


def test_trading_day_is_unknown_without_market_price(spark: SparkSession) -> None:
    prices = _prices(
        spark,
        [
            ("SPY", date(2026, 1, 2), 1.0, 0.0, 1.0),
            ("DIS", date(2026, 1, 5), 1.0, 0.0, 1.0),
        ],
    )

    rows = date_dimension(prices).orderBy("date").collect()

    assert [row.is_trading_day for row in rows] == [False, True, False, False, None]


def test_daily_return_handles_split_dividend_and_first_day(
    spark: SparkSession,
) -> None:
    first, second, third = date(2025, 11, 14), date(2025, 11, 17), date(2025, 11, 18)

    returns = _returns(
        spark,
        [
            ("NFLX", first, 1000.0, 0.0, 1.0),
            ("NFLX", second, 101.0, 0.0, 10.0),  # 10-for-1 split
            ("NFLX", third, 100.0, 2.01, 1.0),  # dividend paid
        ],
    )

    assert returns["NFLX", first] is None
    assert returns["NFLX", second] == pytest.approx(0.01)
    assert returns["NFLX", third] == pytest.approx(0.01)


def test_daily_return_is_null_after_a_missing_day(spark: SparkSession) -> None:
    monday, tuesday, wednesday, thursday = (date(2026, 3, d) for d in (2, 3, 4, 5))

    rows = _daily_prices(
        spark,
        [
            ("DIS", monday, 100.0, 0.0, 1.0),
            ("DIS", wednesday, 110.0, 0.0, 1.0),
            ("DIS", thursday, 121.0, 0.0, 1.0),
            ("NFLX", tuesday, 100.0, 0.0, 1.0),  # the market was open
        ],
    )
    disney = rows.where("ticker = 'DIS'").orderBy("date").collect()

    assert [row.follows_missing_day for row in disney] == [False, True, False]
    assert disney[1].daily_return is None
    assert disney[2].daily_return == pytest.approx(0.1)


def test_second_price_for_a_day_is_marked(spark: SparkSession) -> None:
    monday, tuesday = date(2026, 3, 2), date(2026, 3, 3)

    rows = _daily_prices(
        spark,
        [
            ("DIS", monday, 100.0, 0.0, 1.0),
            ("DIS", tuesday, 110.0, 0.0, 1.0),
            ("DIS", tuesday, 110.0, 0.0, 1.0),
        ],
    ).collect()

    # Null fails the pipeline's data check.
    flags = [(row.date, row.follows_missing_day) for row in rows]
    assert sorted(flags, key=str) == [
        (monday, False),
        (tuesday, False),
        (tuesday, None),
    ]


def test_daily_return_never_crosses_securities(spark: SparkSession) -> None:
    returns = _returns(
        spark,
        [
            ("PARAA", date(2025, 8, 6), 23.0, 0.0, 1.0),
            ("SKYD", date(2025, 8, 7), 11.0, 0.0, 1.0),
        ],
    )

    assert returns["SKYD", date(2025, 8, 7)] is None


def test_unknown_ticker_is_kept_without_security(spark: SparkSession) -> None:
    rows = _daily_prices(spark, [("NOPE", date(2026, 1, 2), 1.0, 0.0, 1.0)]).collect()

    assert [row.security_id for row in rows] == [None]


def test_price_outside_the_life_of_a_security_has_no_security(
    spark: SparkSession,
) -> None:
    rows = _daily_prices(
        spark,
        [
            ("SKYD", date(2025, 8, 6), 23.0, 0.0, 1.0),  # before its listing
            ("SKYD", date(2025, 8, 7), 11.0, 0.0, 1.0),
            ("WBD", date(2022, 4, 8), 24.0, 0.0, 1.0),  # traded as DISCA
            ("WBD", date(2026, 10, 5), 30.0, 0.0, 1.0),
            ("WBD", date(2026, 10, 6), 5.0, 0.0, 1.0),  # after its delisting
        ],
    ).collect()

    ids = {(row.ticker, row.date): row.security_id for row in rows}
    assert ids == {
        ("SKYD", date(2025, 8, 6)): None,
        ("SKYD", date(2025, 8, 7)): "skydance_b",
        ("WBD", date(2022, 4, 8)): "warner_bros_discovery",
        ("WBD", date(2026, 10, 5)): "warner_bros_discovery",
        ("WBD", date(2026, 10, 6)): None,
    }


def test_daily_rates_fill_rules(spark: SparkSession) -> None:
    dates = spark.sql(
        "SELECT explode(sequence(DATE'2025-01-30', DATE'2025-02-02')) AS date"
    )
    rates = spark.createDataFrame(
        [
            ("DFF", date(2025, 1, 30), 4.33),
            ("DFF", date(2025, 2, 1), 4.08),
            ("DGS10", date(2025, 1, 31), 4.5),
            ("FEDFUNDS", date(2025, 1, 1), 4.3),
            ("CPIAUCSL", date(2024, 1, 1), 300.0),
            ("CPIAUCSL", date(2025, 1, 1), 309.0),
        ],
        "series_id STRING, date DATE, value DOUBLE",
    )

    rows = daily_rates(dates, rates).orderBy("date").collect()

    # Daily series carry forward, never backward.
    assert [row.fed_funds_daily for row in rows] == [4.33, 4.33, 4.08, 4.08]
    assert [row.treasury_10y for row in rows] == [None, 4.5, 4.5, 4.5]
    # Monthly series stop at the end of their month.
    assert [row.fed_funds_monthly for row in rows] == [4.3, 4.3, None, None]
    assert [row.cpi for row in rows] == [309.0, 309.0, None, None]
    assert rows[0].cpi_yoy == pytest.approx(3.0)
    assert rows[2].cpi_yoy is None


def test_daily_rates_stop_when_a_series_stops(spark: SparkSession) -> None:
    dates = spark.sql(
        "SELECT explode(sequence(DATE'2026-01-01', DATE'2026-01-10')) AS date"
    )
    rates = spark.createDataFrame(
        [("DFF", date(2026, 1, 1), 4.0)], "series_id STRING, date DATE, value DOUBLE"
    )

    rows = daily_rates(dates, rates).orderBy("date").collect()

    # The day itself and seven days after it.
    assert [row.fed_funds_daily for row in rows] == [4.0] * 8 + [None] * 2


def _sensitivity(
    spark: SparkSession, changes: list[float], *, unpublished: int | None = None
) -> list[Row]:
    """Disney rows by date. It moves 3% and SPY 1% per 0.10 points of rate change.

    Each change is one trading day, Monday to Friday. Weekends have no prices or rates.
    ``unpublished`` is the number of a day without a published rate.
    """
    monday = date(2026, 1, 5)
    rate, disney, spy = 4.0, 100.0, 100.0
    days, rates, closes = [], [], []
    previous = monday - timedelta(days=3)
    for number, change in enumerate(changes):
        week, weekday = divmod(number, 5)
        day = monday + timedelta(weeks=week, days=weekday)
        if weekday == 4:
            days += [(day + timedelta(days=n), False, day) for n in (1, 2)]
        rate += change * 0.10
        disney *= 1 + 0.03 * change
        spy *= 1 + 0.01 * change
        days.append((day, True, previous))
        previous = day
        closes += [("DIS", day, disney, 0.0, 1.0), ("SPY", day, spy, 0.0, 1.0)]
        if number != unpublished:
            rates += [("DGS10", day, rate), ("DFF", day, 1.0)]
    dates = spark.createDataFrame(
        days, "date DATE, is_trading_day BOOLEAN, previous_trading_day DATE"
    )
    prices = daily_prices(
        _prices(spark, closes), security_dimension(spark, SECURITIES), dates
    )
    silver_rates = spark.createDataFrame(
        rates, "series_id STRING, date DATE, value DOUBLE"
    )
    rows = rate_sensitivity(dates, silver_rates, prices)
    return rows.where("security_id = 'disney'").orderBy("date").collect()


def test_rate_sensitivity_finds_a_known_slope(spark: SparkSession) -> None:
    rows = _sensitivity(spark, [0.1 * (n % 5 - 2) for n in range(130)])

    last = rows[-1]
    assert last.days_used == SENSITIVITY_DAYS
    assert last.correlation == pytest.approx(1.0)
    assert last.beta == pytest.approx(0.03)
    assert last.beta_minus_spy == pytest.approx(0.02)
    # The first day has no change, so the count is one behind.
    enough = rows[MIN_SENSITIVITY_DAYS]
    too_few = rows[MIN_SENSITIVITY_DAYS - 1]
    assert (enough.days_used, enough.beta) == (
        MIN_SENSITIVITY_DAYS,
        pytest.approx(0.03),
    )
    assert (too_few.days_used, too_few.beta, too_few.correlation) == (
        MIN_SENSITIVITY_DAYS - 1,
        None,
        None,
    )


def test_rate_sensitivity_skips_days_around_a_missing_rate(
    spark: SparkSession,
) -> None:
    rows = _sensitivity(spark, [0.1 * (n % 5 - 2) for n in range(130)], unpublished=70)

    assert rows[-1].days_used == SENSITIVITY_DAYS - 2
    # A carried-over rate would pair two days of rate change with one of returns.
    assert rows[-1].beta == pytest.approx(0.03)
