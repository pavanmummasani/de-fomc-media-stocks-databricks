"""Gold tables: dimensions and facts for reports."""

import pyspark.pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from de_fomc_media_stocks_databricks.fomc import (
    FOMC_DECISIONS,
    NEXT_DECISION_DATE,
    TARGET_HIGH_BEFORE,
)
from de_fomc_media_stocks_databricks.securities import HISTORY_START, SECURITIES
from de_fomc_media_stocks_databricks.transforms import (
    EVENT_WINDOW_DAYS,
    MIN_SENSITIVITY_DAYS,
    SENSITIVITY_DAYS,
    daily_prices,
    daily_rates,
    date_dimension,
    fomc_decision_dimension,
    fomc_event_windows,
    rate_regime_returns,
    rate_sensitivity,
    security_dimension,
)


def _table(name: str) -> DataFrame:
    """Read a gold table; gold is the pipeline's default schema."""
    return SparkSession.active().read.table(name)


def _silver(name: str) -> DataFrame:
    schema = SparkSession.active().conf.get("fomc.silver_schema")
    return _table(f"{schema}.{name}")


@dp.materialized_view(
    comment="Securities and the symbols they used, one row per security and symbol. "
    "Join facts on security_id AND is_current, or rows are counted twice."
)
def dim_security() -> DataFrame:
    return security_dimension(SparkSession.active(), SECURITIES)


@dp.materialized_view(
    comment="Calendar days, with a flag for US trading days and the trading day before."
)
@dp.expect_or_fail("market_has_price_when_others_do", "is_trading_day IS NOT NULL")
# Warns after each FOMC meeting until fomc.py has the new decision.
@dp.expect("fomc_decisions_are_current", f"date < DATE'{NEXT_DECISION_DATE}'")
def dim_date() -> DataFrame:
    return date_dimension(_silver("stg_tiingo__prices"))


@dp.materialized_view(
    comment="Prices and total daily return, one row per security and trading day. "
    "ticker is the security's latest symbol; dim_security has the earlier ones. "
    "daily_return is null on a security's first day and when follows_missing_day."
)
@dp.expect_or_fail("security_is_known", "security_id IS NOT NULL")
@dp.expect_or_fail("one_price_per_day", "follows_missing_day IS NOT NULL")
@dp.expect("no_missing_day", "NOT follows_missing_day")
def fct_daily_price() -> DataFrame:
    return daily_prices(
        _silver("stg_tiingo__prices"), _table("dim_security"), _table("dim_date")
    )


@dp.materialized_view(
    comment="Interest rates and inflation, one row per calendar day. Monthly values "
    "are stored under their own month, before they were published."
)
# The first day is a holiday with no earlier value to carry.
@dp.expect(
    "daily_rates_are_current",
    f"date = DATE'{HISTORY_START}' "
    "OR (fed_funds_daily IS NOT NULL AND treasury_10y IS NOT NULL)",
)
def fct_daily_rates() -> DataFrame:
    return daily_rates(_table("dim_date"), _silver("stg_fred__rates"))


@dp.materialized_view(
    comment="FOMC rate decisions, one row per decision, including holds. event_date "
    "is the first trading day on or after decision_date, null until it has prices."
)
# Same day, or Monday after a weekend. Anything later means missing prices.
@dp.expect_or_fail(
    "event_date_is_next_weekday",
    "event_date IS NULL OR datediff(event_date, decision_date) = "
    "CASE dayofweek(decision_date) WHEN 1 THEN 1 WHEN 7 THEN 2 ELSE 0 END",
)
def dim_fomc_decision() -> DataFrame:
    return fomc_decision_dimension(
        SparkSession.active(), FOMC_DECISIONS, TARGET_HIGH_BEFORE, _table("dim_date")
    )


@dp.materialized_view(
    comment="Total returns around each FOMC decision, one row per security and "
    f"decision: the {EVENT_WINDOW_DAYS} trading days before, the decision day, and "
    f"the {EVENT_WINDOW_DAYS} after. A return is null when any of its days is missing."
)
@dp.expect("decision_day_has_return", "return_decision_day IS NOT NULL")
def fct_fomc_event_window() -> DataFrame:
    return fomc_event_windows(
        _table("dim_fomc_decision"),
        _table("dim_security"),
        _table("dim_date"),
        _table("fct_daily_price"),
    )


@dp.materialized_view(
    comment="Total returns while the Fed was raising, holding or cutting rates, one "
    "row per security and phase. A phase is a run of decisions with the same "
    "action, and starts on the trading day after the first one. first_date, "
    "last_date and trading_days are the security's own days in the phase."
)
@dp.expect("no_missing_day_in_phase", "total_return IS NOT NULL")
def fct_returns_by_rate_regime() -> DataFrame:
    return rate_regime_returns(
        _table("dim_fomc_decision"),
        _table("dim_security"),
        _table("dim_date"),
        _table("fct_daily_price"),
    )


@dp.materialized_view(
    comment="How each security moved with the 10-year Treasury rate, one row per "
    f"security and trading day, looking back {SENSITIVITY_DAYS} trading days. beta is "
    "the average return (0.01 is 1%) on a day when the rate rises 0.10 percentage "
    f"points. Null with fewer than {MIN_SENSITIVITY_DAYS} usable days."
)
def fct_rate_sensitivity() -> DataFrame:
    return rate_sensitivity(
        _table("dim_date"), _silver("stg_fred__rates"), _table("fct_daily_price")
    )
