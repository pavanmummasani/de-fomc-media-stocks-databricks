"""Gold tables: dimensions and daily facts for reports."""

import pyspark.pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from de_fomc_media_stocks_databricks.securities import HISTORY_START, SECURITIES
from de_fomc_media_stocks_databricks.transforms import (
    daily_prices,
    daily_rates,
    date_dimension,
    security_dimension,
)


def _table(name: str) -> DataFrame:
    return SparkSession.active().read.table(name)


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
def dim_date() -> DataFrame:
    return date_dimension(_table("silver_prices"))


@dp.materialized_view(
    comment="Prices and total daily return, one row per security and trading day. "
    "ticker is the security's latest symbol; dim_security has the earlier ones. "
    "daily_return is null on a security's first day and when follows_missing_day."
)
@dp.expect_or_fail("security_is_known", "security_id IS NOT NULL")
@dp.expect("no_missing_day", "NOT follows_missing_day")
def fct_daily_price() -> DataFrame:
    return daily_prices(
        _table("silver_prices"), _table("dim_security"), _table("dim_date")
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
    return daily_rates(_table("dim_date"), _table("silver_rates"))
