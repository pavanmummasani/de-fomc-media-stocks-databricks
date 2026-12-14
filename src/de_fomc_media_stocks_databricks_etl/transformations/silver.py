"""Silver tables: raw data with the loader's columns and empty rows removed."""

import pyspark.pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from de_fomc_media_stocks_databricks.securities import SECURITIES
from de_fomc_media_stocks_databricks.transforms import (
    clean_prices,
    clean_rates,
    security_dimension,
)


def _setting(key: str) -> str:
    """Read a value from the pipeline configuration."""
    # str() is for mypy: get() without a default raises when the key is missing.
    return str(SparkSession.active().conf.get(key))


def _raw(setting: str) -> DataFrame:
    """Read the raw table named in the pipeline configuration."""
    return SparkSession.active().read.table(_setting(setting))


# Full names, because the pipeline's default schema is gold.
SILVER = _setting("fomc.silver_schema")


@dp.materialized_view(
    name=f"{SILVER}.stg_tiingo__prices",
    comment="Daily prices as traded (unadjusted), one row per ticker and day.",
)
@dp.expect_all_or_fail(
    {
        "has_ticker": "ticker IS NOT NULL",
        "every_security_has_prices": "date IS NOT NULL",
        "close_is_positive": "close IS NOT NULL AND close > 0",
        "has_split_and_dividend": (
            "split_factor IS NOT NULL AND split_factor > 0 "
            "AND div_cash IS NOT NULL AND div_cash >= 0"
        ),
        # Not known if Tiingo states such a dividend per old or per new share.
        "no_split_and_dividend_together": "split_factor = 1 OR div_cash = 0",
    }
)
@dp.expect("high_not_below_low", "high >= low")
def stg_tiingo__prices() -> DataFrame:
    securities = security_dimension(SparkSession.active(), SECURITIES)
    return clean_prices(_raw("fomc.raw_prices"), securities)


@dp.materialized_view(
    name=f"{SILVER}.stg_fred__rates",
    comment="Published FRED values, one row per series and day.",
)
@dp.expect_all_or_fail(
    {
        "has_series_id": "series_id IS NOT NULL",
        "every_series_has_values": "date IS NOT NULL",
        "one_value_per_day": "date IS NULL OR value IS NOT NULL",
    }
)
def stg_fred__rates() -> DataFrame:
    return clean_rates(_raw("fomc.raw_rates"))
