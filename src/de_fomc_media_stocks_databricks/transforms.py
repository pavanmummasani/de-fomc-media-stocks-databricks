"""DataFrame transformations used by the pipeline.

Keep functions pure (DataFrame in, DataFrame out, no table reads or writes)
so tests can run them on small in-memory DataFrames.
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .securities import Security

SECURITY_SCHEMA = (
    "security_id STRING, ticker STRING, company STRING, is_benchmark BOOLEAN, "
    "valid_from DATE, valid_to DATE, change_reason STRING"
)
# Trades on every market day, so its prices mark the trading days.
MARKET_TICKER = "SPY"
FRED_SERIES = ("DFF", "DGS10", "FEDFUNDS", "CPIAUCSL")
# Longer than any market closure since 2020 (four days).
MAX_DAYS_CARRIED = 7
MAX_DAYS_CLOSED = 10


def clean_prices(raw: DataFrame, securities: DataFrame) -> DataFrame:
    """Keep the price columns and drop the loader's own columns.

    A security without any prices gets one row with a null ``date``, which
    fails the pipeline's data check. Row checks alone would pass an empty table.
    """
    expected = securities.where("is_current").select("ticker")
    return raw.join(expected, "ticker", "full").select(
        "ticker",
        "date",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "div_cash",
        "split_factor",
    )


def clean_rates(raw: DataFrame) -> DataFrame:
    """Keep published values. FRED sends empty rows for market holidays.

    A series without any values gets one row with a null ``date``, which fails
    the pipeline's data check.
    """
    expected = raw.sparkSession.createDataFrame(
        [(series_id,) for series_id in FRED_SERIES], "series_id STRING"
    )
    return (
        raw.where(F.col("value").isNotNull())
        .join(expected, "series_id", "full")
        .select("series_id", "date", "value")
    )


def security_dimension(spark: SparkSession, rows: Sequence[Security]) -> DataFrame:
    """One row per security and symbol; ``is_current`` marks its latest symbol."""
    latest = Window.partitionBy("security_id").orderBy(F.desc("valid_from"))
    return spark.createDataFrame(list(rows), SECURITY_SCHEMA).withColumn(
        "is_current", F.row_number().over(latest) == 1
    )


def date_dimension(prices: DataFrame) -> DataFrame:
    """One row per calendar day, from January 1 of the first year of prices.

    ``is_trading_day`` is null when other securities have prices but the market
    ticker does not, which fails the pipeline's data check.
    """
    calendar = prices.agg(
        F.trunc(F.min("date"), "year").alias("first"), F.max("date").alias("last")
    ).select(F.explode(F.sequence("first", "last")).alias("date"))
    price_days = prices.groupBy("date").agg(
        F.max(F.col("ticker") == MARKET_TICKER).alias("has_market_price")
    )
    trading_days = price_days.where("has_market_price").select(
        F.col("date").alias("trading_day")
    )
    previous = (
        calendar.join(
            trading_days,
            (F.col("trading_day") < F.col("date"))
            & (F.col("trading_day") >= F.date_sub("date", MAX_DAYS_CLOSED)),
        )
        .groupBy("date")
        .agg(F.max("trading_day").alias("previous_trading_day"))
    )
    return (
        calendar.join(price_days, "date", "left")
        .join(previous, "date", "left")
        .select(
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "EEEE").alias("day_of_week"),
            F.when(F.col("has_market_price"), True)
            .when(F.col("has_market_price").isNull(), False)
            .alias("is_trading_day"),
            "previous_trading_day",
        )
    )


def daily_prices(
    prices: DataFrame, securities: DataFrame, dates: DataFrame
) -> DataFrame:
    """Add the security and its total return since its previous trading day.

    The source files all history under a security's latest symbol, so the join
    uses that one. An unknown ticker, or a price from outside the security's
    life (a symbol reused by another company), gets a null ``security_id``, which
    fails the pipeline's data check instead of dropping rows.

    After a missing day the return is null and ``follows_missing_day`` is true:
    the move since the last price covers more than one trading day.
    """
    first_day = F.min("valid_from").over(Window.partitionBy("security_id"))
    current = (
        securities.withColumn("first_day", first_day)
        .where("is_current")
        .select(
            "ticker",
            F.col("security_id").alias("known_id"),
            "first_day",
            F.col("valid_to").alias("last_day"),
        )
    )
    in_life = (F.col("date") >= F.col("first_day")) & (
        F.col("last_day").isNull() | (F.col("date") <= F.col("last_day"))
    )
    by_day = Window.partitionBy("security_id").orderBy("date")
    follows_missing_day = F.coalesce(
        F.lag("date").over(by_day) < F.col("previous_trading_day"), F.lit(False)
    )
    # Prices are unadjusted: put the split and the dividend back. The data check
    # on silver_prices rejects days that have both.
    total_return = (F.col("close") * F.col("split_factor") + F.col("div_cash")) / F.lag(
        "close"
    ).over(by_day) - 1
    return (
        prices.join(current, "ticker", "left")
        .withColumn("security_id", F.when(in_life, F.col("known_id")))
        .join(dates.select("date", "previous_trading_day"), "date", "left")
        .select(
            "security_id",
            *prices.columns,
            F.when(~follows_missing_day, total_return).alias("daily_return"),
            follows_missing_day.alias("follows_missing_day"),
        )
    )


def daily_rates(dates: DataFrame, rates: DataFrame) -> DataFrame:
    """One row per calendar day with the rates that apply to it.

    Daily series carry their last value over weekends and holidays, but for at
    most ``MAX_DAYS_CARRIED`` days, so a series that stops turns null. Monthly
    series apply to their own month only, so an unpublished month stays null.
    """

    def daily(series_id: str, name: str) -> DataFrame:
        """Each value with the days it applies to: until the next value or limit."""
        next_date = F.lead("date").over(Window.partitionBy("series_id").orderBy("date"))
        values = rates.where(F.col("series_id") == series_id).select(
            F.col("date").alias("from_date"),
            # least() skips nulls, so the newest value gets the limit.
            F.least(next_date, F.date_add("date", MAX_DAYS_CARRIED + 1)).alias(
                "until_date"
            ),
            F.col("value").alias(name),
        )
        applies = (F.col("date") >= F.col("from_date")) & (
            F.col("date") < F.col("until_date")
        )
        return dates.join(values, applies).select("date", name)

    def monthly(series_id: str, name: str) -> DataFrame:
        return rates.where(F.col("series_id") == series_id).select(
            F.col("date").alias("month_start"), F.col("value").alias(name)
        )

    cpi = monthly("CPIAUCSL", "cpi")
    # Joined by month, not lag(12): a missing month must not shift the base.
    year_ago = cpi.select(
        F.add_months("month_start", 12).alias("month_start"),
        F.col("cpi").alias("cpi_year_ago"),
    )
    return (
        dates.select("date", F.trunc("date", "month").alias("month_start"))
        .join(daily("DFF", "fed_funds_daily"), "date", "left")
        .join(daily("DGS10", "treasury_10y"), "date", "left")
        .join(monthly("FEDFUNDS", "fed_funds_monthly"), "month_start", "left")
        .join(cpi, "month_start", "left")
        .join(year_ago, "month_start", "left")
        .select(
            "date",
            "fed_funds_daily",
            "fed_funds_monthly",
            "treasury_10y",
            "cpi",
            ((F.col("cpi") / F.col("cpi_year_ago") - 1) * 100).alias("cpi_yoy"),
        )
    )
