"""Silver tables: raw data cleaned, and FOMC texts split into scored sentences."""

import pyspark.pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from de_fomc_media_stocks_databricks.fomc import STATEMENTS_WITHOUT_DECISION
from de_fomc_media_stocks_databricks.securities import SECURITIES
from de_fomc_media_stocks_databricks.transforms import (
    clean_documents,
    clean_prices,
    clean_rates,
    score_sentences,
    security_dimension,
    split_sentences,
)


def _setting(key: str) -> str:
    """Read a value from the pipeline configuration."""
    # str() is for mypy: get() without a default raises when the key is missing.
    return str(SparkSession.active().conf.get(key))


def _raw(setting: str) -> DataFrame:
    """Read the raw table named in the pipeline configuration."""
    return SparkSession.active().read.table(_setting(setting))


WITHOUT_DECISION = ", ".join(str(day) for day in STATEMENTS_WITHOUT_DECISION)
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


@dp.materialized_view(
    name=f"{SILVER}.stg_fomc__documents",
    comment="FOMC statements and minutes, one row per document. text keeps the "
    "paragraphs of running text, without lists of names, votes or footnotes. "
    f"Leaves out statements without a rate decision: {WITHOUT_DECISION}.",
)
@dp.expect_all_or_fail(
    {
        "has_document_id": "document_id IS NOT NULL",
        "known_document_type": "document_type IN ('statement', 'minutes')",
        "released_after_meeting": "release_date >= meeting_date",
    }
)
# An empty text means the Fed's page layout changed; Dagster checks it first.
@dp.expect("has_text", "text <> ''")
def stg_fomc__documents() -> DataFrame:
    return clean_documents(_raw("fomc.raw_documents"), STATEMENTS_WITHOUT_DECISION)


@dp.materialized_view(
    name=f"{SILVER}.int_fomc__sentences",
    comment="Sentences of FOMC statements and minutes, with the matches of the "
    "word rules, a score from -1 (dovish) to 1 (hawkish) and its label.",
)
def int_fomc__sentences() -> DataFrame:
    documents = SparkSession.active().read.table(f"{SILVER}.stg_fomc__documents")
    return score_sentences(split_sentences(documents))
