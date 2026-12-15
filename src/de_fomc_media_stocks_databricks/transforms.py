"""DataFrame transformations used by the pipeline.

Keep functions pure (DataFrame in, DataFrame out, no table reads or writes)
so tests can run them on small in-memory DataFrames.
"""

from collections.abc import Sequence
from datetime import date
from functools import reduce
from operator import add

from pyspark.sql import Column, DataFrame, SparkSession, Window, WindowSpec
from pyspark.sql import functions as F

from . import tone
from .fomc import FomcDecision
from .securities import Security

SECURITY_SCHEMA = (
    "security_id STRING, ticker STRING, company STRING, is_benchmark BOOLEAN, "
    "valid_from DATE, valid_to DATE, change_reason STRING"
)
FOMC_SCHEMA = (
    "decision_date DATE, target_low DOUBLE, target_high DOUBLE, is_scheduled BOOLEAN"
)
# Trades on every market day, so its prices mark the trading days.
MARKET_TICKER = "SPY"
FRED_SERIES = ("DFF", "DGS10", "FEDFUNDS", "CPIAUCSL")
# Longer than any market closure since 2020 (four days).
MAX_DAYS_CARRIED = 7
MAX_DAYS_CLOSED = 10
# Trading days on each side of an FOMC decision.
EVENT_WINDOW_DAYS = 5
# Rate sensitivity looks back about six months, and needs most of those days.
SENSITIVITY_DAYS = 120
MIN_SENSITIVITY_DAYS = 100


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

    A series without any values gets one row with a null ``date``. Two rows for
    the same day get a null ``value``. Both fail the pipeline's data checks.
    """
    same_day = Window.partitionBy("series_id", "date")
    expected = raw.sparkSession.createDataFrame(
        [(series_id,) for series_id in FRED_SERIES], "series_id STRING"
    )
    return (
        raw.where(F.col("value").isNotNull())
        .join(expected, "series_id", "full")
        .withColumn("values_that_day", F.count("*").over(same_day))
        .select(
            "series_id",
            "date",
            F.when(F.col("values_that_day") == 1, F.col("value")).alias("value"),
        )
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
    the move since the last price covers more than one trading day. A second price
    for the same day gets a null ``follows_missing_day``, which fails the data check.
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
    last_price_day = F.lag("date").over(by_day)
    follows_missing_day = F.when(
        last_price_day.isNull() | (last_price_day < F.col("date")),
        F.coalesce(last_price_day < F.col("previous_trading_day"), F.lit(False)),
    )
    # Prices are unadjusted: put the split and the dividend back. The data check
    # on stg_tiingo__prices rejects days that have both.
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


def _all_rows_by(column: str) -> WindowSpec:
    """Order the whole table, named as one partition so Spark does not warn."""
    return Window.partitionBy(F.lit(1)).orderBy(column)


def _lifetimes(securities: DataFrame) -> DataFrame:
    """First and last day of each security; renamed ones have several symbols."""
    return securities.groupBy("security_id").agg(
        F.min("valid_from").alias("first_day"),
        F.max(F.coalesce("valid_to", F.lit(date.max))).alias("last_day"),
    )


def _market_returns(prices: DataFrame) -> DataFrame:
    return prices.where(F.col("ticker") == MARKET_TICKER).select(
        "date", F.col("daily_return").alias("market_return")
    )


def _compound(daily_return: Column, days: Column) -> Column:
    """Total of the daily returns, null unless there are ``days`` of them.

    A return over fewer days would look like a full one.
    """
    return F.when(
        F.count(daily_return) == days, F.exp(F.sum(F.log1p(daily_return))) - 1
    )


def _with_event_date(events: DataFrame, day: str, dates: DataFrame) -> DataFrame:
    """Add ``event_date``: the first trading day on or after column ``day``.

    It is null until there are prices for that day.
    """
    trading_days = dates.where("is_trading_day").select(
        F.col("date").alias("trading_day")
    )
    return (
        events.join(trading_days, F.col("trading_day") >= F.col(day), "left")
        .groupBy(*events.columns)
        .agg(F.min("trading_day").alias("event_date"))
    )


def fomc_decision_dimension(
    spark: SparkSession,
    rows: Sequence[FomcDecision],
    target_high_before: float,
    dates: DataFrame,
) -> DataFrame:
    """One row per decision, with its rate change and first trading day.

    ``target_high_before`` is the upper end of the range before the first row.
    ``event_date`` is the first trading day on or after the decision. It is null
    until there are prices for that day; the pipeline rejects one that is late.
    """
    previous_high = F.lag("target_high", 1, target_high_before).over(
        _all_rows_by("decision_date")
    )
    change = F.round((F.col("target_high") - previous_high) * 100).cast("int")
    decisions = spark.createDataFrame(list(rows), FOMC_SCHEMA).withColumn(
        "rate_change_bps", change
    )
    return _with_event_date(decisions, "decision_date", dates).select(
        "decision_date",
        "event_date",
        "is_scheduled",
        "target_low",
        "target_high",
        "rate_change_bps",
        F.when(F.col("rate_change_bps") > 0, "raise")
        .when(F.col("rate_change_bps") < 0, "cut")
        .otherwise("hold")
        .alias("action"),
    )


def event_windows(
    events: DataFrame,
    key: str,
    day: str,
    securities: DataFrame,
    dates: DataFrame,
    prices: DataFrame,
) -> DataFrame:
    """Returns before, on and after each event, for securities listed that day.

    ``events`` has one row per ``key``, with its first trading day in
    ``event_date``. ``day`` names the event day in the columns, as in
    ``return_decision_day``. ``prices`` is the output of ``daily_prices``. Each
    part compounds the daily returns of its trading days. If any of them is
    missing, the part is null.
    """
    trading_days = dates.where("is_trading_day").select(
        "date", F.row_number().over(_all_rows_by("date")).alias("day_number")
    )
    starts = events.join(trading_days, F.col("event_date") == F.col("date")).select(
        key, "event_date", F.col("day_number").alias("event_number")
    )
    window_days = starts.join(
        trading_days,
        F.abs(F.col("day_number") - F.col("event_number")) <= EVENT_WINDOW_DAYS,
    ).select(
        key,
        "event_date",
        "date",
        (F.col("day_number") - F.col("event_number")).alias("offset"),
    )

    def in_part(column: str, first: int, last: int) -> Column:
        return F.when(F.col("offset").between(first, last), F.col(column))

    def part(column: str, first: int, last: int) -> Column:
        """Compound return from offset ``first`` to ``last``, null if incomplete."""
        return _compound(in_part(column, first, last), F.lit(last - first + 1))

    parts = {
        "before": (-EVENT_WINDOW_DAYS, -1),
        day: (0, 0),
        "after": (1, EVENT_WINDOW_DAYS),
    }
    return (
        window_days.join(
            _lifetimes(securities),
            F.col("event_date").between(F.col("first_day"), F.col("last_day")),
        )
        .join(
            prices.select("security_id", "date", "daily_return"),
            ["security_id", "date"],
            "left",
        )
        .join(_market_returns(prices), "date", "left")
        .groupBy("security_id", key, "event_date")
        .agg(
            *[
                part("daily_return", *span).alias(f"return_{n}")
                for n, span in parts.items()
            ],
            *[
                (part("daily_return", *span) - part("market_return", *span)).alias(
                    f"return_{n}_minus_spy"
                )
                for n, span in parts.items()
            ],
            *[
                F.count(in_part("daily_return", *span)).alias(f"days_{n}")
                for n, span in parts.items()
            ],
        )
    )


def clean_documents(raw: DataFrame, left_out: Sequence[date]) -> DataFrame:
    """Keep the paragraphs of running text, without footnote marks.

    Drops names and titles (attendance lists), headings on their own line,
    footnotes, votes and the press office line. ``left_out`` are meetings of
    statements without a rate decision; those statements are dropped.
    """
    without_decision = (F.col("document_type") == "statement") & F.col(
        "meeting_date"
    ).isin(list(left_out))
    paragraphs = F.split(
        F.regexp_replace("text", tone.FOOTNOTE_MARK, ""), tone.PARAGRAPH_BREAK
    )
    kept = F.filter(
        paragraphs,
        lambda p: p.rlike(tone.SENTENCE_PARAGRAPH) & ~p.rlike(tone.BOILERPLATE),
    )
    return raw.where(~without_decision).select(
        "document_id",
        "document_type",
        "meeting_date",
        "release_date",
        F.array_join(kept, tone.PARAGRAPH_BREAK).alias("text"),
    )


def split_sentences(documents: DataFrame) -> DataFrame:
    """One row per sentence, numbered from 1 within its document."""
    sentences = F.filter(F.split("text", tone.SENTENCE_BREAK), lambda s: s != "")
    return documents.select("document_id", F.posexplode(sentences)).select(
        "document_id",
        (F.col("pos") + 1).alias("sentence_number"),
        F.col("col").alias("sentence"),
    )


def _matches(text: Column, patterns: tuple[str, ...]) -> Column:
    counts = [F.regexp_count(text, F.lit(rf"(?iU)\b{p}\b")) for p in patterns]
    return reduce(add, counts)


def score_sentences(sentences: DataFrame) -> DataFrame:
    """Add the hawkish and dovish matches, a score from -1 to 1, and its label."""
    matches = sentences.withColumns(
        {
            "hawkish_matches": _matches(F.col("sentence"), tone.HAWKISH),
            "dovish_matches": _matches(F.col("sentence"), tone.DOVISH),
        }
    )
    scored = matches.withColumn(
        "score",
        (F.col("hawkish_matches") - F.col("dovish_matches"))
        / F.greatest(F.col("hawkish_matches") + F.col("dovish_matches"), F.lit(1)),
    )
    return scored.withColumn(
        "label",
        F.when(F.abs("score") < tone.NEUTRAL_BELOW, "neutral")
        .when(F.col("score") > 0, "hawkish")
        .otherwise("dovish"),
    )


def fomc_sentiment(
    documents: DataFrame,
    sentences: DataFrame,
    decisions: DataFrame,
    dates: DataFrame,
) -> DataFrame:
    """Tone of each statement and minutes, with its decision and first trading day.

    ``tone`` is (hawkish - dovish sentences) / all sentences, from -1 to 1, as in
    Shah et al. 2023. ``action`` is null for a meeting missing from the decisions.
    """
    counts = sentences.groupBy("document_id").agg(
        F.count("*").alias("sentences"),
        F.count_if(F.col("label") == "hawkish").alias("hawkish_sentences"),
        F.count_if(F.col("label") == "dovish").alias("dovish_sentences"),
    )
    with_counts = (
        documents.drop("text")
        .join(counts, "document_id", "left")
        .fillna(0, ["sentences", "hawkish_sentences", "dovish_sentences"])
    )
    rates = decisions.select(
        F.col("decision_date").alias("meeting_date"), "action", "rate_change_bps"
    )
    return (
        _with_event_date(with_counts, "release_date", dates)
        .join(rates, "meeting_date", "left")
        .select(
            "document_id",
            "document_type",
            "meeting_date",
            "release_date",
            "event_date",
            "action",
            "rate_change_bps",
            "sentences",
            "hawkish_sentences",
            "dovish_sentences",
            F.when(
                F.col("sentences") > 0,
                (F.col("hawkish_sentences") - F.col("dovish_sentences"))
                / F.col("sentences"),
            ).alias("tone"),
        )
    )


def rate_regime_returns(
    decisions: DataFrame, securities: DataFrame, dates: DataFrame, prices: DataFrame
) -> DataFrame:
    """Returns per security in each phase of raising, holding or cutting rates.

    A phase is a run of decisions with the same action. It starts on the trading
    day after its first decision and ends on the day of the decision that starts
    the next phase. Days before the first decision belong to no phase.

    A security only counts the days after its listing day, which has no return.
    If the return of any other day is missing, the phase's returns are null.
    """
    by_decision = _all_rows_by("event_date")
    is_new_phase = F.coalesce(
        F.col("action") != F.lag("action").over(by_decision), F.lit(True)
    )
    phases = (
        # The newest decision can have no prices yet.
        decisions.where("event_date IS NOT NULL")
        .withColumn("is_new_phase", is_new_phase)
        .withColumn(
            "phase_number", F.sum(F.col("is_new_phase").cast("int")).over(by_decision)
        )
        .groupBy("phase_number", F.col("action").alias("regime"))
        .agg(F.min("event_date").alias("starts_after"))
        .withColumn(
            "ends_on",
            F.coalesce(
                F.lead("starts_after").over(_all_rows_by("phase_number")),
                F.lit(date.max),
            ),
        )
    )
    total_return = _compound(F.col("daily_return"), F.count("*"))
    return (
        dates.where("is_trading_day")
        .select("date")
        .join(
            phases,
            (F.col("date") > F.col("starts_after"))
            & (F.col("date") <= F.col("ends_on")),
        )
        .join(
            _lifetimes(securities),
            (F.col("date") > F.col("first_day")) & (F.col("date") <= F.col("last_day")),
        )
        .join(
            prices.select("security_id", "date", "daily_return"),
            ["security_id", "date"],
            "left",
        )
        .join(_market_returns(prices), "date", "left")
        .groupBy("security_id", "phase_number", "regime")
        .agg(
            F.min("date").alias("first_date"),
            F.max("date").alias("last_date"),
            F.count("*").alias("trading_days"),
            total_return.alias("total_return"),
            F.when(total_return.isNotNull(), F.avg("daily_return")).alias(
                "average_daily_return"
            ),
            (total_return - _compound(F.col("market_return"), F.count("*"))).alias(
                "total_return_minus_spy"
            ),
        )
    )


def rate_sensitivity(
    dates: DataFrame, rates: DataFrame, prices: DataFrame
) -> DataFrame:
    """How each security moved with the 10-year Treasury rate, per trading day.

    Every row looks back over the security's last ``SENSITIVITY_DAYS`` days.
    ``beta`` is the slope of a simple regression: the average return on a day
    when the rate rises by 0.10 percentage points.

    ``rates`` holds published values only. On some days stocks trade but the rate
    is not published; that day and the next have no one-day change and are left
    out. With fewer than ``MIN_SENSITIVITY_DAYS`` days the results are null.
    """
    published = rates.where(F.col("series_id") == "DGS10").select("date", "value")
    change = F.col("value") - F.lag("value").over(_all_rows_by("date"))
    rate_changes = (
        dates.where("is_trading_day")
        .select("date")
        .join(published, "date", "left")
        .select("date", (change / 0.10).alias("rate_change"))
    )
    look_back = (
        Window.partitionBy("security_id")
        .orderBy("date")
        .rowsBetween(1 - SENSITIVITY_DAYS, Window.currentRow)
    )
    days_used = F.count(F.col("daily_return") * F.col("rate_change")).over(look_back)
    minus_spy = F.col("daily_return") - F.col("market_return")

    def if_enough(value: Column) -> Column:
        return F.when(F.col("days_used") >= MIN_SENSITIVITY_DAYS, value.over(look_back))

    return (
        prices.select("security_id", "date", "daily_return")
        .join(rate_changes, "date", "left")
        .join(_market_returns(prices), "date", "left")
        .withColumn("days_used", days_used)
        .select(
            "security_id",
            "date",
            "days_used",
            if_enough(F.corr("daily_return", "rate_change")).alias("correlation"),
            if_enough(F.regr_slope("daily_return", "rate_change")).alias("beta"),
            if_enough(F.regr_slope(minus_spy, "rate_change")).alias("beta_minus_spy"),
        )
    )
