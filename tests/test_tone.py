from datetime import date, timedelta

import pytest
from pyspark.sql import DataFrame, SparkSession

from de_fomc_media_stocks_databricks.fomc import (
    FOMC_DECISIONS,
    STATEMENTS_WITHOUT_DECISION,
    TARGET_HIGH_BEFORE,
)
from de_fomc_media_stocks_databricks.securities import SECURITIES
from de_fomc_media_stocks_databricks.transforms import (
    clean_documents,
    daily_prices,
    date_dimension,
    event_windows,
    fomc_decision_dimension,
    fomc_sentiment,
    score_sentences,
    security_dimension,
    split_sentences,
)

HAWKISH_TEXT = "Inflation remains elevated. Job gains have been robust."
DOVISH_TEXT = "Inflation has eased. Job gains have slowed."
NAMES = "Jane Doe,2 Economist, Board\n\nJohn Roe, Secretary"
DOCUMENT_SCHEMA = (
    "document_id STRING, document_type STRING, meeting_date DATE, "
    "release_date DATE, text STRING"
)


def _documents(
    spark: SparkSession, rows: list[tuple[str, date, date, str]]
) -> DataFrame:
    """Raw documents from (type, meeting_date, release_date, text)."""
    return spark.createDataFrame(
        [
            (f"{kind}-{meeting}", kind, meeting, released, text)
            for kind, meeting, released, text in rows
        ],
        DOCUMENT_SCHEMA,
    )


def test_score_sentences(spark: SparkSession) -> None:
    cases = [
        (HAWKISH_TEXT, 1.0, "hawkish"),
        (DOVISH_TEXT, -1.0, "dovish"),
        ("INFLATION HAS EASED but inflation remains elevated.", 0.0, "neutral"),
        ("The unemployment rate has risen.", -1.0, "dovish"),
        ("Declining unemployment left little slack.", 1.0, "hawkish"),
        ("The Committee met on Tuesday.", 0.0, "neutral"),
        # The decision itself is not tone.
        ("The Committee decided to raise the target range.", 0.0, "neutral"),
        # Two hawkish matches and one dovish: (2 - 1) / 3 is above 0.2.
        (f"{HAWKISH_TEXT} Inflation has eased.", pytest.approx(1 / 3), "hawkish"),
    ]
    sentences = spark.createDataFrame(
        [(text,) for text, _, _ in cases], "sentence STRING"
    )

    scored = {
        row.sentence: (row.score, row.label)
        for row in score_sentences(sentences).collect()
    }

    assert scored == {text: (score, label) for text, score, label in cases}


def test_clean_and_split_documents(spark: SparkSession) -> None:
    text = (
        "Minutes of the Federal Open Market Committee\n\n"
        "The meeting began at 9:00 a.m.1 Inflation remains elevated.\n\n"
        "Voting for this action: Jerome H. Powell.\n\n"
        f"{NAMES}\n\n"
        '1. The Committee is called the "FOMC." Return to text\n\n'
        "For media inquiries, call 202-452-2955.\n\n"
        'The U.S. economy grew. Mr. Doe said "Prices rose."3 Job gains slowed.\n\n'
        "The Desk runs the account (SOMA).1 Members said \u201cGrowth slowed.\u201d\n\n"
        "ii. Undertake operations as needed."
    )
    raw = _documents(spark, [("minutes", date(2020, 1, 29), date(2020, 2, 19), text)])

    cleaned = clean_documents(raw, [])
    sentences = split_sentences(cleaned).orderBy("sentence_number").collect()

    assert [row.text for row in cleaned.collect()] == [
        (
            "The meeting began at 9:00 a.m. Inflation remains elevated.\n\n"
            'The U.S. economy grew. Mr. Doe said "Prices rose." Job gains slowed.\n\n'
            "The Desk runs the account (SOMA). Members said \u201cGrowth slowed.\u201d\n\n"
            "ii. Undertake operations as needed."
        )
    ]
    assert [(s.sentence_number, s.sentence) for s in sentences] == [
        (1, "The meeting began at 9:00 a.m."),
        (2, "Inflation remains elevated."),
        (3, "The U.S. economy grew."),
        (4, 'Mr. Doe said "Prices rose."'),
        (5, "Job gains slowed."),
        (6, "The Desk runs the account (SOMA)."),
        (7, "Members said \u201cGrowth slowed.\u201d"),
        # A paragraph always ends a sentence; "ii." does not.
        (8, "ii. Undertake operations as needed."),
    ]


def test_sentiment_and_release_windows(spark: SparkSession) -> None:
    days = [
        date(2020, 3, 2) + timedelta(days=n)
        for n in range(90)
        if (date(2020, 3, 2) + timedelta(days=n)).weekday() < 5
    ]
    silver = spark.createDataFrame(
        [("SPY", day, 100 * 1.01**n, 0.0, 1.0) for n, day in enumerate(days)],
        "ticker STRING, date DATE, close DOUBLE, div_cash DOUBLE, split_factor DOUBLE",
    )
    dates = date_dimension(silver)
    decisions = fomc_decision_dimension(
        spark, FOMC_DECISIONS, TARGET_HIGH_BEFORE, dates
    )
    raw = _documents(
        spark,
        [
            # A Sunday: the release day is Monday, March 16.
            (
                "statement",
                date(2020, 3, 15),
                date(2020, 3, 15),
                f"{HAWKISH_TEXT} {DOVISH_TEXT[:20]}",
            ),
            ("statement", date(2020, 3, 23), date(2020, 3, 23), HAWKISH_TEXT),
            ("minutes", date(2020, 3, 15), date(2020, 4, 8), DOVISH_TEXT),
            # A meeting that fomc.py does not have yet.
            ("statement", date(2020, 4, 1), date(2020, 4, 1), "The Committee met."),
            # Only names left after cleaning.
            ("minutes", date(2020, 4, 29), date(2020, 5, 20), NAMES),
        ],
    )
    documents = clean_documents(raw, STATEMENTS_WITHOUT_DECISION)
    sentiment = fomc_sentiment(
        documents, score_sentences(split_sentences(documents)), decisions, dates
    )

    found = {
        row.document_id: (
            row.event_date,
            row.action,
            row.sentences,
            row.hawkish_sentences,
            row.dovish_sentences,
            row.tone,
        )
        for row in sentiment.collect()
    }

    assert found == {
        "statement-2020-03-15": (
            date(2020, 3, 16),
            "cut",
            3,
            2,
            1,
            pytest.approx(1 / 3),
        ),
        "minutes-2020-03-15": (date(2020, 4, 8), "cut", 2, 0, 2, -1.0),
        "statement-2020-04-01": (date(2020, 4, 1), None, 1, 0, 0, 0.0),
        "minutes-2020-04-29": (date(2020, 5, 20), "hold", 0, 0, 0, None),
    }

    # The decision's window, around the release day. Only SPY has prices; it
    # rises 1% a day.
    securities = security_dimension(spark, SECURITIES)
    prices = daily_prices(silver, securities, dates)
    windows = {
        row.document_id: row
        for row in event_windows(
            sentiment, "document_id", "release_day", securities, dates, prices
        )
        .where("security_id = 'spy'")
        .collect()
    }
    five_days = pytest.approx(1.01**5 - 1)
    for document_id in ("statement-2020-03-15", "minutes-2020-03-15"):
        row = windows[document_id]
        assert (row.return_before, row.return_release_day, row.return_after) == (
            five_days,
            pytest.approx(0.01),
            five_days,
        )
        assert row.return_after_minus_spy == pytest.approx(0.0)
        assert (row.days_before, row.days_release_day, row.days_after) == (5, 1, 5)
    assert windows["statement-2020-03-15"].event_date == date(2020, 3, 16)
