"""Measure the word rules on sentences that researchers labelled by hand.

Shah et al. 2023, "Trillion Dollar Words" (CC BY-NC 4.0). The data is downloaded
for each run and never stored in this repo. Run with `uv run poe test-integration`.
"""

import csv
import io
import urllib.request
from collections.abc import Sequence

import pytest
from pyspark.sql import SparkSession

from de_fomc_media_stocks_databricks.transforms import score_sentences

# A fixed version, so the result can be repeated.
TEST_SENTENCES_URL = (
    "https://huggingface.co/datasets/gtfintechlab/fomc_communication/resolve/"
    "6b0283f55f0005a6d38d49f271d795c21fccc1a3/test.csv"
)
LABEL_CODES = {"0": "dovish", "1": "hawkish", "2": "neutral"}


def macro_f1(pairs: Sequence[tuple[str, str]]) -> float:
    """Average F1 of the three labels, from (expected, given) pairs.

    Half the sentences are neutral, so plain accuracy rewards always answering
    neutral. Here each label counts the same.
    """
    total = 0.0
    for label in LABEL_CODES.values():
        correct = sum(expected == given == label for expected, given in pairs)
        seen = sum((expected == label) + (given == label) for expected, given in pairs)
        total += 2 * correct / (seen or 1)
    return total / len(LABEL_CODES)


def test_macro_f1() -> None:
    pairs = [("hawkish", "hawkish"), ("dovish", "neutral"), ("neutral", "neutral")]
    # hawkish 1, dovish 0, neutral 2/3.
    assert macro_f1(pairs) == pytest.approx(5 / 9)


@pytest.mark.integration
def test_rules_on_labelled_sentences(spark: SparkSession) -> None:
    with urllib.request.urlopen(TEST_SENTENCES_URL, timeout=60) as response:
        body = response.read().decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(body, newline="")))
    sentences = spark.createDataFrame(
        [(n, row["sentence"]) for n, row in enumerate(rows)], "id INT, sentence STRING"
    )

    given = {row.id: row.label for row in score_sentences(sentences).collect()}

    pairs = [(LABEL_CODES[row["label"]], given[n]) for n, row in enumerate(rows)]
    right = sum(expected == label for expected, label in pairs)
    assert (len(pairs), right) == (496, 305)
    assert macro_f1(pairs) == pytest.approx(0.585, abs=0.001)
    always_neutral = [(expected, "neutral") for expected, _ in pairs]
    assert macro_f1(always_neutral) == pytest.approx(0.22, abs=0.01)
