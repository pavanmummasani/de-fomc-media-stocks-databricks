from collections import defaultdict
from datetime import timedelta
from itertools import pairwise

from de_fomc_media_stocks_databricks.securities import SECURITIES, Security


def _by_security() -> dict[str, list[Security]]:
    periods = defaultdict(list)
    for row in sorted(SECURITIES, key=lambda s: s.valid_from):
        periods[row.security_id].append(row)
    return periods


def test_each_symbol_belongs_to_one_security() -> None:
    tickers = [s.ticker for s in SECURITIES]
    assert len(tickers) == len(set(tickers))


def test_symbol_periods_follow_each_other_without_gap() -> None:
    for periods in _by_security().values():
        for before, after in pairwise(periods):
            assert before.valid_to is not None
            assert after.valid_from == before.valid_to + timedelta(days=1)


def test_paramount_and_skydance_are_different_securities() -> None:
    ids = {s.ticker: s.security_id for s in SECURITIES}
    assert ids["VIACA"] == ids["PARAA"]
    assert ids["PSKY"] == ids["SKYD"]
    assert ids["PARAA"] != ids["SKYD"]
