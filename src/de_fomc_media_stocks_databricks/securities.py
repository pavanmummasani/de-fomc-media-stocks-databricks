"""Reference data: the securities in this project and the symbols they used.

One row per security and symbol (slowly changing dimension, type 2). A rename
adds a row under the same ``security_id``. A different share class or a new
company gets its own ``security_id``, so returns never cross between them.

``valid_from`` of the first row is the start of the price history
(2020-01-01) when the symbol is older than that. ``valid_to`` is the last day
the symbol was in use; it is None while the symbol still trades.
"""

from datetime import date
from typing import NamedTuple


class Security(NamedTuple):
    """One symbol period of one security."""

    security_id: str
    ticker: str
    company: str
    is_benchmark: bool
    valid_from: date
    valid_to: date | None = None
    # Why this row starts (rename, listing) or, for a delisted one, ends.
    change_reason: str | None = None


HISTORY_START = date(2020, 1, 1)

SECURITIES = (
    Security("disney", "DIS", "The Walt Disney Company", False, HISTORY_START),
    Security("netflix", "NFLX", "Netflix, Inc.", False, HISTORY_START),
    Security("comcast_a", "CMCSA", "Comcast Corporation", False, HISTORY_START),
    Security(
        "roku_a",
        "ROKU",
        "Roku, Inc.",
        False,
        HISTORY_START,
        date(2026, 11, 6),
        "Delisted: bought by Fox for cash and FOXA shares",
    ),
    Security("spotify", "SPOT", "Spotify Technology S.A.", False, HISTORY_START),
    Security("fox_a", "FOXA", "Fox Corporation", False, HISTORY_START),
    Security(
        "paramount_a",
        "VIACA",
        "ViacomCBS Inc.",
        False,
        HISTORY_START,
        date(2022, 2, 16),
    ),
    Security(
        "paramount_a",
        "PARAA",
        "Paramount Global",
        False,
        date(2022, 2, 17),
        date(2025, 8, 6),
        "Renamed from ViacomCBS; delisted in the Skydance merger",
    ),
    Security(
        "skydance_b",
        "PSKY",
        "Paramount Skydance Corporation",
        False,
        date(2025, 8, 7),
        date(2026, 10, 5),
        "Listed after the Skydance and Paramount Global merger",
    ),
    Security(
        "skydance_b",
        "SKYD",
        "Skydance Corporation",
        False,
        date(2026, 10, 6),
        change_reason="Renamed from Paramount Skydance; moved to NYSE",
    ),
    Security(
        "warner_bros_discovery",
        "DISCA",
        "Discovery, Inc.",
        False,
        HISTORY_START,
        date(2022, 4, 10),
    ),
    Security(
        "warner_bros_discovery",
        "WBD",
        "Warner Bros. Discovery, Inc.",
        False,
        date(2022, 4, 11),
        date(2026, 10, 5),
        "Renamed after the WarnerMedia merger; delisted when bought for cash",
    ),
    Security(
        "versant",
        "VSNT",
        "Versant Media Group, Inc.",
        False,
        date(2026, 1, 5),
        change_reason="Spun off from Comcast",
    ),
    Security("spy", "SPY", "SPDR S&P 500 ETF", True, HISTORY_START),
    Security(
        "xlc", "XLC", "Communication Services Select Sector ETF", True, HISTORY_START
    ),
)
