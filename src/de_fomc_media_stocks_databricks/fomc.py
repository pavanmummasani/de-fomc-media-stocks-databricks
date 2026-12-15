"""Reference data: FOMC interest rate decisions since January 2020.

One row per decision on the federal funds target range, including decisions
to hold it. Dates and ranges come from federalreserve.gov (read 2026-12-13):

- https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm
- https://www.federalreserve.gov/monetarypolicy/fomchistorical2020.htm
- https://www.federalreserve.gov/monetarypolicy/openmarket.htm

``decision_date`` is the day the statement came out: the last day of the
meeting. The openmarket page lists each change one day later.

The statement of March 23, 2020 is left out: it was about asset purchases and
kept the range set on March 15. See docs/decisions/0004-fomc-event-window.md.

The pipeline assumes that a statement on a trading day came out before the
market closed; scheduled ones normally come out at 2 p.m. Eastern time. One
after the close would need the next trading day as its event day, which the
pipeline does not support.

After each meeting, add its row and move ``NEXT_DECISION_DATE``. The pipeline
warns when prices reach that date.
"""

from datetime import date
from typing import NamedTuple


class FomcDecision(NamedTuple):
    """One decision and the target range it set, in percent."""

    decision_date: date
    target_low: float
    target_high: float
    is_scheduled: bool = True


# Upper end of the range before the first decision below (set October 2019).
TARGET_HIGH_BEFORE = 1.75
NEXT_DECISION_DATE = date(2027, 1, 27)
# Statements without a rate decision, left out of the tone table too.
STATEMENTS_WITHOUT_DECISION = (date(2020, 3, 23),)

FOMC_DECISIONS = (
    FomcDecision(date(2020, 1, 29), 1.50, 1.75),
    FomcDecision(date(2020, 3, 3), 1.00, 1.25, is_scheduled=False),
    # A Sunday. It replaced the meeting planned for March 17-18.
    FomcDecision(date(2020, 3, 15), 0.00, 0.25, is_scheduled=False),
    FomcDecision(date(2020, 4, 29), 0.00, 0.25),
    FomcDecision(date(2020, 6, 10), 0.00, 0.25),
    FomcDecision(date(2020, 7, 29), 0.00, 0.25),
    FomcDecision(date(2020, 9, 16), 0.00, 0.25),
    FomcDecision(date(2020, 11, 5), 0.00, 0.25),
    FomcDecision(date(2020, 12, 16), 0.00, 0.25),
    FomcDecision(date(2021, 1, 27), 0.00, 0.25),
    FomcDecision(date(2021, 3, 17), 0.00, 0.25),
    FomcDecision(date(2021, 4, 28), 0.00, 0.25),
    FomcDecision(date(2021, 6, 16), 0.00, 0.25),
    FomcDecision(date(2021, 7, 28), 0.00, 0.25),
    FomcDecision(date(2021, 9, 22), 0.00, 0.25),
    FomcDecision(date(2021, 11, 3), 0.00, 0.25),
    FomcDecision(date(2021, 12, 15), 0.00, 0.25),
    FomcDecision(date(2022, 1, 26), 0.00, 0.25),
    FomcDecision(date(2022, 3, 16), 0.25, 0.50),
    FomcDecision(date(2022, 5, 4), 0.75, 1.00),
    FomcDecision(date(2022, 6, 15), 1.50, 1.75),
    FomcDecision(date(2022, 7, 27), 2.25, 2.50),
    FomcDecision(date(2022, 9, 21), 3.00, 3.25),
    FomcDecision(date(2022, 11, 2), 3.75, 4.00),
    FomcDecision(date(2022, 12, 14), 4.25, 4.50),
    FomcDecision(date(2023, 2, 1), 4.50, 4.75),
    FomcDecision(date(2023, 3, 22), 4.75, 5.00),
    FomcDecision(date(2023, 5, 3), 5.00, 5.25),
    FomcDecision(date(2023, 6, 14), 5.00, 5.25),
    FomcDecision(date(2023, 7, 26), 5.25, 5.50),
    FomcDecision(date(2023, 9, 20), 5.25, 5.50),
    FomcDecision(date(2023, 11, 1), 5.25, 5.50),
    FomcDecision(date(2023, 12, 13), 5.25, 5.50),
    FomcDecision(date(2024, 1, 31), 5.25, 5.50),
    FomcDecision(date(2024, 3, 20), 5.25, 5.50),
    FomcDecision(date(2024, 5, 1), 5.25, 5.50),
    FomcDecision(date(2024, 6, 12), 5.25, 5.50),
    FomcDecision(date(2024, 7, 31), 5.25, 5.50),
    FomcDecision(date(2024, 9, 18), 4.75, 5.00),
    FomcDecision(date(2024, 11, 7), 4.50, 4.75),
    FomcDecision(date(2024, 12, 18), 4.25, 4.50),
    FomcDecision(date(2025, 1, 29), 4.25, 4.50),
    FomcDecision(date(2025, 3, 19), 4.25, 4.50),
    FomcDecision(date(2025, 5, 7), 4.25, 4.50),
    FomcDecision(date(2025, 6, 18), 4.25, 4.50),
    FomcDecision(date(2025, 7, 30), 4.25, 4.50),
    FomcDecision(date(2025, 9, 17), 4.00, 4.25),
    FomcDecision(date(2025, 10, 29), 3.75, 4.00),
    FomcDecision(date(2025, 12, 10), 3.50, 3.75),
    FomcDecision(date(2026, 1, 28), 3.50, 3.75),
    FomcDecision(date(2026, 3, 18), 3.50, 3.75),
    FomcDecision(date(2026, 4, 29), 3.50, 3.75),
    FomcDecision(date(2026, 6, 17), 3.50, 3.75),
    FomcDecision(date(2026, 7, 29), 3.50, 3.75),
    FomcDecision(date(2026, 9, 16), 3.75, 4.00),
    FomcDecision(date(2026, 10, 28), 3.75, 4.00),
    FomcDecision(date(2026, 12, 9), 4.00, 4.25),
)
