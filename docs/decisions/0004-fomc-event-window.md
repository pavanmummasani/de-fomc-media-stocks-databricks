# 0004: Event window around FOMC decisions

**Status:** Accepted

**Context:** Prices can move before a decision (expectations), on the day, and
after it. A return over a fixed number of days is only comparable if no day is
missing. Some decisions fall outside market hours, and some securities were
listed or delisted between 2020 and today.

**Decision:**

- The window has three separate parts: the 5 trading days before, the decision
  day, and the 5 trading days after. Returns run from close to close.
- Each part has the total return and that return minus SPY's. XLC has its own
  rows but no "minus XLC" column, because it holds some of these stocks.
- A decision on a weekend counts on the following Monday. This applies to
  Sunday, March 15, 2020. Any other decision day without prices fails the run,
  so that missing data is not taken for a holiday.
- A part with a missing daily return is null. A security has a row only for
  decisions made while it was listed.
- The reference file has every decision on the target range, including holds.
  The statement of March 23, 2020 is left out: it was about asset purchases,
  and its window would repeat most of the one for March 15.

**Consequence:** The newest decision has no "after" return until five trading
days have passed. The windows of March 3 and March 15, 2020 share two days
(March 9 and 10), so they are not independent. The file needs a new row after
each meeting; the pipeline warns when one is due.
