# 0006: Rate regimes and rate sensitivity

**Status:** Accepted

**Context:** The event window shows the days around a decision. Two questions
remain: how securities did over the months when the Fed was raising, holding or
cutting, and how much they move when interest rates move.

**Decision:**

- A regime is the action of the latest decision. Decisions in a row with the same
  action make one phase, and `fct_returns_by_rate_regime` has one row per phase,
  not one per regime. The hold near 0% in 2020 and the hold above 5% in 2023 stay
  separate, and a report can still group them.
- A phase starts on the trading day after the decision. The decision day stays in
  the earlier phase, because scheduled statements come out at 2 p.m., when most
  of that day has passed. The emergency cut of March 3, 2020 came out in the
  morning, so its first reaction counts in the phase before it.
- There are no yearly returns: for a phase of a few days they are meaningless.
- `fct_rate_sensitivity` uses the 10-year Treasury rate. The federal funds rate
  is the same as the day before on more than 90% of trading days.
- It uses published rates only. The bond market closes on some days when stocks
  trade, so a carried-over rate would pair two days of rate change with one day
  of returns.
- It looks back 120 trading days, about six months, and needs at least 100. A
  shorter period gives unstable results, a longer one hides changes.

**Consequence:** A pause of one meeting, as in June 2023, makes its own short
phase. The sensitivity is a simple regression on one rate. It does not separate
interest rates from other news on the same day, so it shows no cause.
