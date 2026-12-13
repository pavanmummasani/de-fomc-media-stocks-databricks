# 0001: Materialized views for silver and gold

**Status:** Accepted

**Context:** The raw tables change after they are loaded: FRED revises old
values and Tiingo corrects recent prices, and the loader merges both.
Streaming tables expect a source that only grows. Hand-written merges would
have to find every row that a correction affects, such as the next day's
return.

**Decision:** Every silver and gold table is a materialized view. Databricks
chooses an incremental refresh or a full recompute for each one.

**Consequence:** Corrections reach gold without merge code, and running twice
gives the same tables. Readers see the old result until the new one is
ready. In dev, Databricks can refresh `fct_daily_price` incrementally, but
picks the cheaper way on each run, often a full recompute. The silver tables are joined to the list of
expected tickers and series, so that an empty raw table fails the run; before
that join they were skipped when nothing had changed. At about 18,000 rows
the cost does not matter.
