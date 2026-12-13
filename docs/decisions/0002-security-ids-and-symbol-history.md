# 0002: Security IDs and symbol history

**Status:** Accepted

**Context:** Symbols change: PSKY became SKYD, VIACA became PARAA and DISCA
became WBD. Tiingo files the whole history under the latest symbol.
Paramount Global (PARAA) ended in a merger, and the new company's shares
(PSKY) trade at a different price.

**Decision:** `dim_security` has one row per security and symbol (slowly
changing dimension, type 2), kept by hand in `securities.py`. A rename keeps
the `security_id`; a new company or share class gets a new one. Returns are
calculated within a `security_id`. Reports join facts to this table in one of
two ways, because `security_id` alone matches every symbol row and counts
prices twice:

- Latest name: `security_id` and `is_current`.
- Name on the day: `security_id` and
  `date BETWEEN valid_from AND coalesce(valid_to, date)`.

**Consequence:** A rename does not break a price series, and no return is
calculated between PARAA and SKYD. A new ticker needs a reviewed
change here and in the Dagster repo; until then the pipeline fails on the
unknown ticker. A rename also needs the rows under the old symbol deleted
from the raw table, because the loader adds the new symbol's history and
leaves the old rows. The pipeline fails until they are gone, so the same
prices are never counted twice.
