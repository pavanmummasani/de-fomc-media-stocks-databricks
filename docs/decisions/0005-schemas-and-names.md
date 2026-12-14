# 0005: One schema per layer, and names that say what is built

**Status:** Accepted

**Context:** Silver and gold tables shared one schema, so access and browsing
could not be separated by layer. The job and pipeline had names from the bundle
template, which did not say what they build when one fails.

**Decision:**

- Silver and gold each have a schema: `fomc_media_stocks_silver` and
  `fomc_media_stocks_gold`. One pipeline writes to both. Gold is its default
  schema; silver tables use their full name.
- Tables follow dbt names: `stg_<source>__<table>` in silver, `dim_` and `fct_`
  in gold. The dbt repo can then use the same names.
- The job is `fomc_media_stocks_transform_prices_and_rates`, its task
  `build_silver_and_gold`, and the pipeline `fomc_media_stocks_databricks_elt`.
- The job and pipeline keep their old resource keys in the YAML files. A changed
  key makes the bundle delete the resource and create a new one.

**Consequence:** The next deploy deletes the old shared schema with its tables;
the pipeline builds them again from raw in the new schemas. A report needs access to the gold schema only. The silver tables
join a list of expected tickers or series, which dbt would call intermediate
(`int_`). They keep `stg_`, because the join only makes missing data fail the run.
Dagster finds the job by name, so a rename needs a change in both repos.
