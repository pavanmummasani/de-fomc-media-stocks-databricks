# de-fomc-media-stocks-databricks

[![CI](https://github.com/pavanmummasani/de-fomc-media-stocks-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/pavanmummasani/de-fomc-media-stocks-databricks/actions/workflows/ci.yml)

How did entertainment stocks perform around Federal Reserve rate decisions
from 2020 to today, and does the tone of the Fed's texts matter too? This repo
turns raw prices, interest rates and FOMC texts into clean tables for that
question, with a Lakeflow pipeline on Databricks serverless compute.

```mermaid
flowchart LR
    subgraph Raw [Raw, loaded by de-fomc-media-stocks-dagster]
        tiingo[(dev_raw_tiingo.daily_prices)]
        fred[(dev_raw_fred.observations)]
        fomc[(dev_raw_fomc.documents)]
    end
    subgraph Silver
        tiingo --> stg_tiingo__prices
        fred --> stg_fred__rates
        fomc --> stg_fomc__documents
        stg_fomc__documents --> int_fomc__sentences
    end
    subgraph Gold
        stg_tiingo__prices --> dim_date
        stg_tiingo__prices --> fct_daily_price
        dim_security --> fct_daily_price
        dim_date --> fct_daily_price
        dim_date --> fct_daily_rates
        stg_fred__rates --> fct_daily_rates
        dim_date --> dim_fomc_decision
        dim_fomc_decision --> fct_fomc_event_window
        dim_security --> fct_fomc_event_window
        dim_date --> fct_fomc_event_window
        fct_daily_price --> fct_fomc_event_window
        dim_fomc_decision --> fct_returns_by_rate_regime
        dim_security --> fct_returns_by_rate_regime
        dim_date --> fct_returns_by_rate_regime
        fct_daily_price --> fct_returns_by_rate_regime
        stg_fred__rates --> fct_rate_sensitivity
        dim_date --> fct_rate_sensitivity
        fct_daily_price --> fct_rate_sensitivity
        stg_fomc__documents --> fct_fomc_sentiment
        int_fomc__sentences --> fct_fomc_sentiment
        dim_fomc_decision --> fct_fomc_sentiment
        dim_date --> fct_fomc_sentiment
        fct_fomc_sentiment --> fct_fomc_document_window
        dim_security --> fct_fomc_document_window
        dim_date --> fct_fomc_document_window
        fct_daily_price --> fct_fomc_document_window
    end
```

Each layer has its own schema: `fomc_media_stocks_silver` for the `stg_` and
`int_` tables and `fomc_media_stocks_gold` for the rest. A dev deploy adds
`dev_<user>_` in front.

| Table | One row per | Notes |
| ----- | ----------- | ----- |
| `stg_tiingo__prices` | ticker and trading day | Prices as traded, not adjusted |
| `stg_fred__rates` | series and day | Empty FRED rows (holidays) removed |
| `stg_fomc__documents` | statement or minutes | Running text only: no lists of names, votes or footnotes |
| `int_fomc__sentences` | sentence | Hawkish, dovish or neutral, from word rules |
| `dim_security` | security and symbol | Symbol history, such as PSKY to SKYD |
| `dim_date` | calendar day | Flag for trading days, and the trading day before |
| `fct_daily_price` | security and trading day | `daily_return` includes splits and dividends |
| `fct_daily_rates` | calendar day | Daily rates carry over weekends and holidays |
| `dim_fomc_decision` | FOMC rate decision | Target range and change, including decisions to hold |
| `fct_fomc_event_window` | security and decision | Returns for the 5 trading days before, the decision day, and the 5 after |
| `fct_returns_by_rate_regime` | security and phase | Returns while the Fed was raising, holding or cutting rates |
| `fct_rate_sensitivity` | security and trading day | Correlation and beta to the 10-year Treasury rate over 120 trading days |
| `fct_fomc_sentiment` | statement or minutes | `tone` from -1 (dovish) to 1 (hawkish), with the meeting's decision |
| `fct_fomc_document_window` | security and document | Returns for the 5 trading days before, the release day, and the 5 after |

The tables are materialized views, so a correction in the raw data reaches
gold on the next run. These problems fail the run, and the tables that depend
on the bad data keep their last good version:

- a ticker or rate series with no rows, or an unknown ticker
- a price from before a security was listed or after it was delisted
- two prices for one ticker, or two values for one rate series, on the same day
- a closing price of zero or less, or an invalid split or dividend value
- a day with prices for other tickers but not for SPY, which marks trading days
- a split and a dividend on the same day: Tiingo does not say whether such a
  dividend is per old or new share. This has not happened since 2020. If it
  does, find out from the company's announcement, then handle that day in
  `daily_prices` (`transforms.py`) and let it pass the check in `silver.py`
- an FOMC decision day without prices, when later days have them

These problems only give a warning in the pipeline:

- a missing day between two prices of one ticker; the next `daily_return` is
  empty
- a daily rate older than seven days; the rate is empty
- a high price below the low price; the row is kept as it is
- prices that reach the next FOMC decision date: add the new decision to
  `fomc.py` and move `NEXT_DECISION_DATE`
- a security without a return on a decision day or release day, or with a
  missing day in a phase
- an FOMC document without text after cleaning, which can mean that the Fed's
  page layout changed
- a statement or minutes of a meeting that `fomc.py` does not have yet

The last two tables show what happened at the same time, not what the Fed caused.
Some phases are only a few days long, so check `trading_days` before you compare
them. To combine phases into one number per regime, compound their returns:

```sql
SELECT security_id, regime, sum(trading_days) AS trading_days,
       exp(sum(ln(1 + total_return))) - 1 AS total_return
FROM fct_returns_by_rate_regime
GROUP BY security_id, regime;
```

`sum` skips a phase whose return is null, so filter on `total_return IS NOT NULL`
if the pipeline warned about one.

Join `fct_daily_price` to `dim_security` on `security_id` and `is_current`.
Joining on `security_id` alone counts renamed securities twice:

```sql
SELECT s.company, p.date, p.close, p.daily_return
FROM fct_daily_price AS p
JOIN dim_security AS s
  ON p.security_id = s.security_id AND s.is_current
```

The same join works for `fct_fomc_event_window`. Average move on the decision
day, compared with SPY:

```sql
SELECT s.company, d.action, count(w.return_decision_day) AS decisions,
       avg(w.return_decision_day) AS avg_return,
       avg(w.return_decision_day_minus_spy) AS avg_minus_spy
FROM fct_fomc_event_window AS w
JOIN dim_fomc_decision AS d ON w.decision_date = d.decision_date
JOIN dim_security AS s ON w.security_id = s.security_id AND s.is_current
GROUP BY s.company, d.action
```

`tone` is (hawkish - dovish sentences) / all sentences, as in Shah et al.
2023 ("Trillion Dollar Words"). Join `fct_fomc_document_window` to
`fct_fomc_sentiment` on `document_id` to compare tone with the moves on the
release day. Minutes come out three weeks after the meeting, so their release
day has news of its own:

```sql
SELECT t.document_type, s.company,
       corr(t.tone, w.return_release_day_minus_spy) AS tone_vs_move,
       count(w.return_release_day) AS documents
FROM fct_fomc_document_window AS w
JOIN fct_fomc_sentiment AS t ON w.document_id = t.document_id
JOIN dim_security AS s ON w.security_id = s.security_id AND s.is_current
GROUP BY t.document_type, s.company
```

`uv run poe test-integration` measures the word rules on 496 sentences that
researchers labelled by hand: 305 right (61%), macro F1 0.58. Always answering
neutral would give 0.22. The labelled data (CC BY-NC 4.0) is downloaded for
each run and never stored in this repo.

Know these limits when you use the tables:

- Monthly values (`fed_funds_monthly`, `cpi`, `cpi_yoy`) are stored under
  their own month. They were published weeks later, so do not treat them as
  known on that day.
- `cpi` is empty for October 2025, which FRED does not have, and for months
  not published yet. `cpi_yoy` is also empty for 2020, because the history
  starts that year, and for October 2026, which has no month to compare with.
- Daily rates repeat the last published value for up to seven days. The newest days can still show
  the previous rate until FRED publishes; the next run corrects them.
- A ticker that stops updating shows here only as a missing day in the current
  phase (`no_missing_day_in_phase`). The Dagster check `prices_are_current`
  looks for it directly.
- A day missing for every ticker looks like a market holiday, so the next
  `daily_return` covers two trading days. An FOMC window then reaches one day
  further and still looks complete.
- `daily_return` leaves out distributions that Tiingo does not report as a
  dividend, such as the Skydance warrants of October 2026.
- A return in `fct_fomc_event_window` is empty when any of its days is
  missing. The `days_...` columns show how many there are. The newest
  decision has no `return_after` until five trading days have passed.
- The windows of March 3 and March 15, 2020 share two trading days.
- The table shows what prices did around a decision, not what the decision
  caused. Earnings and other news fall in the same days.
- Word rules miss meaning that a reader sees: 4 in 10 labelled sentences get
  the wrong label. Use `tone` to compare documents, not single sentences.
- Minutes also describe the staff's view of the economy, which the rules count
  as the Committee's tone. Headings that run into the next sentence stay in it.
- The tone tables leave out the statement of March 23, 2020, which had no rate
  decision (`STATEMENTS_WITHOUT_DECISION` in `fomc.py`). A statement and its decision share one window, so their rows
  in the two window tables are the same.

## Setup

Needs [uv](https://docs.astral.sh/uv/) and the
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
(Windows: `winget install Databricks.DatabricksCLI`). uv installs the Python
version in `.python-version`.

```bash
git init                      # if not already a git repo
uv lock                       # first time only, then commit uv.lock
uv sync                       # create .venv with dev tools and Databricks Connect
uv run pre-commit install     # run fast checks on every commit
databricks auth login --host <workspace URL> --profile DEFAULT
git add -A                    # hooks only check files git tracks
uv run poe check
```

`databricks auth login` opens a browser and saves an OAuth profile in
`~/.databrickscfg`. The CLI, Databricks Connect and the tests all use the
`DEFAULT` profile. To use another profile name,
set `DATABRICKS_CONFIG_PROFILE` in your shell.

The workspace URL is not stored in this repo. `databricks bundle` commands
use the workspace you are logged in to. Run `databricks auth describe` to
see which one before you deploy.

## Where Spark runs

| Where    | Dependency group | Spark                                  |
| -------- | ---------------- | -------------------------------------- |
| Laptop   | `connect` (default) | Databricks Connect to workspace serverless compute; no Java needed |
| CI       | `spark`          | Local PySpark on Java 17               |

Tests use the `spark` fixture in `tests/conftest.py`, which picks the
backend. Without a Databricks login, Spark tests are skipped locally and
`poe test` fails on coverage; CI still runs them. To run them locally on the JVM instead (needs Java 17):

```bash
uv sync --no-default-groups --group dev --group spark
UV_NO_SYNC=1 uv run poe check
```

## Deploy

```bash
databricks bundle validate             # check config against the workspace
databricks bundle deploy               # dev target: [dev <you>] copies, personal schemas
databricks bundle run de_fomc_media_stocks_databricks_job
```

Dagster must have loaded the raw tables first. After each load it also starts
the job, so run it by hand only after a change here. Dagster finds the job by its
name, `fomc_media_stocks_transform_prices_rates_and_tone`: after a rename, change
`databricks_job_name` in that repo too. Only `dev` is in use: `prod` reads
`prod_raw_*` tables, which do not exist yet.

## Repository setup (once, on GitHub)

Under **Settings**:

1. **Code security:** turn on Dependabot alerts and security updates,
   secret scanning, and push protection.
2. **Branches:** protect `main`. Require a pull request and the
   `Lint, types, tests, repo-review`, `Bundle validate (needs DATABRICKS_TOKEN)`
   and `Secret scan (TruffleHog)` checks, and block force-pushes.
3. **Secrets (optional):** add `DATABRICKS_HOST` and `DATABRICKS_TOKEN` so CI runs
   `databricks bundle validate` against the workspace. Without both, that
   job passes with a notice and only the offline schema check runs.

## Everyday commands

| Command               | What it does                               |
| --------------------- | ------------------------------------------ |
| `uv run poe check`    | Everything CI runs, in order               |
| `uv run poe lint`     | Pre-commit hooks on all files, including the bundle schema check |
| `uv run poe types`    | mypy strict                                |
| `uv run poe test`     | pytest with coverage (fails under 80%), skips integration tests |
| `uv run poe test-integration` | Tests marked `@pytest.mark.integration` (need network or credentials) |
| `uv run poe review`   | sp-repo-review against the Scientific Python guide |

## Layout

```text
databricks.yml                bundle: variables, dev and prod targets
resources/
  de_fomc_media_stocks_databricks.job.yml          job: pipeline refresh, no schedule
  de_fomc_media_stocks_databricks_etl.pipeline.yml Lakeflow pipeline (serverless)
  de_fomc_media_stocks_databricks.schema.yml       silver and gold schemas
src/de_fomc_media_stocks_databricks/
  securities.py      reference data: securities and their symbols
  fomc.py            reference data: FOMC decisions and target ranges
  tone.py            word rules for tone, and the text functions that use them
  transforms.py      pure DataFrame functions with the logic
src/de_fomc_media_stocks_databricks_etl/transformations/
  silver.py, gold.py pipeline tables (thin wrappers over transforms.py)
tests/               pytest; `spark` fixture in conftest.py
docs/decisions/      decision records (NNNN-title.md)
```

## Standards

| Practice              | Standard                                   | Enforced by                     |
| --------------------- | ------------------------------------------ | ------------------------------- |
| Bundle layout         | Databricks `default-python` template       | Review                          |
| Bundle config         | Databricks bundle JSON schema; workspace validate | check-jsonschema (commit, CI), `bundle validate` (CI) |
| Project layout        | Scientific Python development guide        | `sp-repo-review` in CI          |
| Dependencies          | uv with a committed `uv.lock`              | `uv sync --locked` in CI        |
| Lint and format       | Ruff, including security rules (`S`)       | pre-commit and CI               |
| Types                 | mypy strict                                | pre-commit and CI               |
| Tests                 | pytest, coverage at least 80%, Spark in CI | CI                              |
| Docs and prose        | Markdown structure, no buzzwords or filler | pymarkdown and Vale             |
| Secrets               | CLI login profiles only, never in code | detect-secrets (commit), TruffleHog (CI), GitHub push protection |
| Workflow security     | zizmor audit of GitHub Actions             | pre-commit and CI               |
| Dependency updates    | Dependabot, weekly, 7-day cooldown         | GitHub                          |
| Decisions             | Decision records in `docs/decisions/`      | Review                          |

## Decision records

Record each significant choice, and every departure from a standard, in
`docs/decisions/NNNN-title.md`. See
[0000](docs/decisions/0000-record-architecture-decisions.md) for the format.

## Updating from the template

```bash
uvx copier update --defaults
```

## Licence

MIT. See [LICENSE](LICENSE).
