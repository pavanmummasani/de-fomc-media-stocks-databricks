# de-fomc-media-stocks-databricks

[![CI](https://github.com/pavanmummasani/de-fomc-media-stocks-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/pavanmummasani/de-fomc-media-stocks-databricks/actions/workflows/ci.yml)

Databricks project generated from `de-databricks-template`: a Declarative
Automation Bundle with one job and one Lakeflow pipeline, deployed to
serverless compute.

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
cp .env.example .env          # then fill in values
databricks auth login --host <workspace URL> --profile DEFAULT
git add -A                    # hooks only check files git tracks
uv run poe check
```

`databricks auth login` opens a browser and saves an OAuth profile in
`~/.databrickscfg`. The CLI, Databricks Connect and the tests all use the
`DEFAULT` profile; no token goes in `.env`. To use another profile name,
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
backend. Without a Databricks login, Spark tests are skipped locally; CI
still runs them. To run them locally on the JVM instead (needs Java 17):

```bash
uv sync --no-default-groups --group dev --group spark
UV_NO_SYNC=1 uv run poe check
```

## Deploy

```bash
databricks bundle validate             # check config against the workspace
databricks bundle deploy               # dev target: [dev <you>] copies, personal schema
databricks bundle run de_fomc_media_stocks_databricks_job
```

Deploy the `prod` target from CI with a service principal, not from a
laptop.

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
databricks.yml                bundle: artifacts, variables, dev and prod targets
resources/
  de_fomc_media_stocks_databricks.job.yml          job: wheel task, then pipeline refresh
  de_fomc_media_stocks_databricks_etl.pipeline.yml Lakeflow pipeline (serverless)
  de_fomc_media_stocks_databricks.schema.yml       schema the job and pipeline write to
src/de_fomc_media_stocks_databricks/
  config.py          typed settings from env vars and .env
  errors.py          ProjectError base class and subclasses
  logging_setup.py   configure_logging() for entry points
  main.py            job entry point
  transforms.py      pure DataFrame functions, shared by job and pipeline
src/de_fomc_media_stocks_databricks_etl/transformations/
                     pipeline tables (thin wrappers over transforms.py)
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
| Secrets               | `.env` and CLI profiles only, never in code | detect-secrets (commit), TruffleHog (CI), GitHub push protection |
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
