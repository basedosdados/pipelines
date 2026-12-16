# AGENTS.md

This document provides guidance for AI agents working on the `basedosdados/pipelines` repository. It covers project structure, workflows, conventions, and important rules to follow.

## Project Overview

This repository contains:
- **Prefect flows** (`pipelines/datasets/`) — data capture and ingestion pipelines for frequently updated datasets.
- **dbt models** (`models/`) — ELT/ETL transformations that materialize data in BigQuery for less-frequently updated datasets.

The primary datalake target is **Google BigQuery**, accessed via the `basedosdados` Python SDK.

## Environment Details

- Python version: `>=3.10,<3.11`
- Package manager: [`uv`](https://docs.astral.sh/uv/)
- Install dependencies: `uv sync`
- Install pre-commit hooks: `uv run pre-commit install --install-hooks`
- Install dbt packages: `uv run dbt deps`
- dbt version: `dbt-core==1.5.6` with `dbt-bigquery==1.5.9`
- Dockerfile: the production runtime is defined in `Dockerfile`. It installs system dependencies. When debugging missing system libraries, check the Dockerfile first — native dependencies must be added there, not in `pyproject.toml`.

<!-- Add env vars description? -->

## Repository Structure

```
pipelines/
├── pipelines/
│   └── datasets/             # One directory per dataset (Prefect flows)
│       └── <dataset_id>/
│           ├── __init__.py
│           ├── constants.py  # Dataset-level constants
│           ├── flows.py      # Prefect flow definitions (+ inline schedule)
│           ├── tasks.py      # Prefect task definitions
│           └── utils.py      # Helper functions
├── models/                   # dbt models (one dir per dataset)
│   └── <dataset_id>/
│       ├── <dataset_id>__<table_id>.sql
│       └── schema.yml
├── macros/                   # dbt macros
├── tests-dbt/generic/        # Custom generic dbt tests
├── dbt_project.yml
├── manage.py                 # CLI for creating/listing pipelines
├── pyproject.toml
└── profiles.yml
```

> [!IMPORTANT]
> This project uses **Prefect 3** (`prefect>=3.0,<4`, pinned in `pyproject.toml`). Write flows and tasks with the `@flow` / `@task` decorators and refer to the [Prefect 3 docs](https://docs.prefect.io/). Do **not** use Prefect 1.x (`0.15.x`) patterns — `with Flow(...) as flow:`, `schedules.py`, `run_config`, `storage`, `max_retries=` / `retry_delay=`. The migration is complete: no dataset flow still uses them. Note that `deploy_flows.py` silently *skips* any file that fails to import, so a flow written against the old API is not deployed rather than reported as an error.

## Working with Prefect Pipelines

### Creating a new pipeline

Use `manage.py` to scaffold a new pipeline from the template:

```sh
uv run manage.py add-pipeline <dataset_id>
```

- `<dataset_id>` must be in **snake_case** and must be unique.
- To list existing pipelines: `uv run manage.py list-pipelines`

### File conventions

- `flows.py`: Define flows with `@flow` from **`pipelines.utils.flow`**, never `prefect.flow` — the repo's decorator returns a `prefect.Flow` subclass that declares the deploy attributes (`deploy_schedules`, `job_variables`), which the Prefect class does not, so setting them on a plain `prefect.Flow` is a Pyrefly `missing-attribute` error. Each deployable flow **must be bound to a module-level name in this file, and its function must be defined in this file** — `deploy_flows.py` scans the module's top-level names and keeps only `Flow` objects whose function comes from `flows.py` (an `obj.fn.__code__.co_filename` check). A factory that returns an inner `@flow` (see `br_ibge_ipca`) is fine, since the inner function is still defined in `flows.py`; a flow imported from another module is not picked up.
- `tasks.py`: Define tasks with `@task`.
- `constants.py`: Use a `constants` enum or plain constants — no hardcoded values elsewhere.
- `utils.py`: Pure helper functions with no Prefect decorators.

There is no `schedules.py`. Attach the schedule to the flow object in `flows.py`, as
`Cron` objects from `prefect.schedules` (the `timezone` is an argument of `Cron`):

```python
from prefect.schedules import Cron

from pipelines.utils.flow import flow


@flow(name="my_flow", log_prints=True)
def my_flow() -> None: ...


my_flow.deploy_schedules = [Cron("0 16 10 * *", timezone="America/Sao_Paulo")]
my_flow.job_variables = {
    "memory": "8Gi"
}  # optional; size to the flow's peak RAM
```

### Testing locally

A Prefect 3 flow is a plain callable — import it and call it:

```python
from pipelines.datasets.<dataset_id>.flows import my_flow

my_flow(materialize_to_prod=False, update_metadata=False)
```

Run with `uv run test.py`. Only the pure download/transform half runs locally: the
upload, dbt, and metadata steps need credentials that exist on the deployed worker, so
expect those to fail on a laptop and say so rather than working around it.

### Deploying and testing on the cloud

Flows reach Prefect 3 through CI only — never register storage or run-config by hand:

| | Staging | Production |
|---|---|---|
| Workflow | `cd-prefect3-staging.yaml` | `cd-prefect3.yaml` |
| Trigger | PR to `main` carrying the **`deploy-flow`** label | push to `main`, but only when the triggering PR carries the **`deploy-flow`** label too (found via the commit's associated PR) |
| Scope | changed files' dataset, expanded (within that PR) | changed files' dataset, expanded (within the PR that triggered the push) |
| Pool | `basedosdados-dev` — schedules stripped, manual runs only | `basedosdados` — schedules active |

"Expanded" means every `.py` in the changed file's dataset folder, not just the files the
PR touched — a PR that only changes `tasks.py` also redeploys (and activates in prod)
every flow in that dataset's `flows.py`, including ones someone paused on purpose for an
unrelated reason.

Both deploy with `paused=True`; production deployments are activated by the backend sync
step (`admin-tools/sync-deployments/`), which POSTs the list of names just (re-)deployed —
if that call fails, the job fails too, so a successfully (re-)deployed flow never silently
stays paused.

Known gap: `flow.deploy()` applies `paused=True` (`update_deployment`) before recreating
triggers, non-atomically. If the trigger step fails on an already-active flow that's a
dataset neighbor of what the PR actually touched, that flow ends up paused in Prefect but
missing from the activation list — stuck until someone notices. Narrow in practice: the
Prefect client already retries common transient network/HTTP errors internally, so this
needs a non-retried failure (e.g. a real 500) right in that window. Accepted as-is for now.

Production also takes a manual `workflow_dispatch` with no inputs, which always runs
`--all` (bootstrap/disaster recovery only) — this activates every deployment in the repo,
including ones someone paused on purpose for an unrelated reason, so only run it when
that's actually intended.

To exercise a flow before merging: add the **`deploy-flow`** label to the PR (the workflow
triggers on the `labeled` event), then start a run from the Prefect UI with any
prod-writing parameters disabled.

## Working with dbt models

### Naming convention

SQL files follow the pattern: `<dataset_id>__<table_id>.sql` (double underscore separator).

### The `set_datalake_project` macro

All models must use this macro to reference staging data:

```sql
select col_name
from {{ set_datalake_project("<dataset_id>_staging.<table_id>") }}
```

- **Do not** use `set_datalake_project` for joins. Joins must reference production tables directly: `basedosdados.<dataset_id>.<table_id>`.

### Running models

```sh
# Single model by name
dbt run --select <dataset_id>__<table_id>

# All models in a dataset directory
dbt run --select models/<dataset_id>
```

The default `--target` is `dev`, which reads from `basedosdados-dev` and writes to `basedosdados-dev`. Do not specify `--target` during local development.

### `schema.yml` and tests

Every model must have a `schema.yml` entry inside its dataset directory. This file declares model metadata and all data quality tests. Custom generic tests live in `tests-dbt/generic/`.

#### Referential integrity

Use `relationships` to validate foreign keys against directory tables:

```yaml
models:
  - name: dataset_id__table_id
    columns:
      - name: id_municipio
        tests:
          - relationships:
              to: ref('br_bd_diretorios_brasil__municipio')
              field: id_municipio
```

#### Unique combinations of columns

```yaml
models:
  - name: dataset_id__table_id
    tests:
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns: [col_a, col_b]
```

#### Non-null proportion (custom)

Only checks that no column is entirely empty — it does not measure expected fill rates. Keep `at_least` low (default `0.05`; lower it until a sparse column passes) and put the columns that have `not_null` (unique key and central columns) in `ignore_values`. Rules in `.claude/rules/dbt-conventions.md` ("Filling tests"):

```yaml
models:
  - name: dataset_id__table_id
    tests:
      - not_null_proportion_multiple_columns:
          at_least: 0.05
          ignore_values: [ano, id_municipio]  # columns with not_null
```

#### Custom referential integrity (`custom_relationships`)

Allows ignoring specific values and tolerating a proportion of unmatched rows. **Always document the exceptions in the model description.**

```yaml
models:
  - name: dataset_id__table_id
    description: "Table description. Exception: value '5410' is ignored in id_sh4 relationship test because ..."
    tests:
      - custom_relationships:
          to: ref('br_bd_diretorios_mundo__sistema_harmonizado')
          field: id_sh4
          ignore_values: ['5410']
          proportion_allowed_failures: 0
```

#### Custom unique combinations (`custom_unique_combinations_of_columns`)

Allows a proportion of duplicate key combinations. Use sparingly — it can mask duplicate rows. **Always document the exceptions in the model description.**

```yaml
models:
  - name: dataset_id__table_id
    description: "Table description. Exception: up to 5% duplicate combinations allowed because ..."
    tests:
      - custom_unique_combinations_of_columns:
          combination_of_columns: [col_a, col_b]
          proportion_allowed_failures: 0.05
```

#### Incremental tests (large tables)

For large tables, scope tests to only the most recent rows using the `where` config. The macro `custom_get_where_subquery` (`macros/custom_get_where_subquery.sql`) detects these keywords and replaces them with the actual most-recent values at runtime.

| Keyword | Columns used |
|---|---|
| `__most_recent_year_month__` | `ano`, `mes` |
| `__most_recent_date__` | `data` |
| `__most_recent_year__` | `ano` |

```yaml
models:
  - name: dataset_id__table_id
    tests:
      - custom_unique_combinations_of_columns:
          combination_of_columns: [col_a]
          proportion_allowed_failures: 0.05
          config:
            where: __most_recent_year_month__
```

You can also pass a literal SQL expression instead of a keyword:

```yaml
config:
  where: "date_column = '2024-01-01'"
```

### Running tests

```sh
dbt test --select <dataset_id>__<table_id>
dbt test --select models/<dataset_id>
```

## Code Style

- Linter: **Ruff** (`uv run ruff check .`) — line length 79, Python 3.10 target.
- Type checker: **Pyrefly** (`uv run pyrefly check`) — the CI `type-check` job runs this on **every** PR and blocks merge on any error. See "Type checking with Pyrefly" below.
- SQL formatter: **sqlfmt** (`uv run sqlfmt .`) — excludes `target/`, `dbt_packages/`, `.venv/`.
- YAML formatter: **yamlfix**.
- Pre-commit hooks enforce Ruff/sqlfmt/yamlfix automatically on commit. There is also a local `pyrefly-check` hook, but it fires **only when `.py` files change** and is **skipped on the hosted pre-commit.ci runner** — so the authoritative type-check gate is the CI job, not pre-commit. Run `uv run pyrefly check` yourself (see below).
- Never bypass hooks with `--no-verify`.
- Add type hints and docstrings for python functions following Google Style.

### Type checking with Pyrefly

[Pyrefly](https://pyrefly.org) is Meta's fast static type checker. The CI `type-check` job (`.github/workflows/ci.yaml`) runs `uv run pyrefly check` over the whole repo on every PR to `main` and **fails the check on any type error** — this is the single most common reason a PR goes red. A local `pyrefly-check` pre-commit hook exists but fires only when `.py` files change and is skipped on the hosted pre-commit.ci runner (its isolated venv can't resolve project deps), so a commit that edited only `pyproject.toml` excludes, or a PR that passed pre-commit.ci, can still fail this job. The CI job is the source of truth. Prevent surprises:

- **Run `uv run pyrefly check` locally before opening a PR (and after any Python change).** Fix everything it reports; suppress only as described below. Do not open the PR red and wait for CI to tell you what you could have seen locally.
- **Framework code under `pipelines/`** (flows, tasks, utils) is fully type-checked and must pass cleanly — add the missing type hints or `assert`s rather than suppressing.
- **One-shot onboarding scripts** (`models/<gcp_dataset_id>/code/*.py`) are type-checked too. Import sibling modules by absolute path (`from models.<ds>.code.schema import ...`, see "Onboarding scripts" under Dataset Onboarding) so pyrefly can resolve them — a bare `sys.path`-relative import (`import schema`) is a `missing-import` error. **Do not add directories to `project-excludes`**: an excluded path also loses its diagnostics in the editor (pyrefly LSP). The reusable transform still belongs in `pipelines/datasets/<ds>/utils.py`, not in the onboarding script.
- Reach for inline suppressions (`# pyrefly: ignore [<code>]`) only when the error cannot be fixed in the code — a gap in a third-party stub (`pyarrow.compute`, pandas-stubs), an intentional monkeypatch, a package that is not installed — scoped to one line and one error code. Prefer fixing over suppressing.

## Dataset Onboarding

To onboard a new dataset (raw data → BigQuery → metadata), spawn the `orchestrator` agent:

```text
Onboard dataset <slug>.
Sources: <URL or local path to raw files>
Drive folder: https://drive.google.com/drive/folders/1OYYGPFPW6WuXNInxzitrX2iQuw2L_8xk → <gcp_dataset_id>/extra/architecture/
Architecture suggestion: <brief description>
Organization: <source org name>
Notes: <anything unusual>
```

The agent runs an 11-step sequence: context → architecture → download → clean → upload → dbt → validate → discover → metadata (dev) → [human approval] → metadata (prod) → PR.

Both metadata steps must mark `coverage_entity` on every table's temporal columns (`year` first, then `month`/`quarter`/`bimester`, or `date` alone). The coverage spec is read from the backend on every materialization, including `table-approve`; an unmarked table is silently treated as `non_historical`. See "`coverage_entity`" in `metadata-schema.md`.

### Onboarding scripts (`models/<gcp_dataset_id>/code/`)

The one-shot scripts that download, clean and upload a dataset are Python modules like any other, and one script often imports another (`clean.py` importing `schema.py`). Two rules keep that safe:

- **Importing a script must never run it.** Python executes a module's top level on every import, so a script whose body sits at module level runs again — download, `bd.read_sql`, `tb.create(..., if_table_exists="replace")` — the moment another file imports it to reuse a function. Keep only imports, constants, functions and classes at the top level, put the work in a `main()` function, and call it from the guard:

  ```python
  def main() -> None:
      """Baixa, limpa e sobe a tabela <table_slug>."""
      df = download()
      ...


  if __name__ == "__main__":
      main()
  ```

  Parse CLI arguments inside `main()`, not at import time. Do not leave notebook leftovers (`df.head()`, `df.info()`, bare `.unique()`) at module level — they compute and print nothing outside a notebook.
- **Import sibling modules by absolute path**, not through `sys.path.insert(0, <script dir>)`: `from models.<gcp_dataset_id>.code.schema import COLUMNS`. Add an empty `__init__.py` to `code/` (and to any subdirectory holding imported modules). The project is installed in editable mode, so `models` is importable under `uv run` from any directory; `.dbtignore` already excludes `**.py`, so the `__init__.py` files do not reach dbt.

Many existing scripts predate these rules (module-level bodies, `sys.path` imports). Nothing imports them today; convert one to `main()` when you touch it or before anything imports it.

### Multi-agent architecture

The `orchestrator` agent dispatches to specialized worker agents:

| Agent | Role |
|-------|------|
| `context` | Gathers source URLs, org, themes, coverage |
| `architecture` | Designs/validates architecture tables on Drive |
| `raw-data-downloader` | Downloads raw files from source URLs or portals |
| `cleaner` | Writes and runs Python cleaning code → Parquet |
| `uploader` | Uploads Parquet to BigQuery |
| `dbt` | Writes SQL models and schema.yml |
| `validator` | Runs DBT tests; flags and fixes failures |
| `discover` | Resolves reference IDs from the backend |
| `metadata` | Registers/updates all metadata in the backend |
| `pr` | Opens the GitHub pull request |

### Rules reference

Agents use shared rule files in `.claude/rules/`:

| Rule file | Contents |
|-----------|----------|
| `data-basis-style.md` | Column naming, ordering, prefixes, directory mappings |
| `architecture-drive.md` | Where architecture sheets live on Drive, native Google Sheets format, connector setup |
| `dbt-conventions.md` | SQL patterns, schema.yml structure, test types |
| `bigquery-conventions.md` | Project references, partitioning, type casting |
| `metadata-schema.md` | Backend API field mapping, MCP tool sequence, tag selection |
| `onboarding-workflow.md` | 11-step sequence, quality gates, branch & commit discipline |

### Skills (user-callable shortcuts)

Individual steps can also be invoked directly as skills (`.claude/skills/`):
`/onboarding-context`, `/onboarding-architecture`, `/onboarding-download`,
`/onboarding-clean`, `/onboarding-upload`, `/onboarding-dbt`, `/onboarding-validate`,
`/onboarding-discover`, `/onboarding-metadata`, `/onboarding-pr`

### Prerequisites

Before running AI-assisted onboarding, ensure the following are configured:

1. **`mcp__databasis` MCP server** — Data Basis backend API. Required by `discover` and `metadata` agents.
2. **claude.ai Google Drive and Google Sheets connectors** — authenticated in Claude Code via `/mcp` with your own `@basedosdados.org` account, which needs edit access to the [architecture folder](https://drive.google.com/drive/folders/1OYYGPFPW6WuXNInxzitrX2iQuw2L_8xk). Required by `context`, `architecture`, and `metadata` agents to read and write architecture tables (native Google Sheets at `<gcp_dataset_id>/extra/architecture/<table_id>`). See `.claude/rules/architecture-drive.md`.
3. **`mcp__github` MCP server** — GitHub API. Required by the `pr` agent.
4. **`~/.basedosdados/config.toml`** — basedosdados SDK config. Required by the `uploader` agent (`basedosdados config init`).
5. **`GOOGLE_APPLICATION_CREDENTIALS`** — Service account key with BigQuery write access to `basedosdados-dev`.

## Pull requests: all checks must pass before merge

**A PR is not done when it is opened — it is done when it is green and merged.** No PR may be merged until every required CI check passes and the branch is free of merge conflicts. Opening the PR is the start of the agent's responsibility for it, not the end.

After opening or updating a PR, **actively watch it and fix what breaks** — do not hand a red PR back to the user:

1. **Poll the checks until they settle.** After pushing, wait for CI to run and read the result (`mcp__github__pull_request_read` with the checks/status view, or `gh pr checks <n>` / `gh pr view <n> --json statusCheckRollup`). Do not assume green — CI runs asynchronously and a check that was pending when you pushed can fail minutes later.
2. **On any failing check, read its logs, find the root cause, fix it, push, and re-poll.** The `type-check` (Pyrefly) job is the most frequent failure — see "Type checking with Pyrefly" above; `uv run pyrefly check` reproduces it locally. Ruff/sqlfmt/yamlfix failures reproduce via `uv run pre-commit run --all-files`. Keep iterating until the checks are green; never leave a known-failing check for the user to discover.
3. **Resolve merge conflicts promptly.** If the PR reports conflicts with `main`, rebase or merge `main` in, resolve them, re-run the local checks, and push. A conflicted PR cannot merge.
4. **Beware the pipeline deploy caveats.** For recurring-pipeline PRs, a green "deploy flows" check does **not** mean anything deployed, and the `deploy-flow` label only redeploys a PR that changes `flows.py`. See `prefect-pipeline-conventions.md` ("`deploy-flow` only deploys a PR that changes `flows.py`", "Green ≠ ingested") before trusting a check's color.
5. **Report status honestly.** When handing a PR back, state which checks are green, which are red and why, and what remains. Never describe a PR as ready to merge while any required check is failing or conflicts exist.

## Key Rules for Agents

1. **Never hardcode credentials or secrets.** Use environment variables or Vault.
2. **Always use `set_datalake_project` macro** in model SQL files, except for joins which must use production project references.
3. **Follow snake_case** for all dataset/pipeline names.
4. **Run `uv run pre-commit run --all-files` AND `uv run pyrefly check`** after making changes, before committing or opening a PR. Pre-commit covers Ruff/sqlfmt/yamlfix; the pyrefly hook only fires on `.py` changes and is skipped on pre-commit.ci, so the CI `type-check` job is the real gate — run pyrefly explicitly. See "Type checking with Pyrefly".
5. **Do not modify `dbt_packages/` or `target/`** — these are generated directories.
6. **Do not create a `test.py` file with real credentials** — it is gitignored and for local use only.
7. **Document exceptions** in `schema.yml` model descriptions when using `custom_relationships` or `custom_unique_combinations_of_columns` with non-zero `proportion_allowed_failures`.
8. When adding a new dataset pipeline, always run `uv run manage.py add-pipeline <name>` rather than creating files manually.
9. The `dbt` CLI must be run inside the activated virtual environment: `source .venv/bin/activate` or via `uv run dbt ...`.
10. **Name branches for the work — never the generic `claude/…` prefix.** Use `data/<dataset_id>`, `pipeline/<dataset_id>`, `fix/<scope>`, or `docs/<topic>`. See "Branch and commit discipline" in `onboarding-workflow.md`.
11. **Always choose and attach dataset tags — never leave `tag_ids` empty.** Scan `discover_ids(keys=["tag"])`, pick the tags that describe the dataset, and create new ones only when none fit. See "Choosing tags" in `metadata-schema.md`.
12. **Never merge a PR with failing checks or conflicts, and actively watch your PRs until they are green.** After opening or pushing to a PR, poll the CI checks, fix any failure at its root, and resolve conflicts with `main` — don't hand a red PR back to the user. See "Pull requests: all checks must pass before merge".
