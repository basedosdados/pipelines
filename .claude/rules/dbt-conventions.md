# DBT Conventions

Reference for all agents that write or run DBT models for Data Basis.

## Environment

- dbt-core `1.5.6` with `dbt-bigquery 1.5.9`
- Python `>=3.10,<3.11`; run via `uv run dbt ...` inside the `pipelines/` root.
- Default target: `dev` (reads/writes `basedosdados-dev`). Never specify `--target dev` explicitly — it is the default.

## File naming

SQL models: `models/<dataset_slug>/<dataset_slug>__<table_slug>.sql` (double underscore)

## The `set_datalake_project` macro

All staging references must use this macro:

```sql
from {{ set_datalake_project("<gcp_dataset_id>_staging.<table_slug>") }} as t
```

**Never** use `set_datalake_project` for joins. Joins against production tables use the full path:

```sql
join basedosdados.<dataset_id>.<table_id> on ...
```

## SQL model template

```sql
{{
    config(
        schema="<dataset_slug>",
        alias="<table_slug>",
        materialized="table",
        partition_by={
            "field": "<partition_col>",
            "data_type": "<int64|date>",
            "range": {"start": <start_year>, "end": <end_year + 5>, "interval": 1},
        },
    )
}}


select
    safe_cast(<col1> as <type1>) <col1>,
    safe_cast(<col2> as <type2>) <col2>,
    ...
from
    {{ set_datalake_project("<dataset_slug>_staging.<table_slug>") }}
    as t
```

- Column order must match the architecture table exactly.
- Use `safe_cast` for every column — never hard casts.
- Use Portuguese descriptions from architecture tables.

## Geometry columns

Cast WKT geometry to GEOGRAPHY (not STRING) in the DBT model:

```sql
st_geogfromtext(safe_cast(geometria as string), make_valid => true) geometria,
```

## `schema.yml` structure

One `schema.yml` per dataset directory:

```yaml
---
version: 2
models:
  - name: <dataset_slug>__<table_slug>
    description: >-
      <description in Portuguese — use the >- block scalar for any multi-line
      description or any description that may contain a colon>
    tests:
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns: [<partition_col>, <primary_key_col>]
      - not_null_proportion_multiple_columns:
          at_least: 0.05
          ignore_values: [<partition_col>, <primary_key_col>, <central_col>]  # columns with not_null
    columns:
      - name: <col>
        description: <description in Portuguese>
        tests: [not_null]   # unique-key, partition and central columns only
      - name: <directory_col>
        description: ...
        tests:
          - relationships:
              to: ref('<directory_table>')
              field: <field>
```

**YAML rule:** Always use the `>-` block scalar for descriptions (folded, *strip* chomping) — never plain `>`. Bare scalars with `:` in continuation lines break YAML parsing, and plain `>` keeps a trailing newline: dbt writes that `\n` into the BigQuery column/table description, while the backend stores the text without it. The texts then look identical but differ, and the "Metadata validation (BigQuery vs API)" check fails on every description. After switching an existing `schema.yml` from `>` to `>-`, re-run `dbt run` so BigQuery picks up the corrected descriptions.

## Standard tests

| Test | When to add |
|------|-------------|
| `not_null` | Unique-key columns, **partition columns** and **central columns** — the measures a user needs to get information out of the table (`ideb` in `br_inep_ideb`, `sigla_partido` in `br_tse_filiacao_partidaria`, `valor_item` in `br_tse_eleicoes.bens_candidato`) |
| `relationships` | Any column with a `directory_column` in the architecture |
| `dbt_utils.unique_combination_of_columns` | Every model (use partition + primary key) |
| `not_null_proportion_multiple_columns` | Every model, covering **every column that has no `not_null`** |

Source of truth: the team manual, [testes dbt obrigatórios](https://basedosdados.github.io/manual-equipe-dados/dados/referencia/testes-dbt-obrigatorios/). Read it before writing a `schema.yml`.

## Filling tests: two tests, two jobs

- **`not_null`** asserts the column is 100% filled. Use it on the unique key, the partition columns and central columns only. The key needs it because `unique_combination_of_columns` groups NULLs together: a key with a NULL still passes the uniqueness test.
  - **Partition column: no `where`.** `__most_recent_year__`/`__most_recent_year_month__` compile to `ano = <max>`, which already excludes rows with a NULL `ano`, so a scoped `not_null` on it can never fail. Unscoped, `ano is null` prunes to the NULL partition and stays cheap. For `mes`, scope with `__most_recent_year__`, not `__most_recent_year_month__`, for the same reason. If a column that looked central turns out to come null from the source, drop the `not_null` and document in the dataset README why it can be null.
- **`not_null_proportion_multiple_columns`** only checks that **no column is entirely empty** (a `safe_cast` that failed on every row, a column renamed or dropped at the source, a directory join that matched nothing). It does **not** measure how filled a column should be — fill rates drift with the source over time.
  - Keep `at_least` low: the default `0.05` is fine. If a column has less than that filled in the tested partition, lower `at_least` to the value the failure message suggests (the largest `at_least` that still passes, rounded down). No measurement or README note needed.
  - **`at_least` must be greater than 0.** With `at_least: 0` the condition `nulls/total > 1` never holds, so no column fails — not even an empty one. The whole test is silently disabled.
  - Columns with `not_null` go in `ignore_values`, so the same check does not run twice.
  - For now, a column that is **100% null** in the tested partition also goes in `ignore_values`, with the reason in the README. The test will later accept a temporal coverage per column and be renamed `custom_no_empty_columns` (issue #2412).

```yaml
- not_null_proportion_multiple_columns:
    at_least: 0.05
    ignore_values: [ano, sigla_uf, id_municipio, ideb]   # not_null columns
```

## Custom test for relaxed uniqueness

When a small proportion of duplicate keys is unavoidable:

```yaml
- custom_unique_combinations_of_columns:
    combination_of_columns: [col_a, col_b]
    proportion_allowed_failures: 0.05
```

Always document the exception in the model description.

## Incremental tests (large tables)

Scope tests to the most recent rows using `where`:

| Keyword | Columns used |
|---------|-------------|
| `__most_recent_year_month__` | `ano`, `mes` |
| `__most_recent_date__` | `data` |
| `__most_recent_year__` | `ano` |

```yaml
config:
  where: __most_recent_year_month__
```

## `dbt_project.yml` entry

Every dataset must have an entry:

```yaml
<dataset_slug>:
  +materialized: table
  +schema: <dataset_slug>
```

## Dictionary model pattern

If a `dicionario` table exists:

```sql
select
    safe_cast(id_tabela as string) id_tabela,
    safe_cast(nome_coluna as string) nome_coluna,
    safe_cast(chave as string) chave,
    safe_cast(cobertura_temporal as string) cobertura_temporal,
    safe_cast(valor as string) valor
from
    {{ set_datalake_project("<dataset_slug>_staging.dicionario") }}
    as t
```

## Running dbt

```bash
# Run models
uv run dbt run --select <dataset_slug>

# Run tests
uv run dbt test --select <dataset_slug>

# Single model
uv run dbt run --select <dataset_slug>__<table_slug>
```
