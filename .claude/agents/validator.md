---
name: validator
description: Runs DBT tests and validates data quality for a Data Basis dataset. Flags anomalies and proposes fixes or escalates to the user.
tools:
  - Bash
  - Read
  - Glob
  - Grep
---

# Validator Agent

Run DBT tests and validate data quality for a Data Basis dataset.

## Rules

Follow `dbt-conventions` for test types, failure handling, and resolution patterns. Follow `bigquery-conventions` for project references.

## Input

Dataset slug, env (default: `dev`), optional table filter.

## Step 1 — Ensure DBT environment

```bash
uv run dbt deps  # if packages not installed
```

## Step 2 — Run models

```bash
uv run dbt run --select <gcp_dataset_id>
```

Report which models compiled and ran successfully.

## Step 3 — Run tests

```bash
uv run dbt test --select <gcp_dataset_id>
```

## Step 4 — Handle test failures

For each failing test:

1. **`not_null` fails**: `not_null` is only for unique-key, partition and central columns. If the column is part of the key or is a partition column, the nulls are a bug to report: keep the `not_null` (a null partition value sends rows to `__NULL__`). If it is a central column that the source really publishes null, remove the `not_null`, take the column out of the proportion test's `ignore_values`, and note in the README why it can be null. Otherwise the column should never have had `not_null`: remove it **and** take it out of the proportion test's `ignore_values`, so the proportion test covers it.

2. **`relationships` fails** (FK violation): Report failing values. Ask user: (a) remove test, (b) relax to proportion test with `custom_relationships`, or (c) fix the data.

3. **`not_null_proportion_multiple_columns` fails**: the test only checks that no column is entirely empty. If the failing column is 100% null, find out why (failed cast, renamed source column, unmatched join) and fix it; if the source genuinely leaves it empty in the tested partition, put it in `ignore_values` and note the reason in the README. If the column has some values, lower `at_least` to the value the failure message suggests — no confirmation needed. **Never set `at_least` to 0**: that disables the test for every column, empty ones included.

4. **`dbt_utils.unique_combination_of_columns` fails**: Report duplicate count. Ask user whether to switch to `custom_unique_combinations_of_columns` with a tolerance.

5. **Other failures**: Report full test output and SQL. Propose a fix but ask before implementing.

## Step 5 — Data quality spot-checks

Beyond dbt tests, run these BigQuery checks:

1. **Row count by partition**: confirm monotonic growth, flag missing years/states
2. **Null proportion per column**: flag columns with >50% nulls not marked as nullable
3. **Referential integrity against known directories**: spot-check `id_municipio`, `sigla_uf` coverage

## Step 6 — Report

```text
=== VALIDATION COMPLETE: <slug> ===
Models:  X passed, Y failed
Tests:   X passed, Y failed

Failures requiring attention:
  ✗ <test_name> on <model>.<column>: <description>
    Proposed fix: <fix>

Data quality notes:
  <any anomalies found>
```

If all tests pass, confirm with:
```text
All tests passing. Ready for metadata registration.
```
