# Metadata Schema

Reference for all agents that register or update metadata in the Data Basis backend.

## MCP server

All backend operations use the `mcp__databasis__*` MCP tools. Never write raw HTTP requests. Always call `mcp__databasis__auth` first (or rely on auto-auth) before any other MCP tool.

## Environment

| env | Backend URL | GCP project |
|-----|-------------|-------------|
| dev | `development.backend.basedosdados.org` | `basedosdados-dev` |
| prod | `backend.basedosdados.org` | `basedosdados` |

Default: `dev`. Only switch to `prod` after explicit user approval.

## Dataset status lifecycle (publish dev/staging pre-promotion; prod only post-merge)

**Create a dataset with `status_id = status.under_review`** on registration. `under_review` hides the dataset from the **production** frontend, so metadata registered before the onboarding PR merges (with prod cloud tables that do not yet exist) cannot leak publicly.

**On dev/staging, publish the dataset before the PR/prod-promotion step.** After the dev/staging metadata is registered and the tables verified, flip the **dev/staging** dataset `status.under_review → status.published` via `create_update_dataset(id=…, status_id=status.published, env=<dev|staging>)` (the wrapper takes every required field, so pass the current values — see "Updates are partial" below). The dev/staging frontend is not the public production site, so this is safe and lets the reviewer see the dataset as it will appear. This is the only pre-merge publish, and only on dev/staging. When extending an already-published dataset, keep it published (and refresh its description if coverage changed).

Flip the **prod** dataset to `status.published` **only after all three hold**:

1. the onboarding **PR is merged** to `main`;
2. the GitHub **table-approve action has run successfully** (it materialises `basedosdados.<gcp_dataset_id>.*` via `dbt --target prod`);
3. the live prod tables **and** metadata are **verified** — row counts match, cloud tables resolve, `get_dataset(slug, env="prod")` shows the expected shape.

The **prod** publish is one call: `create_update_dataset(id=<dataset_id>, …, status_id=status.published, env="prod")` (the wrapper takes every required field, so pass the current values — see "Updates are partial" below). Do this as a **separate post-merge action**, never inside the onboarding PR (the dev/staging publish already happened pre-promotion). Tables are gated by the dataset's status, so they may stay `status.published`; flipping the dataset publishes everything in one step.

## ID resolution (always run first)

Before registering any metadata, resolve all reference IDs with:

```
mcp__databasis__discover_ids(env=<env>)
```

This returns IDs for: `status`, `bigquery_type`, `entity`, `license`, `availability`, `organization`, `theme`, `tag`, `entity_category`, `language`, `measurement_unit_category`.

**Never hardcode IDs or guess slugs.** IDs differ between dev and prod.

For individual lookups: `mcp__databasis__lookup_id(env=<env>, slug=<slug>, type=<type>)`

## Operation sequence

### Once per dataset

1. `get_dataset(slug, env)` — check if dataset exists; get existing IDs
2. `get_authenticated_account(env)` — get current user ID for `publishedBy`/`dataCleanedBy`
3. `get_raw_data_sources(dataset_slug, env)` — check for existing raw source IDs
4. `create_update_dataset(...)` — create or update dataset record
5. `create_update_raw_data_source(...)` — one call per raw source

### Per table (repeat for each)

6. `create_update_table(...)` — create table record (without `raw_data_source_ids`)
7. `create_update_observation_level(...)` — one call per entity level
8. `reorder_observation_levels(...)` — if human specifies order
9. `upload_columns_from_sheet(...)` — bulk upload columns from architecture Google Sheet (or `bulk_upsert_columns` with `columns_json`, which needs no Google Sheet)
10. `update_column(...)` — per-column follow-up for `is_partition`, `is_primary_key`, EN/ES descriptions, **and linking each identifying column to its observation level** (see "Observation-level column linking" below)
10b. **Mark `coverage_entity` on the temporal columns** — `year` first, then `month`/`quarter`/`bimester` (or `date` alone). Required for every table with a time dimension; see "`coverage_entity`" below
11. `create_update_cloud_table(...)` — link to BigQuery table
12. `create_update_coverage(...)` — coverage for area "br" (see `is_closed` below)
13. `create_update_datetime_range(...)` — temporal range
14. `create_update_update(...)` — update frequency/lag record
15. `create_update_table(...)` again — link `raw_data_source_ids` (deferred update)

### After all tables

16. `reorder_tables(...)` — if human specifies order

## `create_update_dataset` fields

| Field | Type | Notes |
|-------|------|-------|
| `slug` | string | Bare slug (e.g. `cnuc`, NOT `br_mma_cnuc`) |
| `name_pt/en/es` | string | Dataset display names (all 3 languages) |
| `description_pt/en/es` | string | 1–3 sentences, technical, no bullet lists |
| `organization_ids` | list | From `discover_ids` using org slug(s) |
| `theme_ids` | list | From `discover_ids` |
| `tag_ids` | list | **Always scan, choose, and attach — do not leave empty.** See "Choosing tags" below |
| `status_id` | string | **`status.under_review` on creation**; publish on dev/staging pre-promotion, prod only post-merge (see "Dataset status lifecycle" above) |
| `id` | string | Pass when updating an existing record |

## Choosing tags (do not leave empty)

Every dataset must carry tags — several recent onboardings shipped with none, which hurts discoverability on the site. Never default `tag_ids` to `[]`.

1. **Scan** the existing tag vocabulary: `discover_ids(env=<env>, keys=["tag"])` returns `{slug: id}` for every tag (there are ~800 — a broad, well-populated vocabulary).
2. **Choose** the tags that genuinely describe the dataset — its subject, entity/grain, and source domain (e.g. for PGFN active debt: `debt`, `debtor`, `tax`, `revenue-collection`, `public-finance`, `federal`, `social_security`). Match on meaning, not exact string; prefer 4–8 specific tags over one vague one. Almost always an appropriate existing tag exists — use it rather than creating a near-duplicate.
3. **Do not tag metadata that is already captured elsewhere.** Tags exist for subject matter, not to duplicate fields the dataset already carries as structured metadata. In particular, never create or attach a tag for:
   - **Area / place names** — country, state, region, city (e.g. `mexico`, `sao-paulo`, `brazil`). Geographic coverage is the `Coverage`/`area` metadata; the frontend already facets on it.
   - **Themes, or words derived from them** — a theme's own name or a near-synonym (e.g. `geografia`/`geography`, `economia`/`economics`) when it merely restates a `theme_id` already attached. Themes are their own metadata field.
   - **Organization / source names** already recorded as the dataset's organization.

   Prefer existing tags describing the *content* (what the data measures, its entity, its domain) over any tag that mirrors another metadata field.
4. **Only if no existing tag fits**, create the missing one — but **flag every new tag to the user.** Before (or as) you create them, list the proposed new tags (slug + trilingual names) so the user can veto or correct them; you may proceed without waiting for a reply, and the user can adjust after the fact. Use `create_update_tag(slug=<slug>, name_pt=…, name_en=…, name_es=…, env=<env>)` and the returned id, subject to:
   - **Slug is always English**, `kebab-case`, lowercase (e.g. `revenue-collection`, not `arrecadacao`). Check for a synonym first (e.g. `covid19` vs `covid-19` already both exist — do not add a third).
   - **Names are translated and lowercase** in all three languages (`name_pt`, `name_en`, `name_es`), except that **acronyms stay uppercase** (e.g. `name_en="tax"`, but `name_en="GDP"`, `name_pt="PIB"`).
5. **Attach** all chosen ids via `tag_ids` on `create_update_dataset`, then verify with `get_dataset` (tags are M2M — see Known issues).

Resolve tags **per backend**: ids differ across dev/staging/prod, so re-scan (and re-create any approved new tag) on prod before attaching there. When updating an already-published dataset to add tags, pass the **full** `tag_ids` list (existing + new). Treat any M2M field you send as replacing the stored list — that it appends has never been verified.

## `create_update_table` fields

| Field | Type | Notes |
|-------|------|-------|
| `slug` | string | Table slug |
| `name_pt/en/es` | string | All 3 languages |
| `description_pt/en/es` | string | 1–3 sentences |
| `dataset_id` | string | From dataset step |
| `status_id` | string | `status.published` — tables are gated by the dataset's `under_review` status, so they may stay published (see "Dataset status lifecycle") |
| `published_by_ids` | list | Authenticated account ID |
| `data_cleaned_by_ids` | list | Authenticated account ID |
| `auxiliary_files_url` | string | Public URL of the table's auxiliary-file bundle. See `auxiliary-files` for what belongs in one and the GCS path convention. Must be served from `gs://basedosdados-public`; the data-lake buckets are requester-pays and return HTTP 400 to anonymous visitors |
| `id` | string | Pass when updating |

Do **not** pass `raw_data_source_ids` in the initial creation — link them in the deferred update (step 15).

## `upload_columns_from_sheet` fields

| Field | Notes |
|-------|-------|
| `table_id` | Table ID from step 6 |
| `architecture_url` | Google Sheets URL for this table's architecture |
| `observation_levels` | JSON string: `{"col_name": "<ol_id>", ...}` |
| `env` | Current env |

Note: `directoryPrimaryKey` is silently skipped in dev if the directory dataset is absent. This is expected behavior.

## `update_column` fields (per-column follow-up)

Only set these fields — do NOT re-set fields already handled by `upload_columns_from_sheet`:

| Field | Notes |
|-------|-------|
| `column_id` | From upload response |
| `column_name` | Column name |
| `table_id` | Table ID |
| `is_partition` | `True` for partition columns |
| `is_primary_key` | `True` **only in directory tables** (`br_bd_diretorios_*`). Leave `False` everywhere else — see rule below. |
| `description_en` | Translated from Portuguese |
| `description_es` | Translated from Portuguese |

### Primary keys: directory tables only

`is_primary_key = True` is reserved for the key column(s) of **directory tables** (datasets under `br_bd_diretorios_*`). In every non-directory table (i.e. ordinary data tables), **no column may have `is_primary_key = True`** — not even the columns that form the logical key (`ano`, `sigla_uf`, `id_municipio`, `country_iso3_code`, `age`, etc.).

In a data table, a column's relationship to a key is expressed **only** through its `directoryPrimaryKey` link (the directory column it references), set via the `directory_column` field in the architecture sheet / `upload_columns_from_sheet`. Columns with no directory (e.g. `age`, `age_group` when no age directory exists) simply carry neither `is_primary_key` nor a directory link.

Uniqueness of the logical key is still enforced separately in dbt (`dbt_utils.unique_combination_of_columns`); that is independent of the backend `is_primary_key` flag.

## Observation-level column linking (do not skip — otherwise the site shows "Não informado")

Each observation level must be linked to the column(s) that identify it, or the frontend renders the level's columns as **"Não informado"**. The link is a per-column FK (`Column.observationLevel`), set one of two ways:

- **`upload_columns_from_sheet`** accepts an `observation_levels` argument — a JSON map `{"<column_name>": "<observation_level_id>", ...}` that links columns as they are uploaded.
- **`bulk_upsert_columns` does NOT link observation levels.** When you register columns with `columns_json`, you must link them in a **separate `update_column` call per identifying column**: `update_column(column_id, column_name, table_id, observation_level_id=<OL id>)`.

Link exactly the grain columns — the geographic id column to its geographic OL, the year column to the year OL, the party column to the party OL, and so on. Look up the OL ids from `get_dataset` (each table's `observation_levels[].id` with `entity_slug`).

**Caveat:** `update_column`'s boolean args default to `False`, so a bare call **clobbers** `is_partition` / `is_primary_key`. When linking an OL on a column that is also a partition or primary key, re-pass those flags in the same call (e.g. `is_partition=True` on `year`, `is_primary_key=True` on a directory key column).

## `coverage_entity` — mark the temporal columns (do not skip)

The backend is the single source of truth for a table's coverage spec. Nothing in
`pipelines` declares it any more: `register_table_materialization_task` calls
`coverage_from_backend(dataset_id, table_id)`, which reads the `coverageSpec` GraphQL
query. That query derives everything from records registered in this step sequence:

| Field | Derived from |
|---|---|
| `coverageColumns` | the table's columns with `Column.coverage_entity` set |
| `dateColumnKind` | the set of entities marked: `date`, `year`, `year_month`, `year_quarter`, `year_bimester` |
| `tier` | the table's `Coverage` records (`is_closed`): `all_free` (free only), `part_bdpro` (free + pro), `all_bdpro` (pro only) |

Both paths that register a materialization go through it: the recurring pipeline's
`build_and_promote` **and** the `table-approve` action on merge (which triggers
the same `build_and_promote` deployment). So this applies to every new table with a time
dimension, with or without a pipeline.

### What to mark

`Column.coverage_entity` is an FK to `Entity`, limited to the `datetime` category. Mark
the column(s) that carry the table's temporal grain, and nothing else:

| Table grain | Columns to mark (Portuguese / English names) |
|---|---|
| annual | `ano` / `year` → `year` |
| monthly | `ano` → `year`, `mes` → `month` |
| quarterly | `ano` → `year`, `trimestre` → `quarter` |
| bimonthly | `ano` → `year`, `bimestre` → `bimester` |
| daily | `data` / `date` → `date` |

Only these combinations are valid: `date` alone, `year` alone, or `year` plus one of
`month`/`quarter`/`bimester`. Each entity can be used once per table. A table with no
time dimension (a `dicionario`, a snapshot directory) gets no mark.

### What happens if you skip it

| State | `tier` | Effect |
|---|---|---|
| temporal columns not marked | `non_historical` | the materialization only updates `Table.Update.latest` from the BigQuery last-modified time. The `DateTimeRange`s never move, and a table that should be `part_bdpro` never gets its Row Access Policies — **silently** |
| marked, but no `Coverage` yet | `""` | `coverage_from_backend` raises (`tem coverage_entity marcado no backend, mas nenhuma Coverage cadastrada ainda`) |
| no `CloudTable` with that `gcp_dataset_id`/`gcp_table_id` | — | `coverage_from_backend` raises (`Backend não tem coverageSpec`) |

`register_table_materialization_task` no longer needs `coverage=`. The argument remains
only as a manual override; do not pass a hand-built `CoverageSpec` from a flow.

### How to mark it

The databasis MCP `update_column` does not expose `coverage_entity` yet. Use one of:

- **Django admin**: set **Coverage entity** on the column. The table's admin page then
  lists the marked columns under its coverage columns field. Say in the report that you
  did it through the admin.
- **GraphQL**: the generic `CreateUpdateColumn` mutation already accepts `coverageEntity`,
  an `Entity` id. Resolve it with `discover_ids(env=<env>, keys=["entity"])` (slugs
  `year`, `month`, `quarter`, `bimester`, `date`); ids differ between dev and prod.

  ```graphql
  mutation($input: CreateUpdateColumnInput!) {
    CreateUpdateColumn(input: $input) {
      errors { field messages }
      column { id name coverageEntity { slug } }
    }
  }
  ```

  with `input: {id: <column_id>, name: <column_name>, table: <table_id>, coverageEntity: <entity_id>}`.

**Order matters for two-column tables.** The mutation saves one column at a time and
`Column.clean()` validates the combination on every save. Mark **`year` first**, then
`month`/`quarter`/`bimester`: `{year}` and `{year, month}` are valid, `{month}` alone is
not, so marking `mes` before `ano` is rejected.

Do it on **every backend the table is registered in** — dev in step 9, prod in step 10.
The `table-approve` run on merge reads the **prod** backend.

### Verify

Query `coverageSpec` and check the result matches the table:

```graphql
query($datasetId: String!, $tableId: String!) {
  coverageSpec(datasetId: $datasetId, tableId: $tableId) {
    tier
    dateColumnKind
    coverageColumns { name entity }
  }
}
```

`datasetId`/`tableId` are the GCP ids (`br_ibge_ipca`, `mes_brasil`). Expected for a
monthly paywalled table: `tier="part_bdpro"`, `dateColumnKind="year_month"`,
`coverageColumns=[{ano, year}, {mes, month}]`. A temporal table returning
`non_historical` has not been marked.

### CI enforces it (`check-metadata` label)

`.github/workflows/scripts/check_metadata.py` runs this query for every model the PR
touches. Everything it decides comes from the backend; nothing is declared in the repo.
A table is **temporal** when any of its Coverages has a `DateTimeRange`:

| Backend state | Result |
|---|---|
| column(s) marked with `coverage_entity` and a `Coverage` registered | passes |
| column(s) marked, no `Coverage` | **fails** |
| nothing marked, `DateTimeRange` registered | **fails** — it has temporal coverage but nothing keeps it up to date |
| nothing marked, no `DateTimeRange` (dictionary, atemporal directory) | passes |

The check does not look at column names (a temporal column can be called anything:
`data_carga`, `ano_competencia`…) and never suggests which column to mark — that is the
call of whoever knows the table (a table may have `semestre` and still not have it in
its coverage). A table with no time dimension should have no `DateTimeRange`; if one was
registered by mistake, remove it instead of marking a column.

## `create_update_cloud_table` fields

| Field | Notes |
|-------|-------|
| `table_id` | Table ID |
| `gcp_project_id` | `basedosdados-dev` (dev) or `basedosdados` (prod) |
| `gcp_dataset_id` | Full GCP dataset ID (e.g. `br_mma_cnuc`) |
| `gcp_table_id` | Table slug |
| `id` | Pass when updating |

## `create_update_coverage` — `is_closed` is the free/pro split

`Coverage.is_closed` marks whether the coverage describes open or BD Pro data. The
polarity is counterintuitive:

| Coverage | `is_closed` | Meaning |
|----------|-------------|---------|
| free | `False` (default) | Open/public data |
| pro | `True` | BD Pro data — drives `Table.contains_closed_data`, the site's Pro badge |

A fully public table has **one** coverage (`is_closed=False`). A table paywalling a
rolling window has **two** — free *and* pro — each with its own `DateTimeRange`. Omit
the argument on routine updates: it leaves the stored value untouched, so a metadata
edit cannot silently un-paywall data.

Two things that are easy to miss:

- **Set `is_closed` on the `DateTimeRange` as well**, matching its Coverage. They are
  separate fields on separate records; the pro range needs `is_closed=True` on both.
- **The free and pro ranges must not overlap.** Free ends at `free_end` *inclusive*,
  so pro starts the **next** period — free `1913-01..2025-12`, pro `2026-01..2026-06`,
  never `2025-12..2026-06`.

**The Coverage records are the tier.** `coverageSpec.tier` is derived from which
coverages exist — free only is `all_free`, free + pro is `part_bdpro`, pro only is
`all_bdpro`. There is no tier to set anywhere else; to paywall a table, create the pro
Coverage. For the pipeline side (rolling window, Row Access Policies), see the
"BD Pro rolling window" section of `prefect-pipeline-conventions`.

## `create_update_datetime_range` fields

| Field | Notes |
|-------|-------|
| `coverage_id` | From coverage step |
| `start_year` | Integer |
| `end_year` | Integer or null if ongoing |
| `start_month` / `end_month` | 1–12 — **required for monthly (and daily) tables** |
| `start_day` / `end_day` | 1–31 — **required for daily tables** |
| `interval` | 1 for annual |
| `is_closed` | `False` unless series has ended |

### Match the range's granularity to the table's

**A monthly table needs months; a daily table needs months and days.** Year-only is
correct *only* for genuinely annual tables. Registering a month-granular table with
year-only bounds understates its coverage and renders wrong on the site — e.g.
`us_bls_cpi.monthly` spans `1913-01..2026-06` but was first registered as
`1913..2026`, losing both endpoints' months.

Read the real min/max from the **data**, not from the table's year partitions. A day
requires a month and a month requires a year, on each side independently.

Correct shape for a monthly table (cf. `br_ibge_ipca.mes_brasil`, free
`1979-12..2025-11`):

```
start_year=1913, start_month=1, end_year=2026, end_month=6
```

## Update and Poll — three records, three meanings

`Update` hangs off **either** a table **or** a raw data source, and they mean different
things. `Poll` hangs off the raw data source. A dataset with a recurring pipeline needs
**all three**; a one-off dataset needs only the table Update.

| Record | Anchor | `latest` means | Written by |
|--------|--------|----------------|------------|
| `Update` | table | When **we** last refreshed the table (wall clock) | `register_table_materialization_task`, or by hand at onboarding |
| `Update` | raw data source | What the **source** last published — its **max coverage date**, e.g. `2026-06-01` for June data | `commit_source_update_task` |
| `Poll` | raw data source | When we last **looked** at the source (wall clock), whether or not it had anything new | `poll_source_for_update_task` |

The distinction that matters: **the source Update is a coverage date, the table Update
and the Poll are wall clocks.** Putting today's date on the source Update says the
publisher released data today, which is almost never true.

"Did they release anything new?" is not a boolean field — it is `Poll.latest` (when we
looked) versus `RawDataSource.Update.latest` (what they had). A Poll newer than the
source Update means we checked and found nothing new.

Reference (`br_ibge_ipca`, and now `cpi`):

```
Table.Update          entity=month  frequency=1  lag=1     latest=2026-07-17  (wall clock)
RawDataSource.Update  entity=month  frequency=1  lag=None  latest=2026-06-01  (coverage date)
RawDataSource.Poll    entity=day    frequency=1            latest=2026-07-17  (wall clock)
```

`frequency` is how many `entity` units between releases (1 + `month` = monthly). `lag` is
the publication delay in the same units (CPI for month M lands in M+1, so `lag=1`);
source-anchored Updates conventionally leave it unset.

Pass exactly one of `table_id` / `raw_data_source_id` to `create_update_update`.

## `create_update_update` — `latest` semantics

**Table-anchored Update:** `latest` is **when the table was last updated at Data Basis** —
not the max date in the raw data. Set it to **today's date** (when the onboarding or update
is performed). Never derive it from the data's temporal coverage or the raw source's
extraction date.

**Source-anchored Update:** the opposite — `latest` is exactly the **max coverage date of
the raw source** (`2026-06-01` for June data). Today's date here would claim the publisher
released data today.

> **Caveat for datasets with a recurring pipeline.** `poll_source_for_update` compares the
> source's max coverage date against **`Table.Update.latest`** — a coverage date against a
> wall clock. Setting `Table.Update.latest` to today at onboarding can therefore make the
> poll return "no new data" until the source's coverage overtakes that timestamp, so the
> pipeline runs green while ingesting nothing. See `project_metadata_update_latest_semantics`;
> the read/write split (poll reads Table.Update, commit writes RawDataSource.Update) is a
> known open bug, not something to work around per dataset.

## Reading many records: `first: N` silently truncates

Backend GraphQL list queries cap the page and **do not tell you**. `allRawdatasource(first: 400)`
returns exactly 400; `first: 1500` returns exactly 1500 — both with `pageInfo.hasNextPage: True`
— and `first: 3000` errors. The real total was 1603. A survey written the obvious way reports a
confidently wrong number, and the number *looks* plausible.

Whenever you count or audit across records, **cursor-paginate and assert you reached the end**:

```graphql
query($after: String) {
  allRawdatasource(first: 500, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node { id } }
  }
}
```

Loop until `hasNextPage` is false, passing `endCursor` as `after`. If a count is round or equal
to your `first`, treat it as truncated until proven otherwise.

## Known issues

**M2M fields (organizations, themes, tags, raw_data_source_ids):** These are Django ManyToManyFields. Pass them and verify with `get_dataset` after saving. If they appear empty despite being passed, it is a backend deployment issue — note and continue; do not retry indefinitely.

**Deferred raw_data_source linking:** Always link raw data sources in a second `create_update_table` call (step 15), after all raw sources exist. The wrapper takes every required field, so pass the current values; `raw_data_source_ids` is M2M, so pass the full list.

**Updates are partial.** A `CreateUpdate<Model>` mutation with an `id` only writes the fields in its input; fields you leave out are not touched (verified in prod on 2026-11-23: `CreateUpdateTable` and `CreateUpdateDataset` with only `{id, status}`, and `CreateUpdateUpdate` without `lag`, kept every other field, M2M included). What does overwrite data:

- a field sent explicitly as `null`/empty;
- an M2M field you send (tags, themes, organizations, `publishedBy`, `rawDataSource`) — treat it as replacing the stored list and send the full list (not verified either way; omitting it leaves it untouched);
- the MCP **wrappers**, which send every argument they take, defaults included (`update_column`'s booleans default to `False`; `create_update_table`/`create_update_dataset` always send name, slug, status and the M2M lists). That is a property of the wrapper, not of the API.

For a one-field change (a status flip, nulling an `Update`'s entity), call the mutation directly with only that field — `_mut("CreateUpdateTable", {"id": <id>, "status": <status_id>}, "table { status { slug } }", env=…)` from `databasis_mcp.gql` — and check the returned value. No need to re-read and diff every other field.

## Description writing guidelines

- Be technical: state what the data contains, the source system, the entity level, and the time period.
- Prefer direct translation from raw data source documentation.
- Format: 1–3 sentences per entity. No bullet lists.
- Translate Portuguese descriptions to English and Spanish using domain knowledge of Brazilian public administration and statistics.
- **Column** descriptions must not end with a period (trailing full stop) in any language — see `data-basis-style.md`. Dataset/table descriptions (full sentences) are unaffected.

## Verification after dev registration

After completing all dev steps, output:

```text
=== METADATA REGISTRATION COMPLETE (env=dev) ===
Dataset: <slug> (id=<id>)
Tables: ✓ <table_slug> — N OLs, N columns, coverage_entity (<dateColumnKind> / <tier> from coverageSpec), cloud table, coverage, update
Next: verify at https://development.basedosdados.org/dataset/<slug>
```
