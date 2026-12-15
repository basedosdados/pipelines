# Dataset README

Reference for every agent that creates or changes a dataset (onboarding, cleaning,
dbt, pipeline, PR). The full standard is the team manual page
[README do conjunto](https://basedosdados.github.io/manual-equipe-dados/dados/referencia/readme-do-conjunto/);
read it before writing a README.

## Where it lives

- **`models/<dataset_id>/README.md`**, for every dataset, with or without a Prefect
  pipeline. `pipelines/datasets/<dataset_id>/` has **no** README.
- **One README per dataset.** Shared code (`pipelines/shared/<name>/`) keeps its own
  README; the dataset README links to it instead of repeating it.
- **Language:** Portuguese. International datasets may use English, with the same
  section structure.

## When it is required

Every PR that **creates a dataset or changes its treatment** (cleaning code, `.sql`,
tests, dictionary) must add or update the README. Existing READMEs move to the
standard when their dataset is touched.

## How to write it

Start from the template:

```bash
cp .claude/templates/README_conjunto.md models/<dataset_id>/README.md
```

- Keep the section titles exactly as in the template, in the same order — reviewers
  and `grep` rely on them.
- A required section (marked `*` in the template) that does not apply keeps its title
  and one line saying why. An optional section that does not apply is deleted.
- Write the **current state**, not the history: what changed and when lives in git
  and in the PR.
- Every claim about the data carries a number and a date ("0.0013% of 2024 rows",
  not "a few rows").
- Record in **Tratamento** every transformation that changes a value or the shape of
  the source data: what, where, why, which of the four allowed modification types it
  falls under (or why it is an exception), discarded alternatives and since when.
- Record in **Testes** only the deviations from the mandatory dbt tests, each with
  the measurement that justifies it.
- Record in **Como o pipeline funciona** what `check_update` reads at the source and
  what it compares against in the backend, plus only what deviates from the standard
  flow, with the reason: non-default `dump_mode`, derived tables, incremental model,
  pod resources above default, whether rerunning a period replaces or duplicates,
  dependencies on other datasets, tables loaded outside the flow, Python checks that
  fail the flow, and source access that needs a proxy, secret or credential.
- Record in **Problemas conhecidos da fonte** each source problem with its
  measurement and, when there is one, the LAI request and its `pedido-lai` issue.

## Checklist

- [ ] README at `models/<dataset_id>/README.md`, none under `pipelines/datasets/<dataset_id>/`
- [ ] Section titles and order match `.claude/templates/README_conjunto.md`
- [ ] Every treatment change in this PR is in **Tratamento**
- [ ] Every test deviation in this PR is in **Testes**, with its measurement
- [ ] Numbers carry the date of the measurement
