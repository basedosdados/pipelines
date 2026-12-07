# Architecture Tables on Google Drive

Reference for every agent that reads, creates or updates architecture tables
(`architecture`, `context`, `metadata`, `cleaner`). What goes *inside* a sheet
(columns, types, descriptions) is in `data-basis-style`; this rule says where the
sheets live, in what format, and how to reach them.

## Where they live

All architecture tables live under one root folder on the shared Drive:

```text
https://drive.google.com/drive/folders/1OYYGPFPW6WuXNInxzitrX2iQuw2L_8xk
```

(folder id `1OYYGPFPW6WuXNInxzitrX2iQuw2L_8xk`), one sheet per table, at:

```text
<root>/<gcp_dataset_id>/extra/architecture/<table_id>
```

e.g. `<root>/br_inep_saeb/extra/architecture/aluno_ef_9ano`.

- The folder is named after the **GCP dataset id** (`br_inep_saeb`), not the bare
  slug, and the sheet after the **table id** (`aluno_ef_9ano`), with no extension.
- **Look before you create.** Search the root for `<gcp_dataset_id>/`, then
  `extra/`, then `architecture/`, and reuse what exists. Drive allows two folders
  with the same name side by side, so creating blindly leaves duplicates that
  split the architecture across folders.
- If a sheet for the table already exists, **read and update it** — do not create
  a second one. Its URL may already be registered in the backend.
- **Check placement after creating.** A new sheet lands in the root of My Drive
  unless it is created in, or moved to, a folder. Read its parent folder and
  confirm it is the `architecture/` folder's id (move it there if not) before
  writing rows.

### Sheets in the old folder

Before this rule, architecture tables were saved under
`Base dos Dados - Geral/Dados/Conjuntos/<slug>/architecture/`. Before creating a
sheet, search there too (by table id) and migrate what you find:

- **Native Google Sheet** → **move** it into
  `<gcp_dataset_id>/extra/architecture/` and rename it to `<table_id>`. A move
  keeps the file id, so its URL — possibly already registered in the backend —
  stays valid. If the move is not permitted, reuse the sheet where it is and tell
  the user; do not create a copy.
- **`.xlsx` or `.csv` file** → create a native Google Sheet at the new path from
  its contents, leave the old file untouched, and report both locations to the
  user.

Never end up with two live sheets for the same table.

## Format: native Google Sheets, never CSV or xlsx

Every architecture table is a **native Google Sheet**
(`application/vnd.google-apps.spreadsheet`). Do not upload a `.csv` or `.xlsx`
file and leave it as is: a file stored as CSV/xlsx on Drive has no
`docs.google.com/spreadsheets/d/<id>` URL, cannot be edited in place by the team,
and is not what `upload_columns_from_sheet` expects.

- Create the spreadsheet with the Sheets connector and write the rows into it, or
  upload with conversion to Google Sheets.
- After creating it, confirm the file's mime type is
  `application/vnd.google-apps.spreadsheet` and its URL has the form
  `https://docs.google.com/spreadsheets/d/<id>/...`.
- The header row is the architecture schema from `data-basis-style`, in that
  order (`name`, `bigquery_type`, `description`, …).

Local CSV copies (e.g. `models/<ds>/code/architecture/*.csv`, read by recurring
pipelines) are exports of the sheet. The sheet on Drive is the source of truth;
update it first and re-export.

## MCP setup: the claude.ai Google Drive and Google Sheets connectors

Agents reach Drive through the **claude.ai connectors** — *Google Drive* and
*Google Sheets* — signed in with your own `@basedosdados.org` account. There is
no local MCP server to install.

1. Make sure your Google account has **edit access** to the root folder above.
2. In Claude Code, run `/mcp`, pick **claude.ai Google Drive** and authenticate
   in the browser with your `@basedosdados.org` account. Repeat for
   **claude.ai Google Sheets**.
   If they are not listed, enable them on claude.ai under the connectors
   settings, logged in with the same account as Claude Code, and run `/mcp`
   again.
3. Check that the tools loaded: they are named `mcp__claude_ai_Google_Drive__*`
   and `mcp__claude_ai_Google_Sheets__*`. Before authentication, only
   `authenticate` / `complete_authentication` exist under those names.

If the connectors are not authenticated, **stop and ask the user to do step 2.**
Do not fall back to saving the architecture only on disk, and do not report a
Drive URL you have not created and read back.

If the `google-workspace` skill is available in the session, load it before the
first call that creates or changes a Google file.

## What to hand downstream

The `architecture` agent returns, per table, the sheet's
`https://docs.google.com/spreadsheets/d/<id>` URL. Those URLs are what
`metadata` passes to `upload_columns_from_sheet` as `architecture_url` (see
`metadata-schema`) and what `cleaner` reads the schema from.

## Checklist

- [ ] Connectors authenticated (`mcp__claude_ai_Google_Drive__*` and `mcp__claude_ai_Google_Sheets__*` available)
- [ ] Folders `<gcp_dataset_id>/extra/architecture/` reused if present, created once if not
- [ ] Old `Conjuntos/<slug>/architecture/` folder checked; sheets there moved, not duplicated
- [ ] Each new sheet's parent folder confirmed as `architecture/`
- [ ] One sheet per table, named `<table_id>`
- [ ] Every sheet is a native Google Sheet, not CSV or xlsx
- [ ] Each sheet URL read back and reported
