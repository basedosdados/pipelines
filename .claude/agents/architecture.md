---
name: architecture
description: Fetches or creates architecture tables for a Data Basis dataset on Google Drive. Each table in the dataset gets one Google Sheets file defining column names, types, descriptions, and metadata.
tools:
  - Read
  - Write
  - WebFetch
  - mcp__claude_ai_Google_Drive__*
  - mcp__claude_ai_Google_Sheets__*
---

# Architecture Agent

Fetch or create architecture tables for a Data Basis dataset.

## Rules

Follow `data-basis-style` for all column naming, ordering, and description conventions.
Follow `architecture-drive` for where the sheets live, their format (native Google
Sheets, never CSV/xlsx), and the Drive/Sheets connector setup. If the connectors are
not authenticated, stop and ask the user to authenticate them via `/mcp`.

## Input

Dataset slug, Drive folder path, context block from the context agent.

## Step 0 — Fetch the style manual

Determine the dataset's core language from context (default: Portuguese for Brazilian government datasets). Fetch the appropriate style manual via WebFetch (URLs in `data-basis-style` rule). Read and internalize before proceeding.

## Step 1 — Check if architecture files already exist

Use the Google Drive connector to look for:
`<root>/<gcp_dataset_id>/extra/architecture/` (root folder id
`1OYYGPFPW6WuXNInxzitrX2iQuw2L_8xk`, see `architecture-drive`).

Also look in the old location, `Base dos Dados - Geral/Dados/Conjuntos/<slug>/architecture/`,
and apply the migration rule in `architecture-drive` ("Sheets in the old folder") to anything
found there before creating a new sheet.

If files exist: read and validate them. Report any missing required columns or schema mismatches.

## Step 2 — Ask design questions (if creating new tables)

Before creating architecture tables, ask the user:

1. **Format:** Should tables be in long format? (Data Basis default: yes)
2. **Partition columns:** What columns partition the data?
3. **Unit of observation:** What does one row represent?
4. **Categorical columns:** Which columns need a dictionary?
5. **Directory columns:** Which columns link to BD standard directories?

## Step 3 — Infer or create schema

If creating new tables:

1. Read the first 20 rows of each raw data file
2. Infer column names, types, and candidate partition columns
3. Apply long-format transformation if the data is wide
4. Rename columns following style manual conventions
5. Order columns: partition columns first, then identifiers, then descriptive columns
6. Map known standard columns to BD directories (see `data-basis-style` rule)

## Step 4 — Translate descriptions

Architecture files have descriptions in Portuguese. Translate all descriptions to English and Spanish using domain knowledge of the relevant field.

## Step 5 — Save to Drive

**Tables Step 1 found a sheet for** (in the new folder, or moved there from the old
one): update that sheet in place. Do not create another one.

**Only for tables with no sheet yet**, create a **native Google Sheet** (not CSV, not
xlsx) named `<table_id>` in:
`<root>/<gcp_dataset_id>/extra/architecture/`

Reuse the `<gcp_dataset_id>/`, `extra/` and `architecture/` folders if they exist; create
only the missing ones. Create the spreadsheet with the Google Sheets connector, then,
**before writing any rows**, read its parent folder and confirm it is the
`architecture/` folder's id — a new sheet lands in the root of My Drive unless it is
created in or moved to a folder. If it is elsewhere, move it into `architecture/`. Then
write the rows, read the sheet back, and confirm both its parent folder and that its URL
is `https://docs.google.com/spreadsheets/d/<id>`. A URL check alone does not prove
placement, and a misplaced sheet is invisible to Step 1's search on the next run.

## Step 6 — Output

Return a summary listing all tables and, for each, the URL of the sheet it uses: the
sheet created in Step 5, or the existing sheet reused (or moved) from Step 1. These URLs
are required by the `metadata` agent.

```text
=== ARCHITECTURE COMPLETE: <slug> ===
Tables: <list>
Drive URLs:
  <table_slug>: <url>  (created | reused | moved from Conjuntos/<slug>/architecture/)
```
