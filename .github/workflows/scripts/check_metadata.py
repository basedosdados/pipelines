import difflib
from argparse import ArgumentParser
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import basedosdados as bd
import pandas as pd
import requests

_TYPE_ALIASES: dict[str, str] = {
    "boolean": "bool",
    "integer": "int64",
    "int": "int64",
    "float": "float64",
}

API_URL = "https://backend.basedosdados.org/api/v1/graphql"

# The backend caps every connection at 100 records and truncates silently when
# `first` is omitted, so columns must be fetched in pages of at most 100.
_PAGE_SIZE = 100


def _graphql(query: str, variables: dict[str, Any]) -> dict[str, Any]:
    response = requests.post(
        API_URL,
        json={"query": query, "variables": variables},
        timeout=60,
    )
    response.raise_for_status()
    payload = response.json()
    if "errors" in payload:
        raise RuntimeError(f"GraphQL error: {payload['errors']}")
    return payload["data"]


class MissingCloudTableError(RuntimeError):
    """
    Raised when the backend has no cloud table for a dataset/table pair.

    Without a cloud table neither the columns nor the coverage of the table can
    be looked up, so `validate_table_metadata` reports it as an error of that
    table and goes on with the others.
    """


def get_coverage_state(
    dataset_id: str, table_id: str
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """
    Fetch the table's coverage spec and its registered DateTimeRanges.

    Both come from one GraphQL query to the prod backend: `coverageSpec` and
    the DateTimeRanges of every Coverage of the table's cloud table.

    Args:
        dataset_id (str): GCP dataset id, e.g. `br_ms_sinan`.
        table_id (str): GCP table id, e.g. `microdados_violencia`.

    Returns:
        tuple[dict[str, Any] | None, list[dict[str, Any]]]: The coverage spec
        (`tier`, `dateColumnKind` and `coverageColumns`), or None when the
        backend has no cloud table for the pair; and the list of registered
        DateTimeRanges, each with `startYear` and `endYear`, empty when the
        table has none.

    Raises:
        RuntimeError: If the backend answers with a GraphQL error.
        requests.HTTPError: If the backend answers with an HTTP error.
    """
    query = """
    query($datasetId: String!, $tableId: String!) {
        coverageSpec(datasetId: $datasetId, tableId: $tableId) {
            tier
            dateColumnKind
            coverageColumns { name entity }
        }
        allCloudtable(gcpDatasetId: $datasetId, gcpTableId: $tableId) {
            edges { node { table { coverages { edges { node {
                datetimeRanges { edges { node { startYear endYear } } }
            } } } } } }
        }
    }
    """
    data = _graphql(query, {"datasetId": dataset_id, "tableId": table_id})
    ranges = [
        range_edge["node"]
        for cloud_table in data["allCloudtable"]["edges"]
        for coverage in cloud_table["node"]["table"]["coverages"]["edges"]
        for range_edge in coverage["node"]["datetimeRanges"]["edges"]
    ]
    return data["coverageSpec"], ranges


def check_coverage_entity(dataset_id: str, table_id: str) -> str | None:
    """
    Check that a temporal table has its coverage column(s) marked.

    Everything comes from the backend. A table is temporal when it has a
    DateTimeRange registered in any of its Coverages: it then needs column(s)
    marked with `coverage_entity`, or `coverageSpec` reports `non_historical`
    and the coverage and update date are never recomputed on materialization.
    A table with no DateTimeRange (a dictionary, an atemporal directory) has
    no temporal coverage to keep up to date, so it passes unmarked.

    The outcome, by backend state:

    - column(s) marked and a Coverage registered: passes;
    - column(s) marked and no Coverage (`tier` empty): fails;
    - nothing marked and a DateTimeRange registered: fails;
    - nothing marked and no DateTimeRange: passes (atemporal).

    Which columns define the coverage is a decision of whoever knows the
    table, so the message says how to mark them, never which ones.

    Args:
        dataset_id (str): GCP dataset id, e.g. `br_ms_sinan`.
        table_id (str): GCP table id, e.g. `microdados_violencia`.

    Returns:
        str | None: A message describing the problem and how to fix it, or
        None if the table is fine.

    Raises:
        RuntimeError: If the backend answers with a GraphQL error.
        requests.HTTPError: If the backend answers with an HTTP error.
    """
    spec, ranges = get_coverage_state(dataset_id, table_id)
    if spec is None:
        return (
            f"The backend has no coverageSpec for {dataset_id}.{table_id}: "
            "register its cloud table (gcp_dataset_id/gcp_table_id) first."
        )

    if spec["coverageColumns"]:
        if not spec["tier"]:
            marked = ", ".join(
                f"`{c['name']}` ({c['entity']})"
                for c in spec["coverageColumns"]
            )
            return (
                f"{marked} marked with coverage_entity, but the table has no "
                "Coverage registered. Create its Coverage(s): free only for "
                "open data (all_free), free plus pro (is_closed=True) for a "
                "paywalled rolling window (part_bdpro), or pro only "
                "(is_closed=True) for fully paywalled data (all_bdpro)."
            )
        return None

    if not ranges:
        return None

    registered = ", ".join(
        f"{r['startYear']}-{r['endYear'] or 'ongoing'}" for r in ranges
    )
    return (
        "The table has temporal coverage registered in the backend "
        f"(DateTimeRange: {registered}), but no column is marked with "
        f"coverage_entity (coverageSpec.tier = `{spec['tier']}`). Without it "
        "the coverage and update date are never recomputed on "
        "materialization.\n"
        "      Fix: mark the column(s) that define the table's temporal "
        "coverage in the prod backend, through the Django admin (field "
        "'Coverage entity') or the CreateUpdateColumn mutation "
        "(coverageEntity). Valid combinations are date alone, year alone, "
        "or year plus month/quarter/bimester; mark year first.\n"
        "      If the table has no time dimension, its Coverage should not "
        "have a DateTimeRange: remove it."
    )


def get_architecture_table_from_api(
    dataset_id: str, table_id: str
) -> pd.DataFrame:
    """
    Fetch every column of a table from the backend API.

    Columns are fetched in pages of `_PAGE_SIZE`, following the cursor until
    the last page, because the backend truncates connections silently.

    Args:
        dataset_id (str): GCP dataset id, e.g. `br_ms_sinan`.
        table_id (str): GCP table id, e.g. `microdados_violencia`.

    Returns:
        pd.DataFrame: One row per column, with `name`, `bigquery_type` and
        `description`, ordered by the column order registered in the backend.

    Raises:
        MissingCloudTableError: If the backend has no cloud table for the
            dataset/table pair.
        RuntimeError: If the backend answers with a GraphQL error.
    """
    table_query = """
    query($gcpDatasetId: String!, $gcpTableId: String!) {
        allCloudtable(gcpDatasetId: $gcpDatasetId, gcpTableId: $gcpTableId) {
            edges { node { table { _id } } }
        }
    }
    """
    edges = _graphql(
        table_query, {"gcpDatasetId": dataset_id, "gcpTableId": table_id}
    )["allCloudtable"]["edges"]
    if not edges:
        raise MissingCloudTableError(
            f"No cloud table {dataset_id}.{table_id} registered in {API_URL}, "
            "so neither its columns nor its coverage can be checked. Register "
            "the table in the prod backend and create its cloud table "
            f"(gcp_dataset_id={dataset_id}, gcp_table_id={table_id}) before "
            "merging."
        )
    backend_table_id = edges[0]["node"]["table"]["_id"]

    columns_query = """
    query($tableId: ID!, $first: Int!, $after: String) {
        allColumn(table_Id: $tableId, first: $first, after: $after) {
            pageInfo { hasNextPage endCursor }
            edges { node { name order description bigqueryType { name } } }
        }
    }
    """
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        page = _graphql(
            columns_query,
            {
                "tableId": backend_table_id,
                "first": _PAGE_SIZE,
                "after": cursor,
            },
        )["allColumn"]
        for edge in page["edges"]:
            node = edge["node"]
            bigquery_type = node["bigqueryType"]
            rows.append(
                {
                    "name": node["name"],
                    "order": node["order"],
                    "bigquery_type": bigquery_type["name"].lower()
                    if bigquery_type
                    else None,
                    "description": node["description"],
                }
            )
        if not page["pageInfo"]["hasNextPage"]:
            break
        cursor = page["pageInfo"]["endCursor"]

    df = pd.DataFrame(
        rows, columns=["name", "order", "bigquery_type", "description"]
    )
    return df.sort_values("order").drop(columns="order").reset_index(drop=True)


def get_datasets_tables_from_modified_files(
    modified_files: list[str],
) -> list[tuple[str, str, bool, bool]]:
    """
    Returns a list of (dataset_id, table_id) from the list of modified files.

    Args:
        modified_files (list[str]): List of modified files.

    Returns:
        list[tuple[str, str, bool, bool]]: List of tuples with dataset IDs and table IDs.
        List of tuples will also contain two booleans: the first boolean indicates
        whether the file has been deleted, and the second boolean indicates whether
        the table_id has an alias.
    """
    # Convert to Path
    modified_files_paths: list[Path] = [Path(file) for file in modified_files]
    # Get SQL files. Only dbt models live under `models/` (model-paths in
    # dbt_project.yml); a `.sql` under tests-dbt/, macros/, or analysis/ is a
    # generic test or macro, not a table, so deriving (dataset, table) from its
    # path points at a dataset that does not exist and 404s. Restrict to models.
    # A published table is exactly `models/<dataset_id>/<model>.sql` — anything
    # deeper (e.g. `models/world_wb_mides/states/*.sql`) is an intermediate
    # model with no table of its own; `file.parent.name` would yield the
    # subdirectory as a bogus dataset_id (mirrors the filter in
    # prefect_run_dbt.py).
    sql_files: list[Path] = [
        file
        for file in modified_files_paths
        if file.suffix == ".sql"
        and len(file.parts) == 3
        and file.parts[0] == "models"
    ]

    datasets_tables: list[tuple[str, str, bool, bool]] = [
        (file.parent.name, file.stem, file.exists(), False)
        for file in sql_files
    ]

    # Post-process table_id:
    # - Some of `table_id` will have the format `{dataset_id}__{table_id}`. We must
    #   remove the `{dataset_id}__` part.
    new_datasets_tables: list[tuple[str, str, bool, bool]] = []

    for dataset_id, table_id, exists, _ in datasets_tables:
        alias = False
        crop_str = f"{dataset_id}__"
        if table_id.startswith(crop_str):
            table_id = table_id[len(crop_str) :]
            alias = True
        new_datasets_tables.append((dataset_id, table_id, exists, alias))

    return new_datasets_tables


def get_datasets_and_tables_for_modified_files(
    modified_files: list[str],
) -> list[tuple[str, str, bool]]:
    datasets_tables = get_datasets_tables_from_modified_files(modified_files)

    existing_datasets_tables = []

    for dataset_id, table_id, exists, alias in datasets_tables:
        if exists:
            existing_datasets_tables.append((dataset_id, table_id, alias))

    return existing_datasets_tables


def get_bigquery_columns(
    dataset: str, table: str, billing_project_id: str = "basedosdados"
) -> pd.DataFrame:
    """
    Fetch columns metadata from BigQuery INFORMATION_SCHEMA for a given dataset and table.
    """
    query = f"""
    SELECT
        table_catalog,
        table_schema,
        table_name,
        column_name,
        data_type,
        description
    FROM `basedosdados-dev.{dataset}.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`
    WHERE table_name = '{table}'
    """

    df = bd.read_sql(
        query=query, billing_project_id=billing_project_id, from_file=True
    )
    return df


def normalize_type(t: str) -> str:
    """
    Normalize a BigQuery or API type string to a canonical form for comparison.

    Args:
        t (str): Type string returned by BigQuery or the backend API.

    Returns:
        str: Canonical type string (e.g. "boolean" -> "bool", "int" -> "int64").
    """
    t = t.lower()
    return _TYPE_ALIASES.get(t, t)


@dataclass
class DescriptionError:
    bq_desc: str
    api_desc: str


@dataclass
class TypeError:
    bq_type: str
    api_type: str


@dataclass
class NotFoundError:
    message: str


type Errors = list[NotFoundError | TypeError | DescriptionError]


@dataclass
class ColumnResult:
    column_name: str
    errors: Errors


def get_column_errors(row: pd.Series) -> ColumnResult:
    """
    Evaluate a merged row from BigQuery vs API and return column status.
    """
    errors: Errors = []

    if row["_merge"] == "left_only":
        errors.append(NotFoundError(message="Not found in API"))
    elif row["_merge"] == "right_only":
        errors.append(NotFoundError(message="Not found in BigQuery"))
    else:
        bq_type = normalize_type(str(row["data_type"]))
        api_type = normalize_type(str(row["bigquery_type"]))

        if bq_type != api_type:
            errors.append(TypeError(bq_type=bq_type, api_type=api_type))

        bq_desc = row.get("description_bq", "")
        api_desc = row.get("description_api", "")

        if bq_desc != api_desc:
            errors.append(
                DescriptionError(
                    bq_desc=bq_desc if pd.notna(bq_desc) else "",
                    api_desc=api_desc if pd.notna(api_desc) else "",
                )
            )

    bq_name = row.get("column_name")
    api_name = row.get("name")
    column_name = bq_name if pd.notna(bq_name) else api_name

    if not isinstance(column_name, str):
        raise Exception(f"Failed to get column_name for pandas series {row}")

    return ColumnResult(column_name=column_name, errors=errors)


def merge_metadata(dataset: str, table_name: str) -> pd.DataFrame:
    """
    Merge BigQuery and API metadata for a given table.
    """
    bq_columns = get_bigquery_columns(dataset, table_name)
    df_bq = bq_columns[
        (bq_columns["table_schema"] == dataset)
        & (bq_columns["table_name"] == table_name)
    ]

    df_api = get_architecture_table_from_api(dataset, table_name)

    df_bq["column_name_norm"] = df_bq["column_name"].str.lower()
    df_api["name_norm"] = df_api["name"].str.lower()

    df_merged = df_bq.merge(
        df_api,
        left_on="column_name_norm",
        right_on="name_norm",
        how="outer",
        indicator=True,
        suffixes=("_bq", "_api"),
    )

    return df_merged


@dataclass
class TableResult:
    """
    Outcome of validating one table.

    Attributes:
        dataset (str): GCP dataset id.
        table_name (str): GCP table id.
        columns (list[ColumnResult]): Comparison of each column between
            BigQuery and the backend; empty when the cloud table is missing.
        coverage_error (str | None): Message from `check_coverage_entity`, or
            None when the coverage check passed or could not run.
        cloud_table_error (str | None): Message when the backend has no cloud
            table for the table, in which case no other check ran.
    """

    dataset: str
    table_name: str
    columns: list[ColumnResult]
    coverage_error: str | None
    cloud_table_error: str | None = None


def validate_table_metadata(dataset: str, table_name: str) -> TableResult:
    """
    Validate metadata of a single table.

    Compares its columns between BigQuery and the backend, then checks its
    coverage column(s). A table missing its cloud table in the backend is
    reported as an error of that table, without stopping the validation of
    the others.

    Args:
        dataset (str): GCP dataset id, e.g. `br_ms_sinan`.
        table_name (str): GCP table id, e.g. `microdados_violencia`.

    Returns:
        TableResult: The column comparison and the coverage and cloud table
        errors of the table.
    """
    try:
        df_merged = merge_metadata(dataset, table_name)
    except MissingCloudTableError as error:
        return TableResult(dataset, table_name, [], None, str(error))
    results = [get_column_errors(row) for _, row in df_merged.iterrows()]
    coverage_error = check_coverage_entity(dataset, table_name)

    return TableResult(dataset, table_name, results, coverage_error)


def colored_char_diff(lhs: str, rhs: str) -> tuple[str, str]:
    red = "\033[31m"
    green = "\033[32m"
    reset = "\033[0m"

    def esc(s):
        return s.replace("\r", "\\r").replace("\n", "\\n")

    sm = difflib.SequenceMatcher(None, lhs, rhs)
    out_lhs, out_rhs = [], []
    for op, i1, i2, j1, j2 in sm.get_opcodes():
        if op == "equal":
            out_lhs.append(esc(lhs[i1:i2]))
            out_rhs.append(esc(rhs[j1:j2]))
        elif op == "replace":
            out_lhs.append(f"{red}{esc(lhs[i1:i2])}{reset}")
            out_rhs.append(f"{green}{esc(rhs[j1:j2])}{reset}")
        elif op == "delete":
            out_lhs.append(f"{red}{esc(lhs[i1:i2])}{reset}")
        elif op == "insert":
            out_rhs.append(f"{green}{esc(rhs[j1:j2])}{reset}")

    return "".join(out_lhs), "".join(out_rhs)


def print_summary(results: list[TableResult]) -> None:
    """
    Print one line per validated table, with its status and its problems.

    Passing tables show up too, and the coverage verdict is not buried under
    column discrepancies.

    Args:
        results (list[TableResult]): The validation result of every table.
    """
    print("\nSummary:")
    for result in results:
        problems: list[str] = []
        if result.cloud_table_error is not None:
            problems.append("no cloud table registered in the backend")
        if result.coverage_error is not None:
            problems.append(
                "temporal coverage without marked column, or no Coverage"
            )
        n_columns = sum(1 for col in result.columns if col.errors)
        if n_columns:
            problems.append(f"{n_columns} column(s) with discrepancies")
        status = "❌" if problems else "✅"
        detail = f" — {'; '.join(problems)}" if problems else ""
        print(f"  {status} {result.dataset}.{result.table_name}{detail}")
    print()


def raise_if_metadata_errors(results: list[TableResult]):
    """
    Print the errors of every table and the summary, then exit.

    Prints, per table, the cloud table error, the coverage error and the
    column discrepancies (with a character diff of the descriptions), followed
    by the summary from `print_summary`.

    Args:
        results (list[TableResult]): The validation result of every table.

    Raises:
        SystemExit: Always: with code 1 if any table has an error, so the CI
            job fails, or with code 0 otherwise.
    """

    error_exists = False

    for result in results:
        dataset, table_name = result.dataset, result.table_name
        evaluated_columns = result.columns
        if result.cloud_table_error is not None:
            error_exists = True
            print(f"Cloud table error for {dataset}.{table_name}")
            print(f"  {result.cloud_table_error}\n")
        if result.coverage_error is not None:
            error_exists = True
            print(f"Coverage error for {dataset}.{table_name}")
            print(f"  {result.coverage_error}\n")
        has_erros = any(i for i in evaluated_columns if len(i.errors) > 0)
        if has_erros:
            error_exists = True
            print(f"Metadata error for {dataset}.{table_name}")
            for col in evaluated_columns:
                if len(col.errors) > 0:
                    print(f"  Column `{col.column_name}`")
                    for err in col.errors:
                        match err:
                            case NotFoundError(message):
                                print(f"     Column not found: {message}")
                            case DescriptionError(lhs, rhs):
                                bq, api = colored_char_diff(lhs, rhs)
                                print(f"     BQ: `{bq}`")
                                print(f"    API: `{api}`\n")
                            case TypeError(lhs, rhs):
                                print(f"     BQ Datatype: `{lhs}`")
                                print(f"    API Datatype: `{rhs}`\n")

    print_summary(results)

    if error_exists:
        print("⚠️ Metadata discrepancies found. See the output")
        exit(1)
    else:
        print("✅ All tables are consistent with the API.")
        exit(0)


def check_all_metadata_errors(
    tables_to_validate: list[tuple[str, str, bool]],
):
    """
    Validate every table and report the result.

    Args:
        tables_to_validate (list[tuple[str, str, bool]]): Tuples of
            `(dataset_id, table_id, alias)`, as returned by
            `get_datasets_and_tables_for_modified_files`; `alias` is unused.

    Raises:
        SystemExit: From `raise_if_metadata_errors`: code 1 if any table has
            an error, 0 otherwise.
    """

    all_results = [
        validate_table_metadata(dataset_id, table_id)
        for dataset_id, table_id, _ in tables_to_validate
    ]

    raise_if_metadata_errors(all_results)


# --- Main execution ---
if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument(
        "--modified-files",
        type=str,
        required=False,
        help="Comma-separated list of modified files.",
    )

    args = parser.parse_args()

    modified_files = (
        [] if args.modified_files is None else args.modified_files.split(" ")
    )
    tables_to_validate = get_datasets_and_tables_for_modified_files(
        modified_files
    )

    check_all_metadata_errors(tables_to_validate)
