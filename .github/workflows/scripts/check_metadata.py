import difflib
from argparse import ArgumentParser
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import basedosdados as bd
import pandas as pd
import requests
import yaml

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

REPO_ROOT = Path(__file__).resolve().parents[3]

# Column names that carry a table's temporal grain. A table with any of them is
# expected to have its temporal column(s) marked with `coverage_entity` in the
# backend; otherwise `coverageSpec` reports `non_historical` and the table's
# coverage and update date are never recomputed on materialization.
_TEMPORAL_COLUMN_NAMES = frozenset(
    {
        "ano",
        "mes",
        "trimestre",
        "bimestre",
        "semestre",
        "data",
        "year",
        "month",
        "quarter",
        "bimester",
        "semester",
        "date",
    }
)

# Dictionary tables have no time dimension by definition.
_DICTIONARY_TABLE_IDS = frozenset({"dicionario", "dictionary"})

# Key a model declares in its schema.yml `meta` (or `config.meta`) to opt out of
# the coverage check because it genuinely has no time dimension, e.g.:
#
#   models:
#     - name: br_bd_diretorios_data_tempo__ano
#       meta:
#         non_historical: true
NON_HISTORICAL_META_KEY = "non_historical"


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
    """The backend has no cloud table for a dataset/table pair."""


def get_coverage_spec(dataset_id: str, table_id: str) -> dict[str, Any] | None:
    """
    Fetch the table's coverage spec from the backend (`coverageSpec` query).

    Returns None when the backend has no cloud table for it.
    """
    query = """
    query($datasetId: String!, $tableId: String!) {
        coverageSpec(datasetId: $datasetId, tableId: $tableId) {
            tier
            dateColumnKind
            coverageColumns { name entity }
        }
    }
    """
    return _graphql(query, {"datasetId": dataset_id, "tableId": table_id})[
        "coverageSpec"
    ]


def is_declared_non_historical(
    dataset_id: str, table_id: str, alias: bool
) -> bool:
    """
    Whether the dbt model declares `non_historical: true` in its `meta`.

    Looks for the model in every YAML file of `models/<dataset_id>/`, under
    either `meta` or `config.meta`.
    """
    model_name = f"{dataset_id}__{table_id}" if alias else table_id
    model_dir = REPO_ROOT / "models" / dataset_id
    yaml_files = sorted([*model_dir.glob("*.yml"), *model_dir.glob("*.yaml")])
    for path in yaml_files:
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if not isinstance(document, dict):
            continue
        for model in document.get("models") or []:
            if not isinstance(model, dict) or model.get("name") != model_name:
                continue
            meta = {
                **(model.get("meta") or {}),
                **((model.get("config") or {}).get("meta") or {}),
            }
            return meta.get(NON_HISTORICAL_META_KEY) is True
    return False


def check_coverage_entity(
    dataset_id: str,
    table_id: str,
    alias: bool,
    column_names: list[str],
) -> str | None:
    """
    Check that a temporal table has its coverage column(s) marked.

    Returns a message describing the problem, or None if the table is fine:
    its temporal columns are marked (and it has a Coverage), it is a dictionary,
    it declares `non_historical: true`, or it has no temporal column at all.
    """
    if table_id in _DICTIONARY_TABLE_IDS:
        return None

    spec = get_coverage_spec(dataset_id, table_id)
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
                "Coverage registered. Create its free Coverage (and the pro "
                "one, with is_closed=True, if the table is paywalled)."
            )
        return None

    if is_declared_non_historical(dataset_id, table_id, alias):
        return None

    temporal_columns = sorted(
        {
            name
            for name in column_names
            if name.lower() in _TEMPORAL_COLUMN_NAMES
        }
    )
    if not temporal_columns:
        return None

    model_name = f"{dataset_id}__{table_id}" if alias else table_id
    found = ", ".join(f"`{name}`" for name in temporal_columns)
    return (
        f"The table has temporal column(s) {found}, but none is marked with "
        f"coverage_entity in the backend (coverageSpec.tier = "
        f"`{spec['tier']}`). Without it the coverage and update date are "
        "never recomputed on materialization.\n"
        "      Fix: mark the column(s) in the prod backend (Django admin, field "
        "'Coverage entity', or the CreateUpdateColumn mutation with "
        "coverageEntity): `ano`/`year` -> year, then `mes` -> month / "
        "`trimestre` -> quarter / `bimestre` -> bimester; or `data`/`date` "
        "-> date. Mark year before month/quarter/bimester.\n"
        "      If the table really has no time dimension, declare it in "
        f"models/{dataset_id}/schema.yml:\n"
        f"        - name: {model_name}\n"
        "          meta:\n"
        f"            {NON_HISTORICAL_META_KEY}: true"
    )


def get_architecture_table_from_api(
    dataset_id: str, table_id: str
) -> pd.DataFrame:
    """
    Fetch every column of a table from the backend API.

    Returns a DataFrame with `name`, `bigquery_type` and `description`, ordered
    by the column order registered in the backend.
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
    dataset: str
    table_name: str
    columns: list[ColumnResult]
    coverage_error: str | None
    cloud_table_error: str | None = None


def validate_table_metadata(
    dataset: str, table_name: str, alias: bool
) -> TableResult:
    """
    Validate metadata of a single table.

    A table missing its cloud table in the backend is reported as an error of
    that table, without stopping the validation of the others.
    """
    try:
        df_merged = merge_metadata(dataset, table_name)
    except MissingCloudTableError as error:
        return TableResult(dataset, table_name, [], None, str(error))
    results = [get_column_errors(row) for _, row in df_merged.iterrows()]

    column_names = [
        str(name)
        for name in pd.concat([df_merged["column_name"], df_merged["name"]])
        if pd.notna(name)
    ]
    coverage_error = check_coverage_entity(
        dataset, table_name, alias, column_names
    )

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
    Print one line per validated table, so passing tables show up too and the
    coverage verdict is not buried under column discrepancies.
    """
    print("\nSummary:")
    for result in results:
        problems: list[str] = []
        if result.cloud_table_error is not None:
            problems.append("no cloud table registered in the backend")
        if result.coverage_error is not None:
            problems.append("coverage column not marked or no Coverage")
        n_columns = sum(1 for col in result.columns if col.errors)
        if n_columns:
            problems.append(f"{n_columns} column(s) with discrepancies")
        status = "❌" if problems else "✅"
        detail = f" — {'; '.join(problems)}" if problems else ""
        print(f"  {status} {result.dataset}.{result.table_name}{detail}")
    print()


def raise_if_metadata_errors(results: list[TableResult]):
    """
    Check validation results and raise an Exception with detailed info if errors exist.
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
    Validate all tables and raise exception with detailed errors if any.
    """

    all_results = [
        validate_table_metadata(dataset_id, table_id, alias)
        for dataset_id, table_id, alias in tables_to_validate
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
