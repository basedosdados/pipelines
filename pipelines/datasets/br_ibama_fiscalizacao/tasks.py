"""Staged-pipeline callables for br_ibama_fiscalizacao.

One check_update/extract_and_load pair per table. The check is a HEAD on the
table's source blobs (Last-Modified), so nothing is downloaded until the
extract_and_load runs.
"""

import tempfile
from collections.abc import Callable
from pathlib import Path

from prefect import task

from pipelines.datasets.br_ibama_fiscalizacao.constants import constants
from pipelines.datasets.br_ibama_fiscalizacao.utils import (
    clean_table,
    download_files,
    source_last_modified,
)
from pipelines.utils.stage_dispatch import (
    ExtractAndLoad,
    SourceInspection,
    pipeline_factory,
)


@task(retries=2, retry_delay_seconds=120)
def download_ibama(input_dir: Path, names: list[str]) -> Path:
    """Download the given source files; retries because Ibama rewrites them in place."""
    return download_files(input_dir, names)


def make_get_latest_update(table_id: str) -> Callable[[], SourceInspection]:
    """Build the check_update callable for one table.

    Args:
        table_id: One of ``constants.DATA_TABLES``.

    Returns:
        A callable returning the latest Last-Modified date of the table's
        source blobs, compared against the table's coverage.
    """
    names = constants.TABLE_SOURCES.value[table_id]

    def get_latest_update() -> SourceInspection:
        return SourceInspection(reference_date=source_last_modified(names))

    return get_latest_update


def make_extract_load_data(table_id: str) -> Callable[[dict], ExtractAndLoad]:
    """Build the extract_and_load callable for one table.

    Args:
        table_id: One of ``constants.DATA_TABLES``.

    Returns:
        A callable that downloads the table's source files, cleans them and
        returns the hive-partitioned output. Every file ships the full history,
        so the staging table is overwritten.
    """
    names = constants.TABLE_SOURCES.value[table_id]

    def extract_load_data(download_params: dict) -> ExtractAndLoad:
        # not cleaned up: the worker container is discarded after the run
        work_dir = Path(tempfile.mkdtemp(prefix=f"ibama_{table_id}_"))
        input_dir = download_ibama(work_dir / "input", names)
        result = clean_table(table_id, input_dir, work_dir / "output")
        return ExtractAndLoad(
            data_path=str(result["path"]),
            dump_mode="overwrite",
        )

    return extract_load_data


make_pipeline = pipeline_factory(
    constants.DATASET_ID.value,
    make_get_latest_update,
    make_extract_load_data,
)
