"""
Tasks for br_ibama_fiscalizacao.
"""

import datetime
import shutil
from collections.abc import Callable

from prefect import task

from pipelines.constants import constants as repo_constants
from pipelines.datasets.br_ibama_fiscalizacao.constants import (
    DATASET_ID,
    PATH_INPUT,
    PATH_OUTPUT,
    TABLE_SOURCES,
)
from pipelines.datasets.br_ibama_fiscalizacao.utils import (
    clean_table,
    download_files,
    source_last_modified,
)
from pipelines.utils.data_tests.rows import check_rows_written
from pipelines.utils.stage_dispatch import (
    ExtractAndLoad,
    SourceInspection,
    pipeline_factory,
)


@task(
    retries=repo_constants.TASK_MAX_RETRIES.value,
    retry_delay_seconds=repo_constants.TASK_RETRY_DELAY.value,
)
def get_ultima_modificacao(table_id: str) -> datetime.date:
    """wrapper prefect de `source_last_modified`."""
    return source_last_modified(TABLE_SOURCES[table_id])


# o ibama regera os arquivos no lugar; um download no meio disso pode cortar
@task(retries=2, retry_delay_seconds=120)
def baixar_arquivos(table_id: str) -> None:
    """baixa os arquivos da fonte usados pela tabela."""
    input_dir = PATH_INPUT / table_id
    shutil.rmtree(input_dir, ignore_errors=True)
    download_files(input_dir, TABLE_SOURCES[table_id])


@task
def tratar_tabela(table_id: str) -> str:
    """trata a tabela e devolve o diretório do parquet."""
    result = clean_table(table_id, PATH_INPUT / table_id, PATH_OUTPUT)
    check_rows_written(
        rows_read=result["rows_read"], output_dir=result["path"]
    )
    return str(result["path"])


def make_get_latest_update(table_id: str) -> Callable[[], SourceInspection]:
    """check_update de uma tabela: última modificação dos arquivos dela."""

    def get_latest_update() -> SourceInspection:
        return SourceInspection(
            reference_date=get_ultima_modificacao(table_id),
            compare_against="table_update",
        )

    return get_latest_update


def make_extract_load_data(table_id: str) -> Callable[[dict], ExtractAndLoad]:
    """extract_and_load de uma tabela: baixa e trata o histórico inteiro."""

    def extract_load_data(download_params: dict) -> ExtractAndLoad:
        baixar_arquivos(table_id)
        data_path = tratar_tabela(table_id)
        # a fonte traz o histórico completo a cada publicação
        return ExtractAndLoad(data_path=data_path, dump_mode="overwrite")

    return extract_load_data


make_pipeline = pipeline_factory(
    DATASET_ID, make_get_latest_update, make_extract_load_data
)
