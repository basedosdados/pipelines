"""
Tasks de br_bndes_mapeamento_cnae.

As `@task` embrulham as funções de `utils.py`, onde fica a lógica. Abaixo delas
ficam as duas etapas que o conjunto escreve: `get_latest_update`
(check_update) e `extract_load_data` (extract_and_load).
"""

from datetime import date
from pathlib import Path

from prefect import task

from pipelines.datasets.br_bndes_mapeamento_cnae import utils
from pipelines.datasets.br_bndes_mapeamento_cnae.constants import (
    MAPEAMENTO_BNDES_CNAE_TABLE_ID,
)
from pipelines.utils.stage_dispatch import ExtractAndLoad, SourceInspection


@task(retries=3, retry_delay_seconds=30)
def get_source_last_modified() -> date:
    """Lê o dia da última substituição do CSV no CKAN.

    Returns:
        O dia do `last_modified` do recurso.
    """
    return utils.get_source_last_modified()


@task(retries=3, retry_delay_seconds=60)
def download_table(table_id: str) -> Path:
    """Baixa o CSV e confere o MD5.

    Args:
        table_id: Slug da tabela.

    Returns:
        O caminho do CSV baixado.
    """
    return utils.download_table(table_id=table_id)


@task
def clean_table(table_id: str, csv_path: Path) -> Path:
    """Limpa o mapeamento BNDES → CNAE.

    Args:
        table_id: Slug da tabela.
        csv_path: CSV baixado por `download_table`.

    Returns:
        O diretório com o parquet.
    """
    return utils.clean_table(table_id=table_id, csv_path=csv_path)


def get_latest_update() -> SourceInspection:
    """Etapa check_update: quando a fonte substituiu o arquivo pela última vez.

    Returns:
        A data que o poll compara com o `Table.Update` da tabela.
    """
    return SourceInspection(
        reference_date=get_source_last_modified(),
        compare_against="table_update",
    )


def extract_load_data(download_params: dict) -> ExtractAndLoad:
    """Etapa extract_and_load: baixa e limpa o arquivo inteiro.

    Args:
        download_params: O que o check_update mandou; não é usado, porque a
            fonte republica o arquivo inteiro.

    Returns:
        A pasta com o parquet e o modo de escrita.
    """
    csv_path = download_table(table_id=MAPEAMENTO_BNDES_CNAE_TABLE_ID)
    output_dir = clean_table(
        table_id=MAPEAMENTO_BNDES_CNAE_TABLE_ID, csv_path=csv_path
    )
    return ExtractAndLoad(data_path=str(output_dir), dump_mode="overwrite")
