"""
Tasks de br_bd_diretorios_brasil.

Cada task embrulha uma função de `utils.py`, onde fica a lógica. No fim ficam
as duas etapas dos diretórios de subsetor do BNDES, com uma casca por tabela,
porque o pipeline chama o extract_and_load só com `download_params`.
"""

from datetime import date
from pathlib import Path

import pandas as pd
from prefect import task

from pipelines.datasets.br_bd_diretorios_brasil import utils
from pipelines.datasets.br_bd_diretorios_brasil.constants import (
    SUBSETOR_BNDES_TABLE_ID,
    SUBSETOR_CNAE_AGRUPADO_TABLE_ID,
    constants,
)
from pipelines.shared.bndes.utils import (
    get_mapeamento_bndes_cnae_last_modified,
)
from pipelines.utils.stage_dispatch import ExtractAndLoad, SourceInspection


@task
def download_catalogo() -> Path:
    """Baixa o CSV do Catálogo de Escolas do Inep.

    Returns:
        O caminho do CSV baixado.
    """
    return utils.download_catalogo(
        input_dir=Path(constants.PATH.value) / "input"
    )


@task(retries=3, retry_delay_seconds=30)
def build_municipio_lookup() -> dict[tuple[str, str], str]:
    """Lê o diretório de municípios para resolver o `id_municipio`.

    Returns:
        O mapa de (nome normalizado, UF) para o código do IBGE.
    """
    return utils.build_municipio_lookup_from_bq()


@task(retries=3, retry_delay_seconds=30)
def fetch_diretorio_publicado() -> pd.DataFrame:
    """Lê o diretório de escolas publicado em produção.

    Returns:
        Uma linha por `id_escola` da tabela publicada.
    """
    return utils.fetch_diretorio_publicado()


@task(retries=3, retry_delay_seconds=30)
def fetch_censo_escolar() -> pd.DataFrame:
    """Lê do Censo Escolar uma linha por escola, com município e UF.

    Returns:
        Uma linha por `id_escola` do Censo Escolar, com o município e a UF do
        último ano em que a escola aparece.
    """
    return utils.fetch_censo_escolar()


@task
def clean_catalogo(
    csv_path: Path,
    municipio_lookup: dict[tuple[str, str], str],
    diretorio_publicado: pd.DataFrame,
    censo_escolar: pd.DataFrame,
) -> Path:
    """Limpa o Catálogo e o une ao diretório publicado e ao Censo Escolar.

    Args:
        csv_path: CSV baixado por `download_catalogo`.
        municipio_lookup: Mapa devolvido por `build_municipio_lookup`.
        diretorio_publicado: Tabela devolvida por `fetch_diretorio_publicado`.
        censo_escolar: Tabela devolvida por `fetch_censo_escolar`.

    Returns:
        O caminho do parquet que sobe para a staging.
    """
    return utils.clean_catalogo(
        csv_path,
        Path(constants.PATH.value) / "output",
        municipio_lookup=municipio_lookup,
        diretorio_publicado=diretorio_publicado,
        censo_escolar=censo_escolar,
    )


@task(retries=3, retry_delay_seconds=60)
def get_mapeamento_last_modified() -> date:
    """Lê o dia da última substituição do CSV do mapeamento BNDES → CNAE.

    Returns:
        O dia do `last_modified` do recurso no CKAN.
    """
    return get_mapeamento_bndes_cnae_last_modified()


@task(retries=3, retry_delay_seconds=60)
def download_subsetor(table_id: str) -> Path:
    """Baixa o CSV do mapeamento e confere o MD5.

    Args:
        table_id: Slug da tabela.

    Returns:
        O caminho do CSV baixado.
    """
    return utils.download_subsetor(table_id=table_id)


@task
def clean_subsetor(table_id: str, csv_path: Path) -> Path:
    """Grava os pares distintos de subsetor e setor do mapeamento.

    Args:
        table_id: Slug da tabela.
        csv_path: CSV baixado por `download_subsetor`.

    Returns:
        O diretório com o parquet.
    """
    return utils.clean_subsetor(table_id=table_id, csv_path=csv_path)


def subsetor_get_latest_update() -> SourceInspection:
    """Etapa check_update: quando o BNDES substituiu o mapeamento.

    Os dois diretórios saem do mesmo arquivo. O diretório não tem coluna de
    data, então o poll compara o `last_modified` com a última atualização da
    tabela na BD (`Table.Update`).

    Returns:
        A data que o poll compara com o `Table.Update` da tabela.
    """
    return SourceInspection(
        reference_date=get_mapeamento_last_modified(),
        compare_against="table_update",
    )


def subsetor_extract_load_data(
    table_id: str, download_params: dict
) -> ExtractAndLoad:
    """Etapa extract_and_load: baixa o mapeamento e grava o diretório.

    O diretório é refeito inteiro a cada atualização (`overwrite`), e
    `download_params` não é usado.

    Args:
        table_id: Slug da tabela.
        download_params: O que o check_update mandou.

    Returns:
        O diretório com o parquet e o modo de escrita.
    """
    csv_path = download_subsetor(table_id=table_id)
    output_dir = clean_subsetor(table_id=table_id, csv_path=csv_path)
    return ExtractAndLoad(data_path=str(output_dir), dump_mode="overwrite")


def subsetor_bndes_extract_load_data(download_params: dict) -> ExtractAndLoad:
    """Etapa extract_and_load da subsetor_bndes."""
    return subsetor_extract_load_data(
        table_id=SUBSETOR_BNDES_TABLE_ID, download_params=download_params
    )


def subsetor_cnae_agrupado_extract_load_data(
    download_params: dict,
) -> ExtractAndLoad:
    """Etapa extract_and_load da subsetor_cnae_agrupado."""
    return subsetor_extract_load_data(
        table_id=SUBSETOR_CNAE_AGRUPADO_TABLE_ID,
        download_params=download_params,
    )
