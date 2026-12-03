"""Etapas do pipeline staged de br_bndes_fundos_garantidores."""

import tempfile
from collections.abc import Callable
from pathlib import Path

from prefect import task

from pipelines.datasets.br_bndes_fundos_garantidores import utils
from pipelines.datasets.br_bndes_fundos_garantidores.constants import (
    constants,
)
from pipelines.utils.stage_dispatch import (
    ExtractAndLoad,
    SourceInspection,
    pipeline_factory,
)


@task(retries=3, retry_delay_seconds=60)
def buscar_item_central(nome: str) -> dict:
    """lê o item `nome` na central de downloads."""
    return utils.buscar_item_central(nome)


@task(retries=3, retry_delay_seconds=60)
def baixar_csv(url: str, destino: Path) -> Path:
    """baixa o csv de `url` em `destino`."""
    return utils.baixar_csv(url, destino)


@task
def limpar(csv_path: Path, pasta_saida: Path, table_id: str) -> Path:
    """limpa o csv e grava o parquet particionado."""
    return utils.limpar(csv_path, pasta_saida, table_id)


def make_get_latest_update(table_id: str) -> Callable[[], SourceInspection]:
    """check_update de `table_id`: posição na central vs última carga."""
    nome = constants.NOME_CENTRAL.value[table_id]

    def get_latest_update() -> SourceInspection:
        item = buscar_item_central(nome)
        # posição e cobertura são datas de natureza diferente
        return SourceInspection(
            reference_date=item["posicao"],
            extra_download_params={"posicao": item["posicao"].isoformat()},
            compare_against="table_update",
        )

    return get_latest_update


def make_extract_load_data(table_id: str) -> Callable[[dict], ExtractAndLoad]:
    """extract_and_load de `table_id`: baixa o csv atual e limpa."""
    nome = constants.NOME_CENTRAL.value[table_id]

    def extract_load_data(download_params: dict) -> ExtractAndLoad:
        pasta = Path(tempfile.mkdtemp(prefix=f"{table_id}_"))
        item = buscar_item_central(nome)
        csv = baixar_csv(item["url_csv"], pasta / "input" / f"{table_id}.csv")
        saida = limpar(csv, pasta / "output" / table_id, table_id)
        # a fonte publica o histórico completo a cada posição
        return ExtractAndLoad(
            data_path=str(saida),
            dump_mode="overwrite",
        )

    return extract_load_data


make_pipeline = pipeline_factory(
    constants.DATASET_ID.value,
    make_get_latest_update,
    make_extract_load_data,
    date_format="%Y-%m-%d",
)
