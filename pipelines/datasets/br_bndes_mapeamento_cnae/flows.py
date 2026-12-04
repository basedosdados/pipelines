"""Flows de br_bndes_mapeamento_cnae — Prefect 3, modelo em estágios."""

from prefect.schedules import Cron

from pipelines.datasets.br_bndes_mapeamento_cnae.constants import (
    DATASET_ID,
    MAPEAMENTO_BNDES_CNAE_TABLE_ID,
)
from pipelines.datasets.br_bndes_mapeamento_cnae.tasks import (
    extract_load_data,
    get_latest_update,
)
from pipelines.utils.flow import flow
from pipelines.utils.stage_dispatch import (
    CheckThenExtractLoadPipeline,
    Etapa,
    deploy_tags,
)

_mapeamento_bndes_cnae_pipeline = CheckThenExtractLoadPipeline(
    dataset_id=DATASET_ID,
    table_id=MAPEAMENTO_BNDES_CNAE_TABLE_ID,
    get_latest_update=get_latest_update,
    extract_load_data=extract_load_data,
)


@flow(
    name=_mapeamento_bndes_cnae_pipeline.check_update_flow_name,
    log_prints=True,
)
def br_bndes_mapeamento_cnae_mapeamento_bndes_cnae_check_update() -> None:
    _mapeamento_bndes_cnae_pipeline.run_check_update()


br_bndes_mapeamento_cnae_mapeamento_bndes_cnae_check_update.deploy_tags = (
    deploy_tags(DATASET_ID, Etapa.CHECK_UPDATE, MAPEAMENTO_BNDES_CNAE_TABLE_ID)
)
br_bndes_mapeamento_cnae_mapeamento_bndes_cnae_check_update.deploy_schedules = [
    Cron("40 2 * * 1", timezone="America/Sao_Paulo")
]


@flow(
    name=_mapeamento_bndes_cnae_pipeline.extract_and_load_flow_name,
    log_prints=True,
)
def br_bndes_mapeamento_cnae_mapeamento_bndes_cnae_download(
    download_params: dict,
) -> None:
    _mapeamento_bndes_cnae_pipeline.run_extract_and_load(download_params)


br_bndes_mapeamento_cnae_mapeamento_bndes_cnae_download.deploy_tags = (
    deploy_tags(
        DATASET_ID, Etapa.EXTRACT_AND_LOAD, MAPEAMENTO_BNDES_CNAE_TABLE_ID
    )
)
_mapeamento_bndes_cnae_pipeline.extract_load_deployment = (
    br_bndes_mapeamento_cnae_mapeamento_bndes_cnae_download.fn.__name__
)
