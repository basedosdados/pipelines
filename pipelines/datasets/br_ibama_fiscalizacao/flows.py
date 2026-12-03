"""
Flows for br_ibama_fiscalizacao.
"""

from prefect.schedules import Cron

from pipelines.datasets.br_ibama_fiscalizacao.constants import (
    AREA_EMBARGADA_TABLE_ID,
    AUTO_INFRACAO_TABLE_ID,
    DATASET_ID,
)
from pipelines.datasets.br_ibama_fiscalizacao.tasks import make_pipeline
from pipelines.utils.flow import flow
from pipelines.utils.stage_dispatch import Etapa, deploy_tags

# a limpeza guarda a tabela inteira em memória (pico de 1,3 GB)
_EXTRACT_JOB_VARIABLES = {"memory_limit": "4Gi", "memory_request": "2Gi"}

# ─── auto_infracao ────────────────────────────────────────────────────────────
_auto_infracao_pipeline = make_pipeline(AUTO_INFRACAO_TABLE_ID)


@flow(name=_auto_infracao_pipeline.check_update_flow_name, log_prints=True)
def br_ibama_fiscalizacao_auto_infracao_check_update() -> None:
    _auto_infracao_pipeline.run_check_update()


br_ibama_fiscalizacao_auto_infracao_check_update.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.CHECK_UPDATE, AUTO_INFRACAO_TABLE_ID
)
# toda quarta, depois da regeração das multas (~06h10)
br_ibama_fiscalizacao_auto_infracao_check_update.deploy_schedules = [
    Cron("29 7 * * 3", timezone="America/Sao_Paulo")
]


@flow(name=_auto_infracao_pipeline.extract_and_load_flow_name, log_prints=True)
def br_ibama_fiscalizacao_auto_infracao_download(
    download_params: dict,
) -> None:
    _auto_infracao_pipeline.run_extract_and_load(download_params)


br_ibama_fiscalizacao_auto_infracao_download.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.EXTRACT_AND_LOAD, AUTO_INFRACAO_TABLE_ID
)
br_ibama_fiscalizacao_auto_infracao_download.job_variables = (
    _EXTRACT_JOB_VARIABLES
)
_auto_infracao_pipeline.extract_load_deployment = (
    br_ibama_fiscalizacao_auto_infracao_download.fn.__name__
)

# ─── area_embargada ───────────────────────────────────────────────────────────
_area_embargada_pipeline = make_pipeline(AREA_EMBARGADA_TABLE_ID)


@flow(name=_area_embargada_pipeline.check_update_flow_name, log_prints=True)
def br_ibama_fiscalizacao_area_embargada_check_update() -> None:
    _area_embargada_pipeline.run_check_update()


br_ibama_fiscalizacao_area_embargada_check_update.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.CHECK_UPDATE, AREA_EMBARGADA_TABLE_ID
)
# toda quarta
br_ibama_fiscalizacao_area_embargada_check_update.deploy_schedules = [
    Cron("41 7 * * 3", timezone="America/Sao_Paulo")
]


@flow(
    name=_area_embargada_pipeline.extract_and_load_flow_name, log_prints=True
)
def br_ibama_fiscalizacao_area_embargada_download(
    download_params: dict,
) -> None:
    _area_embargada_pipeline.run_extract_and_load(download_params)


br_ibama_fiscalizacao_area_embargada_download.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.EXTRACT_AND_LOAD, AREA_EMBARGADA_TABLE_ID
)
br_ibama_fiscalizacao_area_embargada_download.job_variables = (
    _EXTRACT_JOB_VARIABLES
)
_area_embargada_pipeline.extract_load_deployment = (
    br_ibama_fiscalizacao_area_embargada_download.fn.__name__
)
