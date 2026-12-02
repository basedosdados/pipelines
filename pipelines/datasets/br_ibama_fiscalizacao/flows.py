"""Flows for br_ibama_fiscalizacao — Prefect 3, staged pipeline.

Ibama's enforcement records (autos de infração, termos de embargo) from the
open-data portal. check_update -> extract_and_load -> build_and_promote, one
pair of flows per table. Every file ships the full history and is regenerated
nightly, so each run overwrites the table (``dump_mode="overwrite"``). The
check runs weekly: daily runs would rebuild the same rows seven times as often
for data at most six days fresher.

BD Pro rolling window: both tables are refreshed more often than monthly, so
both paywall their most recent six months, keyed on the date of the act
(``data_auto``, ``data_embargo``). The tier is read from the backend
(``Column.coverage_entity`` + the table's Coverage records), not declared here.

``dicionario`` is derived in dbt from both tables with fixed labels and stays
outside the pipeline; a new code in the source fails the
``custom_dictionary_coverage`` test of the fact table.
"""

from prefect.schedules import Cron

from pipelines.datasets.br_ibama_fiscalizacao.constants import constants
from pipelines.datasets.br_ibama_fiscalizacao.tasks import make_pipeline
from pipelines.utils.flow import flow
from pipelines.utils.stage_dispatch import Etapa, deploy_tags

DATASET_ID = constants.DATASET_ID.value
AUTO_INFRACAO_TABLE_ID = "auto_infracao"
AREA_EMBARGADA_TABLE_ID = "area_embargada"

# the clean holds the whole table in memory; it peaked at 1.4 GB for both
# tables together on the 2026-10-13 extraction
_EXTRACT_JOB_VARIABLES = {"memory_limit": "4Gi", "memory_request": "2Gi"}


def _cron(table_id: str) -> list:
    return [
        Cron(
            constants.CHECK_UPDATE_CRON.value[table_id],
            timezone="America/Sao_Paulo",
        )
    ]


# ─── auto_infracao ────────────────────────────────────────────────────────────
# check_update: br_ibama_fiscalizacao_auto_infracao_check_update
# extract_and_load: br_ibama_fiscalizacao_auto_infracao_download
_auto_infracao_pipeline = make_pipeline(AUTO_INFRACAO_TABLE_ID)


@flow(name=_auto_infracao_pipeline.check_update_flow_name, log_prints=True)
def br_ibama_fiscalizacao_auto_infracao_check_update() -> None:
    _auto_infracao_pipeline.run_check_update()


br_ibama_fiscalizacao_auto_infracao_check_update.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.CHECK_UPDATE, AUTO_INFRACAO_TABLE_ID
)
br_ibama_fiscalizacao_auto_infracao_check_update.deploy_schedules = _cron(
    AUTO_INFRACAO_TABLE_ID
)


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
# check_update: br_ibama_fiscalizacao_area_embargada_check_update
# extract_and_load: br_ibama_fiscalizacao_area_embargada_download
_area_embargada_pipeline = make_pipeline(AREA_EMBARGADA_TABLE_ID)


@flow(name=_area_embargada_pipeline.check_update_flow_name, log_prints=True)
def br_ibama_fiscalizacao_area_embargada_check_update() -> None:
    _area_embargada_pipeline.run_check_update()


br_ibama_fiscalizacao_area_embargada_check_update.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.CHECK_UPDATE, AREA_EMBARGADA_TABLE_ID
)
br_ibama_fiscalizacao_area_embargada_check_update.deploy_schedules = _cron(
    AREA_EMBARGADA_TABLE_ID
)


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
