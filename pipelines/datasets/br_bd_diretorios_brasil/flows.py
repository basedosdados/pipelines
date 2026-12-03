"""
Flows de br_bd_diretorios_brasil — Prefect 3.
"""

from prefect.schedules import Cron

from pipelines.datasets.br_bd_diretorios_brasil.constants import (
    DATASET_ID,
    SUBSETOR_BNDES_TABLE_ID,
    SUBSETOR_CNAE_AGRUPADO_TABLE_ID,
)
from pipelines.datasets.br_bd_diretorios_brasil.tasks import (
    build_municipio_lookup,
    clean_catalogo,
    download_catalogo,
    fetch_censo_escolar,
    fetch_diretorio_publicado,
    subsetor_bndes_extract_load_data,
    subsetor_cnae_agrupado_extract_load_data,
    subsetor_get_latest_update,
)
from pipelines.utils.flow import flow
from pipelines.utils.metadata.tasks import register_table_materialization_task
from pipelines.utils.stage_dispatch import (
    CheckThenExtractLoadPipeline,
    Etapa,
    deploy_tags,
)
from pipelines.utils.tasks import (
    rename_flow_run_dataset_table,
    run_dbt,
    upload_to_gcs,
)


@flow(
    name="br_bd_diretorios_brasil__escola",
    log_prints=True,
)
def br_bd_diretorios_brasil__escola(
    dataset_id: str = "br_bd_diretorios_brasil",
    table_id: str = "escola",
    materialize_after_dump: bool = True,
    update_metadata: bool = True,
) -> None:
    """Atualiza o diretório de escolas a partir do Catálogo de Escolas do Inep."""
    rename_flow_run_dataset_table(
        prefix="Dump: ", dataset_id=dataset_id, table_id=table_id
    )

    csv_path = download_catalogo()
    filepath = clean_catalogo(
        csv_path=csv_path,
        municipio_lookup=build_municipio_lookup(),
        diretorio_publicado=fetch_diretorio_publicado(),
        censo_escolar=fetch_censo_escolar(),
    )

    upload_to_gcs(
        data_path=filepath,
        dataset_id=dataset_id,
        table_id=table_id,
        bucket_name="basedosdados-dev",
        dump_mode="append",
    )

    run_dbt(
        dataset_id=dataset_id,
        table_id=table_id,
        dbt_command="run/test",
        target="dev",
    )

    if not materialize_after_dump:
        return

    upload_to_gcs(
        data_path=filepath,
        dataset_id=dataset_id,
        table_id=table_id,
        bucket_name="basedosdados",
        dump_mode="append",
    )

    run_dbt(
        dataset_id=dataset_id,
        table_id=table_id,
        dbt_command="run/test",
        target="prod",
    )

    if update_metadata:
        register_table_materialization_task(
            dataset_id=dataset_id,
            table_id=table_id,
            env="prod",
            bq_project="basedosdados",
        )


br_bd_diretorios_brasil__escola.deploy_schedules = [
    Cron("27 6 5 * *", timezone="America/Sao_Paulo")
]


_subsetor_bndes_pipeline = CheckThenExtractLoadPipeline(
    dataset_id=DATASET_ID,
    table_id=SUBSETOR_BNDES_TABLE_ID,
    get_latest_update=subsetor_get_latest_update,
    extract_load_data=subsetor_bndes_extract_load_data,
)


@flow(name=_subsetor_bndes_pipeline.check_update_flow_name, log_prints=True)
def br_bd_diretorios_brasil_subsetor_bndes_check_update() -> None:
    _subsetor_bndes_pipeline.run_check_update()


br_bd_diretorios_brasil_subsetor_bndes_check_update.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.CHECK_UPDATE, SUBSETOR_BNDES_TABLE_ID
)
br_bd_diretorios_brasil_subsetor_bndes_check_update.deploy_schedules = [
    Cron("40 3 * * *", timezone="America/Sao_Paulo")
]


@flow(
    name=_subsetor_bndes_pipeline.extract_and_load_flow_name, log_prints=True
)
def br_bd_diretorios_brasil_subsetor_bndes_download(
    download_params: dict,
) -> None:
    _subsetor_bndes_pipeline.run_extract_and_load(download_params)


br_bd_diretorios_brasil_subsetor_bndes_download.deploy_tags = deploy_tags(
    DATASET_ID, Etapa.EXTRACT_AND_LOAD, SUBSETOR_BNDES_TABLE_ID
)
_subsetor_bndes_pipeline.extract_load_deployment = (
    br_bd_diretorios_brasil_subsetor_bndes_download.fn.__name__
)


_subsetor_cnae_agrupado_pipeline = CheckThenExtractLoadPipeline(
    dataset_id=DATASET_ID,
    table_id=SUBSETOR_CNAE_AGRUPADO_TABLE_ID,
    get_latest_update=subsetor_get_latest_update,
    extract_load_data=subsetor_cnae_agrupado_extract_load_data,
)


@flow(
    name=_subsetor_cnae_agrupado_pipeline.check_update_flow_name,
    log_prints=True,
)
def br_bd_diretorios_brasil_subsetor_cnae_agrupado_check_update() -> None:
    _subsetor_cnae_agrupado_pipeline.run_check_update()


br_bd_diretorios_brasil_subsetor_cnae_agrupado_check_update.deploy_tags = (
    deploy_tags(
        DATASET_ID, Etapa.CHECK_UPDATE, SUBSETOR_CNAE_AGRUPADO_TABLE_ID
    )
)
br_bd_diretorios_brasil_subsetor_cnae_agrupado_check_update.deploy_schedules = [
    Cron("45 3 * * *", timezone="America/Sao_Paulo")
]


@flow(
    name=_subsetor_cnae_agrupado_pipeline.extract_and_load_flow_name,
    log_prints=True,
)
def br_bd_diretorios_brasil_subsetor_cnae_agrupado_download(
    download_params: dict,
) -> None:
    _subsetor_cnae_agrupado_pipeline.run_extract_and_load(download_params)


br_bd_diretorios_brasil_subsetor_cnae_agrupado_download.deploy_tags = (
    deploy_tags(
        DATASET_ID, Etapa.EXTRACT_AND_LOAD, SUBSETOR_CNAE_AGRUPADO_TABLE_ID
    )
)
_subsetor_cnae_agrupado_pipeline.extract_load_deployment = (
    br_bd_diretorios_brasil_subsetor_cnae_agrupado_download.fn.__name__
)
