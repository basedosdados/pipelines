"""
Tasks for br_ms_sih.
"""

from collections.abc import Callable
from datetime import date

import pandas as pd

from pipelines.datasets.br_ms_sih.constants import (
    DATASET_ID,
    RELOAD_WINDOW_MONTHS,
)
from pipelines.shared.datasus.tasks import (
    access_ftp_download_files_async,
    check_files_to_parse,
    clear_staging_partitions,
    get_datasus_source_max_date,
)
from pipelines.shared.datasus.utils import dbc_files_to_parquet
from pipelines.utils.metadata.tasks import task_get_api_most_recent_date
from pipelines.utils.stage_dispatch import (
    ExtractAndLoad,
    SourceInspection,
    pipeline_factory,
)


def reload_window(reference_date: date, months: int) -> str:
    """Competências da janela de recarga que termina em `reference_date`.

    Args:
        reference_date: Competência mais recente da janela.
        months: Número de competências da janela, contando a mais recente.

    Returns:
        As competências no formato `AAMM`, separadas por espaço, da mais
        antiga para a mais recente (formato aceito por `parse_year_months`).
    """
    periods = pd.period_range(end=reference_date, periods=months, freq="M")
    return " ".join(period.strftime("%y%m") for period in periods)


def make_get_latest_update(table_id: str) -> Callable[[], SourceInspection]:
    def get_latest_update() -> SourceInspection:
        ftp_files = check_files_to_parse(
            dataset_id=DATASET_ID,
            table_id=table_id,
            year_month_to_extract="",
        )
        source_max_date = get_datasus_source_max_date(ftp_files)
        if source_max_date is None:
            source_max_date = task_get_api_most_recent_date(
                dataset_id=DATASET_ID,
                table_id=table_id,
                date_format="%Y-%m",
            )

        return SourceInspection(reference_date=source_max_date)

    return get_latest_update


def make_extract_load_data(table_id: str) -> Callable[[dict], ExtractAndLoad]:
    def extract_load_data(download_params: dict) -> ExtractAndLoad:
        """Baixa as competências da carga no FTP do DATASUS e converte para parquet.

        Disparado pelo `check_update`, carrega as `RELOAD_WINDOW_MONTHS`
        competências que terminam em `reference_date`: a nova e as
        anteriores, que o DATASUS ainda pode ter completado. Num backfill,
        disparado à mão, carrega as competências de `year_months`. Nos dois
        casos, a partição de cada arquivo é apagada no staging de dev antes
        do upload.

        Args:
            download_params: `reference_date` (ISO), vindo do
                `check_update`, ou `year_months` (`"2403 2404"` ou
                `"2024-03,2024-04"`), num backfill.

        Returns:
            O diretório com os parquets particionados.
        """
        year_months = download_params.get("year_months")
        if not year_months:
            reference_date = date.fromisoformat(
                download_params["reference_date"]
            )
            year_months = reload_window(reference_date, RELOAD_WINDOW_MONTHS)

        ftp_files = check_files_to_parse(
            dataset_id=DATASET_ID,
            table_id=table_id,
            year_month_to_extract=year_months,
        )

        dbc_files = access_ftp_download_files_async(
            file_list=ftp_files, dataset_id=DATASET_ID, table_id=table_id
        )
        files_path = dbc_files_to_parquet(
            file_list=dbc_files,
            table_id=table_id,
            dataset_id=DATASET_ID,
            name_by_source_file=True,
        )

        clear_staging_partitions(
            file_list=ftp_files,
            dataset_id=DATASET_ID,
            table_id=table_id,
            bucket_name="basedosdados-dev",
        )

        return ExtractAndLoad(
            data_path=files_path,
        )

    return extract_load_data


make_pipeline = pipeline_factory(
    DATASET_ID,
    make_get_latest_update,
    make_extract_load_data,
    # Mesma granularidade do flow antigo (`_run_dbf_to_parquet`, que já
    # compara coverage com date_format="%Y-%m" — arquivos DATASUS são
    # mensais).
    date_format="%Y-%m",
)
