"""
Tasks for br_ms_cnes.
"""

from collections.abc import Callable
from datetime import date, datetime

import pandas as pd

from pipelines.datasets.br_ms_cnes.constants import (
    DATASET_ID,
    ESTABELECIMENTO_TABLE_ID,
    LEITO_TABLE_ID,
    PROFISSIONAL_TABLE_ID,
)
from pipelines.shared.datasus.tasks import (
    access_ftp_download_files_async,
    check_files_to_parse,
    decompress_dbc,
    decompress_dbf,
    get_datasus_source_max_date,
    pre_process_files,
)
from pipelines.utils.data_tests.rows import check_rows_written
from pipelines.utils.metadata.tasks import task_get_api_most_recent_date
from pipelines.utils.stage_dispatch import (
    ExtractAndLoad,
    SourceInspection,
    pipeline_factory,
)
from pipelines.utils.utils import log

# ──────────────────────────────────────────────────────────────────────────────
# As 13 tabelas — ver constants.py
#
# get_latest_update é uma listagem FTP leve de verdade (`check_files_to_parse`
# -> `list_datasus_dbc_files` -> `ftp.nlst(...)`, sem baixar nenhum arquivo —
# diferente de br_ibge_ipca, aqui o check é genuinamente independente do
# download). A lista de arquivos FTP descobertos (`ftp_files`) é repassada
# pra `extract_load_data` via `SourceInspection.extra_download_params` — exatamente o
# caso de uso que esse campo foi desenhado pra cobrir (informação descoberta
# no check que o download precisa, não previsível de antemão).
#
# `get_datasus_source_max_date` devolve `None` quando não há arquivo novo no
# FTP pro próximo período — nesse caso caímos pra
# `task_get_api_most_recent_date` (a própria coverage atual) como
# `reference_date`, garantindo que `poll_source_for_update_task` compare data
# igual a data e conclua corretamente "sem dado novo" (mesmo efeito do
# `if not ftp_files` do flow antigo, mas sem violar o tipo de `SourceInspection.
# reference_date`, que não aceita `None`).
# ──────────────────────────────────────────────────────────────────────────────


def estabelecimento_has_competence(competence: date) -> bool:
    """Checks whether the backend coverage of estabelecimento reaches a competence.

    Args:
        competence: First day of the competence month.

    Returns:
        True when the most recent coverage date of estabelecimento in the prod
        backend is equal to or later than `competence`.
    """
    estabelecimento_max_date = task_get_api_most_recent_date(
        dataset_id=DATASET_ID,
        table_id=ESTABELECIMENTO_TABLE_ID,
        date_format="%Y-%m",
    )
    return estabelecimento_max_date >= competence


def make_get_latest_update(table_id: str) -> Callable[[], SourceInspection]:
    def get_latest_update() -> SourceInspection:
        ftp_files = check_files_to_parse(
            dataset_id=DATASET_ID,
            table_id=table_id,
            year_month_to_extract="",
        )
        source_max_date = get_datasus_source_max_date(ftp_files)
        if (
            source_max_date is not None
            and table_id in (PROFISSIONAL_TABLE_ID, LEITO_TABLE_ID)
            and not estabelecimento_has_competence(source_max_date)
        ):
            log(
                f"A competência {source_max_date:%Y-%m} ainda não chegou ao "
                f"estabelecimento no backend; {table_id} espera o próximo "
                "agendamento."
            )
            source_max_date = None
        if source_max_date is None:
            source_max_date = task_get_api_most_recent_date(
                dataset_id=DATASET_ID,
                table_id=table_id,
                date_format="%Y-%m",
            )

        return SourceInspection(
            reference_date=source_max_date,
            extra_download_params={"ftp_files": ftp_files},
        )

    return get_latest_update


def select_ftp_files(table_id: str, download_params: dict) -> list[str]:
    """Escolhe os arquivos do FTP do DATASUS que a carga vai baixar.

    Sem `year_months`, são os arquivos que o `check_update` encontrou. Com
    `year_months`, são os arquivos dessas competências.

    Args:
        table_id: Tabela do conjunto.
        download_params: Parâmetros do `extract_and_load`. Traz `ftp_files`,
            vindo do `check_update`, ou `year_months`, com as competências no
            formato `AAAAMM`.

    Returns:
        Caminhos dos arquivos `.dbc` no FTP do DATASUS.

    Raises:
        ValueError: Se uma competência pedida não estiver no formato `AAAAMM`
            ou não tiver arquivo no FTP.
    """
    year_months = download_params.get("year_months")
    if not year_months:
        return download_params["ftp_files"]

    for year_month in year_months:
        datetime.strptime(year_month, "%Y%m")

    ftp_files = check_files_to_parse(
        dataset_id=DATASET_ID,
        table_id=table_id,
        year_month_to_extract=",".join(
            year_month[2:] for year_month in year_months
        ),
    )
    found = {file.split("/")[-1][4:8] for file in ftp_files}
    missing = [
        year_month for year_month in year_months if year_month[2:] not in found
    ]
    if missing:
        raise ValueError(f"Sem arquivo no FTP do DATASUS para: {missing}")
    return ftp_files


def make_extract_load_data(table_id: str) -> Callable[[dict], ExtractAndLoad]:
    def extract_load_data(download_params: dict) -> ExtractAndLoad:
        ftp_files = select_ftp_files(
            table_id=table_id, download_params=download_params
        )

        dbc_files = access_ftp_download_files_async(
            file_list=ftp_files, dataset_id=DATASET_ID, table_id=table_id
        )
        decompress_dbc(file_list=dbc_files, dataset_id=DATASET_ID)
        csv_files = decompress_dbf(file_list=dbc_files, table_id=table_id)
        rows_read = 0
        for csv_file in csv_files:
            rows_read += len(
                pd.read_csv(
                    csv_file, usecols=[0], dtype=str, encoding="iso-8859-1"
                )
            )
        # decompress_dbf está anotado -> str mas devolve list (mesmo bug de
        # tipo pré-existente em crawler/datasus/flows.py::_run_cnes).
        # pyrefly: ignore [no-matching-overload]
        files_path = pre_process_files(
            file_list=csv_files, dataset_id=DATASET_ID, table_id=table_id
        )
        check_rows_written(rows_read=rows_read, output_dir=files_path)

        return ExtractAndLoad(
            data_path=files_path,
            # `pre_process_files` grava parquet — sem declarar o formato, o
            # `dump_header` chamado por `_sync_staging_schema` procura .csv e
            # não encontra nada (mesmo aviso já existente no flow antigo).
        )

    return extract_load_data


make_pipeline = pipeline_factory(
    DATASET_ID,
    make_get_latest_update,
    make_extract_load_data,
    # Mesma granularidade do flow antigo (`_run_cnes`, que já compara
    # coverage com date_format="%Y-%m" — arquivos DATASUS são mensais).
    date_format="%Y-%m",
)
