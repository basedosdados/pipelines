"""
Tasks do dataset br_me_trabalho_domestico.
"""

from pathlib import Path

import pandas as pd
from prefect import task

from pipelines.datasets.br_me_trabalho_domestico.constants import (
    constants as dom_constants,
)
from pipelines.utils.data_tests.rows import check_rows_written
from pipelines.utils.download_rais.constants import (
    constants as download_constants,
)
from pipelines.utils.download_rais.tasks import (
    build_table_paths,
    load_and_materialize,
)
from pipelines.utils.download_rais.utils import (
    connect_ftp,
    detect_data_files,
    download_files_with_retry,
)
from pipelines.utils.tasks import rename_flow_run_dataset_table
from pipelines.utils.utils import log, to_partitions


@task
def crawl_trabalho_domestico_ftp(
    year: int,
    input_dir: Path,
    ftp_host: str = download_constants.FTP_HOST.value,
) -> list[dict]:
    """Baixa o `RAIS_DOM_PUB_<ano>.7z` do ano.

    Args:
        year: Ano dos microdados.
        input_dir: Diretório local de download e extração.
        ftp_host: Host do FTP.

    Returns:
        Erros dos arquivos que esgotaram as tentativas.
    """
    remote_dir = dom_constants.REMOTE_DIR.value
    filename = f"RAIS_DOM_PUB_{year}.7z"

    ftp = connect_ftp(ftp_host, remote_dir)
    log(f"Files to download for {year}: {[filename]}")

    return download_files_with_retry(
        ftp=ftp,
        ftp_host=ftp_host,
        remote_dir=remote_dir,
        filenames=[filename],
        local_dir=Path(input_dir) / str(year),
        label=f"trabalho doméstico year {year}",
    )


@task
def build_partitions(year: int, input_dir: Path, output_dir: Path) -> Path:
    """Limpa e particiona (`ano`, `sigla_uf`) os microdados de um ano.

    Args:
        year: Ano dos microdados.
        input_dir: Diretório com os arquivos extraídos.
        output_dir: Diretório das partições CSV.

    Returns:
        `output_dir`, depois de conferir as linhas gravadas.
    """
    year_input_dir = Path(input_dir) / str(year)
    output_dir = Path(output_dir)

    rows_read = 0

    for csv_file in detect_data_files(year_input_dir):
        log(f"Processing file: {csv_file}")
        df = pd.read_csv(
            csv_file,
            sep=dom_constants.SEP.value,
            encoding="latin1",
            dtype=str,
        )
        df = df.rename(columns=dom_constants.RENAME.value)

        for col in dom_constants.VARS.value:
            if col not in df.columns:
                df[col] = ""

        df = df[dom_constants.VARS.value]

        rows_read += len(df)

        to_partitions(
            data=df,
            partition_columns=["ano"],
            # pyrefly: ignore [bad-argument-type]
            savepath=output_dir,
            file_type="parquet",
        )

    check_rows_written(rows_read=rows_read, output_dir=output_dir)

    return output_dir


def _run_trabalho_domestico(
    dataset_id: str,
    table_id: str,
    years: list[int],
    materialize_after_dump: bool,
    update_metadata: bool,
    target: str,
) -> None:
    rename_flow_run_dataset_table(
        prefix="Dump: ", dataset_id=dataset_id, table_id=table_id
    )

    input_dir, output_dir = build_table_paths(
        table_id, dom_constants.DATASET_DIR.value
    )
    for year in years:
        crawl_trabalho_domestico_ftp(year=year, input_dir=input_dir)
        build_partitions(year=year, input_dir=input_dir, output_dir=output_dir)

    load_and_materialize(
        dataset_id=dataset_id,
        table_id=table_id,
        output_dir=output_dir,
        materialize_after_dump=materialize_after_dump,
        update_metadata=update_metadata,
        target=target,
    )
