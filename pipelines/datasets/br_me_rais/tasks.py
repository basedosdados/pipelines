"""
Tasks for br_me_rais
"""

import gc
import re
from pathlib import Path

import basedosdados as bd
import numpy as np
import pandas as pd
from prefect import task

from pipelines.constants import constants as utils_constants
from pipelines.datasets.br_me_rais.constants import constants as rais_constants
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
    fill_absent_columns,
)
from pipelines.utils.metadata.utils import get_api_most_recent_date
from pipelines.utils.tasks import rename_flow_run_dataset_table
from pipelines.utils.utils import log, to_partitions


@task
def resolve_vinculos_table_id(
    year: int, table_id: str, split_year: int = 2023
) -> str:
    """Route 2023+ vinculos data to a separate table to avoid GCS schema conflicts."""
    # pyrefly: ignore [unnecessary-type-conversion]
    if "vinculos" in table_id and int(year) >= split_year:
        return f"{table_id}_2023"
    return table_id


@task
def get_table_last_year(dataset_id: str, table_id: str) -> int:
    """Return the most recent year already materialized in the BD table."""
    backend = bd.Backend(graphql_url=utils_constants.API_URL.value["prod"])
    date_str = get_api_most_recent_date(
        dataset_id=dataset_id,
        table_id=table_id,
        backend=backend,
        date_format="%Y",
    )
    last_year = int(str(date_str)[:4])
    log(f"Table last year: {last_year}")
    return last_year


@task
def generate_year_range(
    table_last_year: int, source_last_year: int
) -> list[int]:
    """Return the list of years to fetch: from (table_last_year + 1) to source_last_year."""
    start = max(table_last_year + 1, rais_constants.START_YEAR.value)
    years = list(range(start, source_last_year + 1))
    log(f"Years to process: {years}")
    return years


@task
def crawl_rais_ftp(
    year: int,
    table_id: str,
    input_dir: Path,
    ftp_host: str = download_constants.FTP_HOST.value,
) -> list[dict]:
    """Download all .7z files for a given year and table from RAIS FTP."""
    year_dir = str(year)
    remote_dir = f"{rais_constants.REMOTE_DIR.value}/{year_dir}"

    ftp = connect_ftp(ftp_host, remote_dir)

    if table_id == "microdados_estabelecimentos":
        files_to_download = [rais_constants.ESTAB_FILE.value]
    else:
        all_files = ftp.nlst()
        files_to_download = sorted(
            f
            for f in all_files
            if re.match(r"RAIS_VINC_PUB_.+\.7z", f, re.IGNORECASE)
        )

    log(f"Files to download for {table_id} {year}: {files_to_download}")

    return download_files_with_retry(
        ftp=ftp,
        ftp_host=ftp_host,
        remote_dir=remote_dir,
        filenames=files_to_download,
        local_dir=Path(input_dir) / year_dir,
        label=f"{table_id} year {year}",
    )


@task
def build_partitions(
    table_id: str,
    year: int,
    input_dir: Path,
    output_dir: Path,
) -> Path:
    """Clean and partition RAIS data for one year, writing CSV output."""
    year_input_dir = Path(input_dir) / str(year)
    output_dir = Path(output_dir)

    df_municipio = bd.read_sql(
        "SELECT id_municipio, id_municipio_6, sigla_uf FROM `basedosdados-dev.br_bd_diretorios_brasil.municipio`",
        billing_project_id="basedosdados-dev",
        from_file=True,
    )

    if table_id == "microdados_estabelecimentos":
        rows_read = _build_estab_partitions(
            year, year_input_dir, output_dir, df_municipio
        )
    else:
        rows_read = _build_vinculos_partitions(
            year, year_input_dir, output_dir, df_municipio
        )

    check_rows_written(rows_read=rows_read, output_dir=output_dir)

    return output_dir


def _build_estab_partitions(
    year: int,
    input_dir: Path,
    output_dir: Path,
    df_municipio: pd.DataFrame,
) -> int:
    df_uf = bd.read_sql(
        "SELECT id_uf, sigla FROM `basedosdados-dev.br_bd_diretorios_brasil.uf`",
        billing_project_id="basedosdados-dev",
        from_file=True,
    )

    csv_file = detect_data_files(input_dir)[0]
    log(f"Processing establishments file: {csv_file}")

    rename = rais_constants.ESTAB_RENAME.value
    vars_list = rais_constants.ESTAB_VARS.value

    invalid_codes = [
        "0000",
        "00000",
        "000000",
        "0000000",
        "0000-1",
        "000-1",
        "998",
        "999",
        "9999",
        "9997",
        "00",
        "-1",
    ]
    numeric_cols = [
        "id_municipio",
        "quantidade_vinculos_ativos",
        "quantidade_vinculos_clt",
        "quantidade_vinculos_estatutarios",
        "tamanho",
        "indicador_cei_vinculado",
        "indicador_pat",
        "indicador_simples",
        "indicador_rais_negativa",
        "indicador_atividade_ano",
    ]

    rows_read = 0

    for df in pd.read_csv(
        csv_file,
        encoding="latin1",
        sep=",",
        dtype=str,
        chunksize=download_constants.CHUNK_SIZE.value,
    ):
        df = df.rename(columns=rename)
        df["ano"] = str(year)

        df["municipio"] = df["municipio"].astype(str)
        df = df.merge(
            df_municipio[["id_municipio", "id_municipio_6"]],
            left_on="municipio",
            right_on="id_municipio_6",
            how="left",
        )
        df = df.drop(columns=["id_municipio_6", "municipio"])

        df["uf"] = df["uf"].astype(str)
        df = df.merge(df_uf, left_on="uf", right_on="id_uf", how="left")
        df = df.drop(columns=["id_uf", "uf"])
        df = df.rename(columns={"sigla": "sigla_uf"})
        df["sigla_uf"] = df["sigla_uf"].replace(np.nan, "IGNORADO")

        fill_absent_columns(
            df,
            vars_list,
            rais_constants.ESTAB_ABSENT_IN_SOURCE.value,
            csv_file,
        )

        df = df[vars_list]

        df = df.apply(
            lambda col: col.str.strip() if col.dtype == "object" else col
        )

        for col in [
            "bairros_sp",
            "distritos_sp",
            "bairros_fortaleza",
            "bairros_rj",
            "regioes_administrativas_df",
            "cnae_2",
            "cnae_2_subclasse",
            "subsetor_ibge",
            "subatividade_ibge",
        ]:
            df[col] = df[col].replace(invalid_codes, "")

        df["natureza_juridica"] = df["natureza_juridica"].replace(
            ["9990", "9999"], ""
        )
        df["cep"] = df["cep"].replace("0", "")

        for old, new in [
            ("CNPJ", "1"),
            ("Cnpj", "1"),
            ("01", "1"),
            ("1", "1"),
        ]:
            df["tipo"] = df["tipo"].replace(old, new)
        df["tipo"] = df["tipo"].replace(["CAEPF", "Caepf"], "2")
        df["tipo"] = df["tipo"].replace(
            ["CEI", "Cei", "CEI/CNO", "Cei/Cno", "CNO", "Cno", "03", "3"], "3"
        )

        df[numeric_cols] = df[numeric_cols].apply(
            pd.to_numeric, errors="coerce"
        )

        rows_read += len(df)

        to_partitions(
            data=df,
            partition_columns=["ano", "sigla_uf"],
            # pyrefly: ignore [bad-argument-type]
            savepath=output_dir,
            file_type="csv",
        )

        del df
        gc.collect()

    return rows_read


def _build_vinculos_partitions(
    year: int,
    input_dir: Path,
    output_dir: Path,
    df_municipio: pd.DataFrame,
) -> int:
    rename = rais_constants.VINCULOS_RENAME.value
    vars_list = rais_constants.VINCULOS_VARS.value

    invalid_codes_bairros = [
        "0000",
        "00000",
        "000000",
        "0000000",
        "0000-1",
        "000-1",
        "9999",
        "9997",
    ]
    invalid_codes_general = [
        "0000",
        "00000",
        "000000",
        "0000000",
        "0000-1",
        "000-1",
    ]

    monetary_vars = [
        "tempo_emprego",
        "valor_remuneracao_janeiro",
        "valor_remuneracao_fevereiro",
        "valor_remuneracao_marco",
        "valor_remuneracao_abril",
        "valor_remuneracao_maio",
        "valor_remuneracao_junho",
        "valor_remuneracao_julho",
        "valor_remuneracao_agosto",
        "valor_remuneracao_setembro",
        "valor_remuneracao_outubro",
        "valor_remuneracao_novembro",
        "valor_remuneracao_dezembro",
        "valor_remuneracao_dezembro_sm",
        "valor_remuneracao_media",
        "valor_remuneracao_media_sm",
    ]

    # Process each regional file sequentially to manage 2GB+ memory
    regional_files = detect_data_files(input_dir)

    rows_read = 0

    for csv_file in regional_files:
        log(f"Processing vinculos file: {csv_file}")

        for df in pd.read_csv(
            csv_file,
            sep=",",
            encoding="latin1",
            low_memory=False,
            chunksize=download_constants.CHUNK_SIZE.value,
            dtype=str,
        ):
            df = df.rename(columns=rename)
            df["ano"] = str(year)

            df[["municipio", "id_municipio_trabalho"]] = df[
                ["municipio", "id_municipio_trabalho"]
            ].astype(str)

            df = df.merge(
                df_municipio,
                left_on="municipio",
                right_on="id_municipio_6",
                how="left",
            )
            df = df.merge(
                df_municipio,
                left_on="id_municipio_trabalho",
                right_on="id_municipio_6",
                how="left",
            )
            df = df.drop(
                columns=[
                    "id_municipio_trabalho",
                    "municipio",
                    "id_municipio_6_x",
                    "id_municipio_6_y",
                    "sigla_uf_y",
                ]
            )
            df = df.rename(
                columns={
                    "id_municipio_x": "id_municipio",
                    "sigla_uf_x": "sigla_uf",
                    "id_municipio_y": "id_municipio_trabalho",
                }
            )
            df["sigla_uf"] = df["sigla_uf"].replace([np.nan, "NI"], "IGNORADO")

            fill_absent_columns(
                df,
                vars_list,
                rais_constants.VINCULOS_ABSENT_IN_SOURCE.value,
                csv_file,
            )

            df = df[vars_list]

            df = df.apply(
                lambda col: col.str.strip() if col.dtype == "object" else col
            )

            for col in [
                "bairros_rj",
                "bairros_sp",
                "bairros_fortaleza",
                "distritos_sp",
                "regioes_administrativas_df",
            ]:
                df[col] = df[col].replace(invalid_codes_bairros, "")

            for col in [
                "cbo_1994",
                "cbo_2002",
                "cnae_1",
                "cnae_2",
                "cnae_2_subclasse",
                "ano_chegada_brasil",
            ]:
                df[col] = df[col].replace(invalid_codes_general, "")

            df["mes_admissao"] = df["mes_admissao"].replace("00", "")
            df["mes_desligamento"] = df["mes_desligamento"].replace("00", "")
            df["motivo_desligamento"] = df["motivo_desligamento"].replace(
                "0", ""
            )
            df["causa_desligamento_1"] = df["causa_desligamento_1"].replace(
                "99", ""
            )
            df["raca_cor"] = df["raca_cor"].replace("99", "9")
            df["natureza_juridica"] = df["natureza_juridica"].replace(
                ["9990", "9999"], ""
            )

            df["tipo_estabelecimento"] = df["tipo_estabelecimento"].replace(
                ["CNPJ", "Cnpj", "01", "1"], "1"
            )
            df["tipo_estabelecimento"] = df["tipo_estabelecimento"].replace(
                "CAEPF", "2"
            )
            df["tipo_estabelecimento"] = df["tipo_estabelecimento"].replace(
                ["CEI", "Cei", "CEI/CNO", "Cei/Cno", "CNO", "Cno", "03", "3"],
                "3",
            )

            for var in monetary_vars:
                df[var] = (
                    df[var]
                    .astype(str)
                    .str.replace(",", ".", regex=False)
                    .replace("n/d", np.nan)
                    .astype(float)
                )

            rows_read += len(df)

            to_partitions(
                data=df,
                partition_columns=["ano", "sigla_uf"],
                # pyrefly: ignore [bad-argument-type]
                savepath=output_dir,
                file_type="csv",
            )

            del df
            gc.collect()

    return rows_read


def _run_rais(
    dataset_id: str,
    table_id: str,
    year: int,
    materialize_after_dump: bool,
    update_metadata: bool,
    target: str,
    force_run: bool = False,
    resolve_vinculos: bool = False,
) -> None:
    rename_flow_run_dataset_table(
        prefix="Dump: ", dataset_id=dataset_id, table_id=table_id
    )

    effective_table_id = (
        resolve_vinculos_table_id(year=year, table_id=table_id)
        if resolve_vinculos
        else table_id
    )

    input_dir, output_dir = build_table_paths(
        effective_table_id, rais_constants.DATASET_DIR.value
    )
    crawl_rais_ftp(year=year, table_id=effective_table_id, input_dir=input_dir)
    build_partitions(
        table_id=effective_table_id,
        year=year,
        input_dir=input_dir,
        output_dir=output_dir,
    )

    load_and_materialize(
        dataset_id=dataset_id,
        table_id=effective_table_id,
        output_dir=output_dir,
        materialize_after_dump=materialize_after_dump,
        update_metadata=update_metadata,
        target=target,
    )
