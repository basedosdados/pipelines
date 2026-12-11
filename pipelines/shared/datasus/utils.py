"""
General purpose functions for the br_ms_cnes project
"""

import asyncio
import gc
import os
import shutil
import struct
import subprocess
from datetime import datetime
from ftplib import FTP
from pathlib import Path

import aioftp
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dbfread import DBF

from pipelines.shared.datasus.constants import (
    constants as datasus_constants,
)
from pipelines.utils.utils import log


# https://github.com/AlertaDengue/PySUS/blob/main/pysus/data/__init__.py
def stream_dbf(dbf, chunk_size: int):
    """Fetches records in parquet chunks to preserve memory"""
    data = []
    i = 0
    for records in dbf:
        data.append(records)
        i += 1
        if i == chunk_size:
            yield data
            data = []
            i = 0
    else:
        yield data


def decode_column(value):
    """
    Decodes binary data to str
    """
    if isinstance(value, bytes):
        return value.decode(encoding="iso-8859-1").replace("\x00", "")

    if isinstance(value, str):
        # pyrefly: ignore [unnecessary-type-conversion]
        return str(value).replace("\x00", "")
    return value


def dbf_to_parquet(
    dbf: str, table_id: str, file_id: int | str, chunk_size: int
) -> str:
    """
    Parses DBF file into parquet to preserve memory
    """

    path = Path(dbf)
    if path.suffix.lower() != ".dbf":
        raise ValueError(f"Not a DBF file: {path}")

    parquet = path.with_suffix(".parquet")

    dbf = dbf.replace("input", "output")
    path_parts = dbf.split("/")[:-1]
    output_path = os.path.join("/", *path_parts)
    os.makedirs(output_path, exist_ok=True)

    counter_chunk = 0
    try:
        for chunk in stream_dbf(
            DBF(path, encoding="iso-8859-1", raw=True), chunk_size=chunk_size
        ):
            chunk_df = pd.DataFrame(chunk)

            if table_id == "aihs_reduzidas":
                chunk_df = chunk_df[
                    datasus_constants.COLUMNS_TO_KEEP.value["RD"]
                ]
            if table_id == "servicos_profissionais":
                chunk_df = chunk_df[
                    datasus_constants.COLUMNS_TO_KEEP.value["SP"]
                ]

            # pyrefly: ignore [not-callable]
            table = pa.Table.from_pandas(chunk_df.applymap(decode_column))
            log("---- decoding")

            # table = pa.Table.from_pandas(chunk_df)

            log(f"---- {file_id}")
            parquet_filename = f"{table_id}_{file_id}_{counter_chunk}.parquet"
            parquet_filepath = os.path.join(output_path, parquet_filename)

            # pyrefly: ignore [unnecessary-type-conversion]
            pq.write_table(table, where=str(parquet_filepath))
            counter_chunk += 1

            if table_id == "microdados_dengue":
                log(f"---- post processing {table_id=}")
                df = pd.read_parquet(parquet_filepath)

                df = post_process_microdados_dengue(df)

                df.to_parquet(parquet_filepath, index=None, compression="gzip")

                del df

                gc.collect()

    except struct.error as err:
        # unlink .partquer extension and remove dbf file
        Path(path).unlink()
        # parquet.rmdir()
        raise err

    return str(parquet)


def build_blast_dbf(dataset_id: str) -> str:
    """Clona e compila o blast-dbf em `/tmp/<dataset_id>/blast-dbf`.

    Args:
        dataset_id: Conjunto da Base dos Dados.

    Returns:
        O caminho do executável `blast-dbf`.
    """
    blast_dir = os.path.join("/tmp", dataset_id, "blast-dbf")
    os.makedirs(blast_dir, exist_ok=True)
    log("------ Cloning blast-dbf repository")
    subprocess.run(
        ["git", "clone", "https://github.com/eaglebh/blast-dbf", blast_dir],
        check=False,
    )
    log("------ Compiling blast-dbf repository")
    subprocess.run(["make"], cwd=blast_dir, check=True)
    return os.path.join(blast_dir, "blast-dbf")


def dbc_to_dbf(dbc_file: str, blast_dbf: str) -> str:
    """Descompacta um arquivo DBC em DBF, na mesma pasta, e apaga o DBC.

    Args:
        dbc_file: Caminho do arquivo `.dbc`.
        blast_dbf: Caminho do executável `blast-dbf`.

    Returns:
        O caminho do arquivo `.dbf`.

    Raises:
        ValueError: Se o arquivo não tem extensão `.dbc`.
    """
    dbc_path = Path(dbc_file)
    if dbc_path.suffix.lower() != ".dbc":
        raise ValueError(f"Not a DBC file: {dbc_path}")

    dbf_path = dbc_path.with_suffix(".dbf")
    log(f"------ Decompressing {dbc_path.name} file")
    subprocess.run([blast_dbf, str(dbc_path), str(dbf_path)], check=True)
    log(f"------ Removing {dbc_path.name} file")
    dbc_path.unlink()
    return str(dbf_path)


def dbc_files_to_parquet(
    file_list: list[str],
    table_id: str,
    dataset_id: str,
    chunk_size: int = 100000,
    name_by_source_file: bool = False,
) -> str:
    """Converte arquivos DBC em parquet, um arquivo de cada vez.

    Cada arquivo é descompactado, convertido em parquet e tem o DBF apagado
    antes de o próximo arquivo ser descompactado.

    Args:
        file_list: Caminhos dos arquivos `.dbc` baixados do FTP.
        table_id: Tabela da Base dos Dados.
        dataset_id: Conjunto da Base dos Dados.
        chunk_size: Número de linhas de cada arquivo parquet.
        name_by_source_file: Nomeia o parquet pelo arquivo do FTP
            (`producao_ambulatorial_PASP2507a_0.parquet`), e não pela
            posição dele na lista.

    Returns:
        O diretório com os parquets particionados.
    """
    blast_dbf = build_blast_dbf(dataset_id)

    for position, dbc_file in enumerate(file_list):
        dbf_file = dbc_to_dbf(dbc_file=dbc_file, blast_dbf=blast_dbf)
        file_id = Path(dbf_file).stem if name_by_source_file else position
        log(f"-------- Reading {dbf_file}")
        dbf_to_parquet(
            dbf=dbf_file,
            table_id=table_id,
            file_id=file_id,
            chunk_size=chunk_size,
        )
        log(f"------ Removing {Path(dbf_file).name} file")
        Path(dbf_file).unlink()

    shutil.rmtree(os.path.dirname(blast_dbf), ignore_errors=True)
    return os.path.join("/tmp", dataset_id, "output", table_id)


def list_datasus_dbc_files(
    datasus_database: str,
    datasus_database_table: str | None = None,
) -> list:
    """
    Enters FTP server and lists all DBCs files found for a
    a given datasus_database.

    NOTE: It currently supports CNES and SIA databases groups;
    CIHA, SIH, SIM, SINAN, SINASC and PNI are not implemented yet.
    """
    available_dbs = list()
    ftp = FTP("ftp.datasus.gov.br")
    ftp.login()

    try:
        # Adicionar aqui eventuais caminhos de databse
        if datasus_database == "CNES":
            if not datasus_database_table:
                raise ValueError("No group assigned to CNES_group")
            available_dbs.extend(
                ftp.nlst(
                    f"dissemin/publicos/CNES/200508_/Dados/{datasus_database_table}/*.DBC"
                )
            )

        if datasus_database == "SIA":
            if not datasus_database_table:
                raise ValueError("No group assigned to SIA_group")
            available_dbs.extend(
                ftp.nlst(
                    f"dissemin/publicos/SIASUS/200801_/Dados/{datasus_database_table}*.DBC"
                )
            )

        if datasus_database == "SIH":
            if not datasus_database_table:
                raise ValueError("No group assigned to SIH_group")
            available_dbs.extend(
                ftp.nlst(
                    f"dissemin/publicos/SIHSUS/200801_/Dados/{datasus_database_table}*.DBC"
                )
            )

        if datasus_database == "SINAN":
            if not datasus_database_table:
                raise ValueError("No group assigned to SINAN_group")
            available_dbs.extend(
                ftp.nlst(
                    f"dissemin/publicos/SINAN/DADOS/PRELIM/{datasus_database_table}*.DBC"
                )
            )

    except Exception as e:
        raise e

    ftp.close()
    return available_dbs


async def download_chunks(
    dataset_id: str,
    files: list[str],
    output_dir: str,
    chunk_size: int,
    max_parallel: int,
):
    """This function is used to sequentially control the number of concurrent downloads to avoid
    #OSError: [Errno 24] Too many open files

    Args:
        files (List[str]): list of files to download
        output_dir (str): savepath
        chunk_size (int): size of the chunk
        max_parallel (int): number of concurrent downloads
    """

    for i in range(0, len(files), chunk_size):
        chunk = files[i : i + chunk_size]
        await download_files(
            dataset_id=dataset_id,
            files=chunk,
            output_dir=output_dir,
            max_parallel=max_parallel,
        )


async def download_files(
    dataset_id: str, files: list, output_dir: str, max_parallel: int
) -> None:
    """Download files asynchronously and save them in the given output directory

    Args:
        files (list): List of files to download
        output_dir (str): output directory
        max_parallel (int): number of max parallel downloads
    """

    semaphore = asyncio.Semaphore(max_parallel)

    if dataset_id in ["br_ms_sia", "br_ms_cnes", "br_ms_sih"]:
        async with semaphore:
            tasks = [
                download_file(
                    file,
                    f"{output_dir}/{year_month_sigla_uf_parser(file=file)}",
                )
                for file in files
            ]
        await asyncio.gather(*tasks)

    elif dataset_id == "br_ms_sinan":
        async with semaphore:
            tasks = [
                download_file(
                    file, f"{output_dir}/{just_the_year_parser(file=file)}"
                )
                for file in files
            ]
        await asyncio.gather(*tasks)


async def download_file(file: str, output_path: str) -> None:
    """Create connection with DATASUS FTP server using AIOFTP which supports
    Asynchronous download within FTP servers

    Args:
        file (str): A file path to download
        output_path (str): output path to save
    """

    # O FTP do DATASUS derruba conexões com frequência. Antes, a falha era só
    # logada e o arquivo ficava de fora sem aviso; agora tenta de novo e, se
    # não der, propaga o erro.
    attempts = 4
    for attempt in range(1, attempts + 1):
        try:
            log(f"------- Downloading {file} ")
            async with aioftp.Client.context(
                host="ftp.datasus.gov.br",
                # pyrefly: ignore [bad-argument-type]
                parse_list_line_custom=line_file_parser,
                # max wait time for data to be received from the server
                socket_timeout=30,
            ) as client:
                await client.download(file, output_path)
            return
        except (aioftp.StatusCodeError, OSError) as e:
            log(
                f"Download de {file} falhou (tentativa {attempt}/{attempts}): {e!r}"
            )
            if attempt == attempts:
                raise
            await asyncio.sleep(30 * attempt)


def line_file_parser(file_line) -> tuple[list, dict]:
    """This function is used to parse the file line from the FTP server

    Returns:
        Tupple: A tuple containing a list and a dictionary
    """

    line = file_line.decode("utf-8")
    info = {}
    if "<DIR>" in line:
        date, time, _, *name = line.strip().split()
        info["size"] = 0
        # pyrefly: ignore [unsupported-operation]
        info["type"] = "dir"
        name = " ".join(name)
    else:
        date, time, size, name = line.strip().split()
        info["size"] = size
        # pyrefly: ignore [unsupported-operation]
        info["type"] = "file"

    modify = datetime.strptime(" ".join([date, time]), "%m-%d-%y %I:%M%p")
    # pyrefly: ignore [unsupported-operation]
    info["modify"] = modify.strftime("%m/%d/%Y %I:%M%p")

    return name, info


def year_month_sigla_uf_parser(file: str) -> str:
    """receives a DATASUS CNES ST file and parse year, month and sigla_uf
    to create proper partitions

    Returns:
        (str): partition string
    """
    try:
        # parse file name last 8 digits before .DBC
        # file = file[-10:-4]
        file = file.split("/")[-1]

        # parse and build year
        year = "20" + file[4:6]

        # parse and build month
        month = int(file[6:8])

        # parse and build state
        sigla_uf = file[2:4].upper()

    except IndexError as e:
        raise ValueError("Unable to parse month and year from file") from e

    return f"ano={year}/mes={month}/sigla_uf={sigla_uf}"


def just_the_year_parser(file: str) -> str:
    """
    Extracts the year from a file path and returns it as a string.

    Args:
        file (str): The file path.

    Returns:
        str: The year extracted from the file path.

    Raises:
        ValueError: If the year cannot be parsed from the file path.
    """
    try:
        file = file.split("/")[-1]
        year = "20" + file[6:8]
    except IndexError as e:
        raise ValueError("Unable to parse year from file") from e

    return f"ano={year}"


def pre_cleaning_to_utf8(df: pd.DataFrame):
    """This function is used to remove latin1 characters

    Args:
        df (pd.Dataframe): a df
    """

    colums_to_clean = [
        "REGSAUDE",
        "MICR_REG",
        "DISTRSAN",
        "DISTRADM",
        "PF_PJ",
        "NIV_DEP",
        "COD_IR",
        "ESFERA_A",
        "ATIVIDAD",
        "TP_UNID",
        "TURNO_AT",
        "NIV_HIER",
        "TP_PREST",
        "ORGEXPED",
        "AV_ACRED",
        "AV_PNASS",
    ]

    for column in colums_to_clean:
        df[column] = df[column].str.replace(",", "")
        df[column] = df[column].str.replace("¿", "")
        df[column] = df[column].str.rstrip("ª")
        df[column] = df[column].str.rstrip("º")
        df[column] = df[column].str.lstrip("0")

    return df


def check_and_create_column(df: pd.DataFrame, col_name: str) -> pd.DataFrame:
    """
    Check if a column exists in a Pandas DataFrame. If it doesn't, create a new column with the given name
    and fill it with NaN values. If it does exist, do nothing.

    Parameters:
    df (Pandas DataFrame): The DataFrame to check.
    col_name (str): The name of the column to check for or create.

    Returns:
    Pandas DataFrame: The modified DataFrame.
    """
    if col_name not in df.columns:
        df[col_name] = ""
    return df


def if_column_exist_delete(df: pd.DataFrame, col_list: str):
    """Some columns present in cnes st files from 2019 onwards only contain blank values and are not
    registred in any metadata file
    https://cnes.datasus.gov.br/pages/downloads/documentacao.jsp
    It checkes if one of those columns are present in the dataframe and deletes it

    Args:
        df (pd.DataFrame): a cnes st group dataframe
        col_list (str): list of cnes st group dataframe columns to delete

    Returns:
        df (pd.DataFrame): withut the columns in col_list
    """

    for col in col_list:
        if col in df.columns:
            del df[col]

    return df


def post_process_estabelecimento(df: pd.DataFrame) -> pd.DataFrame:
    list_columns_to_delete = [
        "AP01CV07",
        "AP02CV07",
        "AP03CV07",
        "AP04CV07",
        "AP05CV07",
        "AP06CV07",
        "AP07CV07",
    ]

    df = pre_cleaning_to_utf8(df)
    # pyrefly: ignore [bad-argument-type]
    df = if_column_exist_delete(df=df, col_list=list_columns_to_delete)
    df = check_and_create_column(df=df, col_name="NAT_JUR")

    return df


def post_process_profissional(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the profissional table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """

    df = df[datasus_constants.COLUMNS_TO_KEEP.value["PF"]]
    return df


def post_process_leito(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the leito table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["LT"]]
    return df


def post_process_equipamento(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the equipamento table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["EP"]]
    return df


def post_process_equipe(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the equipe table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    standardize_colums = {
        "IDEQUIPE": "ID_EQUIPE",
        "AREA_EQP": "ID_AREA",
    }

    df = df.rename(columns=standardize_colums)

    df = df[datasus_constants.COLUMNS_TO_KEEP.value["EQ"]]

    return df


def post_process_estabelecimento_ensino(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the estabelecimento_ensino table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["EE"]]
    return df


def post_process_dados_complementares(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the dados_complementares table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["DC"]]

    return df


def post_process_estabelecimento_filantropico(
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Apply custom post-process to the estabelecimento_filantropico table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["EF"]]
    return df


def post_process_gestao_metas(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the gestao_metas table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["GM"]]
    return df


def post_process_habilitacao(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the habilitacao table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = check_and_create_column(df=df, col_name="NAT_JUR")
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["HB"]]
    return df


def post_process_incentivos(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the incentivos table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["IN"]]
    return df


def post_process_regra_contratual(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the regra_contratual table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["RC"]]
    return df


def post_process_servico_especializado(df: pd.DataFrame) -> pd.DataFrame:
    """Apply custom post-process to the servico_especializado table

    Args:
        df (pd.DataFrame): a pd.DataFrame

    Returns:
        pd.DataFrame: a pd.DataFrame
    """
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["SR"]]
    return df


def post_process_microdados_dengue(df: pd.DataFrame) -> pd.DataFrame:
    # path = list_datasus_dbc_files('SINAN', 'DENG')

    # df['ano'] = '20' + str(path[43:45])
    for new_column in datasus_constants.COLUMNS_TO_KEEP.value["DENG"]:
        if new_column not in df.columns:
            df[new_column] = ""
    df = df[datasus_constants.COLUMNS_TO_KEEP.value["DENG"]]
    # df.drop(columns=['ano'], inplace=True)
    df = df.rename(columns={"SG_UF_NOT": "sigla_uf_notificacao"})
    return df
