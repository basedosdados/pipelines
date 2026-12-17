import datetime
import os
import re
from pathlib import Path
from zipfile import ZipFile

import basedosdados as bd
import pandas as pd
import polars as pl
from dateutil.relativedelta import relativedelta
from prefect import task
from string_utils import asciify

from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.utils import (
    DenatranType,
    available_months,
    call_downloader,
    change_df_header,
    check_file_available,
    clean_breakdown,
    download,
    download_file,
    extract_links_post_2012,
    extraction_pre_2012,
    get_year_month_from_filename,
    guess_header,
    output_file_to_parquet,
    read_breakdown,
    select_table_files,
    treat_uf,
    update_yearmonth,
    verify_file,
    verify_total,
)
from pipelines.utils.metadata.utils import get_api_most_recent_date, get_url
from pipelines.utils.utils import log


@task
def build_paths() -> tuple[Path, Path]:
    input_dir = Path("tmp/br_senatran_estatisticas/input")
    output_dir = Path("tmp/br_senatran_estatisticas/output")
    input_dir.mkdir(exist_ok=True, parents=True)
    output_dir.mkdir(exist_ok=True, parents=True)
    return input_dir, output_dir


@task
def crawl_task(
    # pyrefly: ignore [not-a-type]
    source_max_date: datetime,
    table_id: str,
    temp_dir: str | Path,
    filetype: str,
) -> None:
    """Baixa o arquivo de um mês da frota por tipo.

    De 2013 em diante, baixa da página anual só o arquivo da tabela. Até 2012,
    baixa o zip do ano e extrai dele os arquivos do mês.

    Args:
        source_max_date: Mês a baixar.
        table_id: Tabela, ``uf_tipo`` ou ``municipio_tipo``.
        temp_dir: Pasta onde fica a pasta da tabela.
        filetype: Nome-base do arquivo da tabela, um dos ``*_BASIC_FILENAME``
            de ``constants``.

    Raises:
        ValueError: Se o mês não é válido, ou se a página anual não tem o
            arquivo da tabela no mês.
        RuntimeError: Se a página anual não pode ser lida, ou se o download
            falha.
    """
    year = source_max_date.year
    month = source_max_date.month

    if month not in senatran_constants.MONTHS.value.values():
        raise ValueError("Mês inválido.")
    log("Downloading file")
    table_dir = os.path.join(str(temp_dir), table_id)
    # pyrefly: ignore [unnecessary-type-conversion]
    year_dir_name = os.path.join(str(table_dir), f"{year}")
    Path(year_dir_name).mkdir(exist_ok=True, parents=True)
    if year > 2012:
        try:
            month_files = extract_links_post_2012(month, year, year_dir_name)
        except Exception as e:
            raise RuntimeError(
                f"Falha ao ler a página de {year} na hora de baixar "
                f"{table_id} de {year}-{month:02d}: {e}"
            ) from e

        table_files = select_table_files(
            month_files, table_id, filetype, year, month
        )
        for file_dict in table_files:
            try:
                call_downloader(file_dict)
            except Exception as e:
                raise RuntimeError(
                    f"Falha ao baixar {file_dict['file_url']}: {e}"
                ) from e

    else:
        url = f"{senatran_constants.BASE_URL_PRE_2012.value}/{year}/frota{'_' if year > 2008 else ''}{year}.zip"
        filename = f"{year_dir_name}/dados_anuais.zip"
        download_file(url, filename)
        if year < 2010:
            with ZipFile(filename, "r") as f:
                f.extractall(path=f"{year_dir_name}")
            for aggregate_file in os.listdir(f"{year_dir_name}"):
                if aggregate_file != "dados_anuais.zip":
                    extraction_pre_2012(
                        month,
                        year,
                        year_dir_name,
                        os.path.join(year_dir_name, aggregate_file),
                    )
        else:
            extraction_pre_2012(month, year, year_dir_name, filename)


@task
def get_desired_file_task(
    # pyrefly: ignore [not-a-type]
    source_max_date: datetime,
    download_directory: str,
    table_id: str,
    filetype: str,
) -> str:
    """
    Task to search for the desired file at a specific folder, being it uf_tipo or municipio_tipo

    Args:
        year (int): file year
        download_directory (str | Path): donwload directory
        filetype (str): filetype

    Raises:
        ValueError: No files found

    Returns:
        str: File path
    """
    year = source_max_date.year
    month = source_max_date.month
    log(f"-------- Accessing download directory {download_directory}")
    directory_to_search = os.path.join(
        # pyrefly: ignore [unnecessary-type-conversion]
        str(download_directory),
        table_id,
        f"{year}",
    )
    log(f"-------- Directory to search {directory_to_search}")

    for file in os.listdir(directory_to_search):
        split = file.split(".")
        if re.search(filetype, file) and split[-1] in [
            "xls",
            "xlsx",
        ]:
            match = re.search(r"_(\d+)-\d{4}$", split[0])
            if match and match.group(1) == str(month):
                log(f"-------- The file {file} was selected")
                return os.path.join(directory_to_search, file)
    raise ValueError(
        f"Nenhuma planilha de {table_id} de {year}-{month:02d} em "
        f"{directory_to_search}"
    )


@task
def treat_uf_tipo_task(file: str, output_dir: str | Path) -> pl.DataFrame:
    """Task to treat data from  frota por UF e tipo.


    Args:
        file (str): path to the file to be treated

    Returns:
        pl.DataFrame: final file
    """

    log(f"------- Cleaning {file}")
    valid_ufs = list(senatran_constants.DICT_UFS.value.keys()) + list(
        senatran_constants.DICT_UFS.value.values()
    )
    filename = os.path.split(file)[1]

    try:
        correct_sheet = [  # noqa: RUF015
            sheet
            for sheet in pd.ExcelFile(file).sheet_names
            if sheet != "Glossário"
        ][0]
        df = pd.read_excel(file, sheet_name=correct_sheet)

    except UnicodeDecodeError:
        excel = pd.ExcelFile(file, engine="calamine")
        correct_sheet = next(
            name for name in excel.sheet_names if name != "Glossário"
        )
        df = pd.read_excel(excel, sheet_name=correct_sheet)

    new_df = change_df_header(
        df, guess_header(df=df, type_of_file=DenatranType.UF)
    )
    # This is ad hoc for UF_tipo.

    new_df = new_df.rename(
        columns={new_df.columns[0]: "sigla_uf"}
    )  # Rename for ease of use.

    # pyrefly: ignore [missing-attribute]
    new_df.sigla_uf = new_df.sigla_uf.str.strip()  # Remove whitespace.
    clean_df = new_df[new_df.sigla_uf.isin(valid_ufs)].reset_index(
        drop=True
    )  # Now we get all the actual RELEVANT uf data.
    year, month = get_year_month_from_filename(filename)
    # If the df is all strings, try to get numbers where it makes sense.
    clean_df = clean_df.replace(" -   ", 0)

    # Create a reverse dictionary to replace uf names with uf sigla
    reverse_dict = {v: k for k, v in senatran_constants.DICT_UFS.value.items()}
    clean_df["sigla_uf"] = clean_df["sigla_uf"].map(reverse_dict)

    # clean_df.replace()
    if all(clean_df.dtypes == "object"):
        clean_df = clean_df.apply(pd.to_numeric, errors="ignore")

    clean_pl_df = pl.from_pandas(clean_df).lazy()
    clean_pl_df = verify_total(clean_pl_df.collect())
    # Add year and month
    clean_pl_df = clean_pl_df.with_columns(
        pl.lit(year, dtype=pl.Int64).alias("ano"),
        pl.lit(month, dtype=pl.Int64).alias("mes"),
    )
    clean_pl_df = clean_pl_df.select(pl.exclude("TOTAL"))
    clean_pl_df = clean_pl_df.melt(
        id_vars=["ano", "mes", "sigla_uf"],
        variable_name="tipo_veiculo",
        value_name="quantidade",
    )  # Long format.

    log("-------- Data Wrangling finished")
    output_path = output_file_to_parquet(
        clean_pl_df, table_id="uf_tipo", output_dir=output_dir
    )
    log(f"-------- Data Saved: {output_path}")
    # pyrefly: ignore [bad-return]
    return output_path


@task
def treat_municipio_tipo_task(
    file: str, output_dir: str | Path
) -> pl.DataFrame:
    """Task to treat data from  frota por UF e tipo.


    Args:
        file (str): path to the file to be treated

    Returns:
        pl.DataFrame: final file
    """

    log(f"------- Cleaning {file}")

    bd_municipios = bd.read_sql(
        "select nome, id_municipio, sigla_uf from `basedosdados.br_bd_diretorios_brasil.municipio`",
        from_file=True,
    )

    bd_municipios = pl.from_pandas(bd_municipios)

    filename = os.path.split(file)[1]

    year, month = get_year_month_from_filename(filename)
    correct_sheet = [  # noqa: RUF015
        sheet
        for sheet in pd.ExcelFile(file).sheet_names
        if sheet != "Glossário"
    ][0]

    df = pd.read_excel(file, sheet_name=correct_sheet)
    # Some very janky historical files have an entire first empty column that will break EVERYTHING
    # This checks if they exist and drops them
    if df[df.columns[0]].isna().sum() == len(df):
        df = df.drop(columns=df.columns[0])

    new_df = change_df_header(df, guess_header(df, DenatranType.Municipio))
    new_df = new_df.rename(
        columns={
            new_df.columns[0]: "sigla_uf",
            new_df.columns[1]: "nome_denatran",
        },
    )  # Rename for ease of use.

    # pyrefly: ignore [missing-attribute]
    new_df.sigla_uf = new_df.sigla_uf.str.strip()  # Remove whitespace.
    new_pl_df = pl.from_pandas(new_df)
    new_pl_df = verify_total(new_pl_df)
    new_pl_df = new_pl_df.with_columns(
        pl.col("nome_denatran").apply(asciify).str.to_lowercase(),
        pl.lit(year, dtype=pl.Int64).alias("ano"),
        pl.lit(month, dtype=pl.Int64).alias("mes"),
    )
    new_pl_df = new_pl_df.filter(
        pl.col("nome_denatran") != "municipio nao informado"
    )
    if new_pl_df.shape[0] > bd_municipios.shape[0]:
        log(
            f"Atenção: a base do Denatran tem {new_pl_df.shape[0]} linhas e isso é mais municípios do que a BD com {bd_municipios.shape[0]}",
            "warning",
        )
    dfs = []
    for uf in senatran_constants.DICT_UFS.value:
        dfs.append(treat_uf(new_pl_df, bd_municipios, uf))
    # pyrefly: ignore [bad-specialization]
    full_pl_df = pl.concat(dfs)
    # pyrefly: ignore [missing-attribute]
    full_pl_df = full_pl_df.select(
        pl.exclude("TOTAL", "suggested_nome_ibge", "nome_denatran")
    )
    full_pl_df = full_pl_df.melt(
        id_vars=["ano", "mes", "sigla_uf", "id_municipio"],
        variable_name="tipo_veiculo",
        value_name="quantidade",
    )  # Long format.

    log("-------- Data Wrangling finished")

    output_path = output_file_to_parquet(
        full_pl_df, table_id="municipio_tipo", output_dir=output_dir
    )
    log(f"-------- Data Saved: {output_path}")
    # pyrefly: ignore [bad-return]
    return output_path


@task
def get_latest_date_task(
    table_id: str,
    dataset_id: str,
    input_dir: str | Path,
    filetype: str,
    backfill_start: str | None = None,
) -> tuple[list, list, int | None, str | None]:
    """Task to extract the latest data from available on the data source
    Args:
        table_id (str): table_id from BQ
        dataset_id (str): table_id from BQ
        filetype (str): base name of the table's file, one of the
            ``*_BASIC_FILENAME`` in ``constants``
        backfill_start (str | None): "%Y-%m" seed for a full backfill. When set,
            the registered table coverage is ignored and the walk starts at the
            month AFTER this one. Use to rebuild a table from scratch without
            rewinding the coverage recorded on the production backend.

    Returns:
        [year, month]: most recente date
    """
    if backfill_start:
        senatran_data = datetime.datetime.strptime(
            backfill_start, "%Y-%m"
        ).date()
        log(
            f"Backfill mode: walking from {backfill_start} onwards, "
            "ignoring the coverage registered on the backend"
        )
    else:
        backend = bd.Backend(graphql_url=get_url("prod"))

        senatran_data = get_api_most_recent_date(
            table_id=table_id,
            dataset_id=dataset_id,
            date_format="%Y-%m",
            backend=backend,
        )

    log(f"{senatran_data}")
    year = senatran_data.year
    month = senatran_data.month
    today = datetime.datetime.now().date()

    dates = []
    dates_str = []
    year, month = update_yearmonth(year, month)
    # pyrefly: ignore [unnecessary-type-conversion]
    while datetime.date(int(year), int(month), 1) <= today:
        if year > 2012:
            files_dir = Path(input_dir) / "files"
            files_dir.mkdir(exist_ok=True, parents=True)
            year_dir_name = os.path.join(str(files_dir), f"{year}")
            try:
                files_to_download = extract_links_post_2012(
                    month, year, year_dir_name
                )
                if len(files_to_download) > 0:
                    table_files = select_table_files(
                        files_to_download, table_id, filetype, year, month
                    )
                    check_file_available(table_files[0]["file_url"])
                    date_return = datetime.datetime(year, month, 1)
                    str_return = date_return.strftime("%Y-%m")
                    dates.append(date_return)
                    dates_str.append(str_return)
                    year, month = update_yearmonth(year, month)
                elif (
                    # pyrefly: ignore [unnecessary-type-conversion]
                    datetime.date(int(year), int(month), 1)
                    + relativedelta(month=1)
                    > today
                ):
                    break
                else:
                    year, month = update_yearmonth(year, month)
            except Exception as e:
                log(e, "error")
                raise
        else:
            url = f"{senatran_constants.BASE_URL_PRE_2012.value}/{year}/frota{'_' if year > 2008 else ''}{year}.zip"
            if verify_file(url):
                date_return = datetime.datetime(year, month, 1)
                str_return = date_return.strftime("%Y-%m")
                dates.append(date_return)
                dates_str.append(str_return)
                year, month = update_yearmonth(year, month)
            elif (
                # pyrefly: ignore [unnecessary-type-conversion]
                datetime.date(int(year), int(month), 1)
                + relativedelta(month=1)
                > today
            ):
                break
            else:
                year, month = update_yearmonth(year, month)

    if len(dates) == 0:
        date_return = senatran_data
        str_return = date_return.strftime("%Y-%m")
        dates = [date_return]
        dates_str = [str_return]
    log(f"Ano: {year}, mês: {month}")
    log(f"Available dates: {dates_str}")
    # pyrefly: ignore [bad-return]
    return dates, dates_str, dates[0], dates_str[0]


@task
def get_senatran_date(filename: str) -> datetime.date:
    year, month = get_year_month_from_filename(filename)
    return datetime.date(year, month, 1)


@task
def get_breakdown_months_task(
    table_id: str,
    dataset_id: str,
    layout_key: str,
    backfill_start: str | None = None,
) -> tuple[list, list]:
    """Meses de um recorte ainda não ingeridos.

    Com ``backfill_start`` ("%Y-%m") ignora a cobertura registrada no backend e
    percorre tudo a partir daquele mês — é como se reconstrói uma tabela do zero
    sem mexer na cobertura de um dataset em produção.
    """
    layout = senatran_constants.LAYOUTS.value[layout_key]
    if backfill_start:
        inicio = datetime.datetime.strptime(backfill_start, "%Y-%m").date()
        log(f"Backfill: percorrendo a partir de {backfill_start}")
    else:
        backend = bd.Backend(graphql_url=get_url("prod"))
        inicio = get_api_most_recent_date(
            table_id=table_id,
            dataset_id=dataset_id,
            date_format="%Y-%m",
            backend=backend,
        )

    encontrados = available_months(layout, start_after=inicio)
    datas = [datetime.datetime(a, m, 1) for a, m, _ in encontrados]
    urls = [u for _, _, u in encontrados]
    log(f"{len(datas)} meses disponíveis para {layout.table_id}")
    return datas, urls


@task
def read_municipios_task() -> pl.DataFrame:
    """Lê os municípios do diretório (``nome``, ``id_municipio``, ``sigla_uf``)."""
    return pl.from_pandas(
        bd.read_sql(
            "select nome, id_municipio, sigla_uf "
            "from `basedosdados.br_bd_diretorios_brasil.municipio`",
            from_file=True,
        )
    )


@task
def treat_breakdown_task(
    url: str,
    year: int,
    month: int,
    layout_key: str,
    input_dir: str | Path,
    output_dir: str | Path,
    municipios: pl.DataFrame,
) -> Path:
    """Baixa, limpa e grava um mês de um recorte como parquet particionado.

    ``municipios`` é a saída de ``read_municipios_task``.
    """
    layout = senatran_constants.LAYOUTS.value[layout_key]
    arquivo = download(url, input_dir)
    log(f"------- Baixado {arquivo.name}")

    bruto = read_breakdown(arquivo, layout)
    final, descartadas = clean_breakdown(
        bruto, layout, year, month, municipios
    )
    sem_id = final.filter(pl.col("id_municipio").is_null()).height
    if sem_id:
        raise ValueError(
            f"{arquivo.name}: {sem_id} linhas sem id_municipio — "
            "adicione o município em constants.SUBSTITUTIONS"
        )
    log(
        f"------- {layout.table_id} {year}-{month:02d}: {final.height} linhas "
        f"({descartadas} descartadas)"
    )
    return output_file_to_parquet(
        final, table_id=layout.table_id, output_dir=output_dir
    )
