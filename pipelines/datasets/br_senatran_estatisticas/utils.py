"""Funções do br_senatran_estatisticas usadas pelas tasks de ``tasks.py``.

São dois grupos:

- ``uf_tipo`` e ``municipio_tipo``: extração dos links
  (``extract_links_post_2012``, ``extraction_pre_2012``), download e
  tratamento das planilhas de frota por tipo de veículo.
- os 7 recortes ``municipio_*`` (fim do arquivo, de
  ``fix_utf8_read_as_latin1`` em diante): as planilhas têm o mesmo formato,
  ``UF | Município | <dimensões> | quantidade``, e só mudam as colunas de
  dimensão. Todos são tratados pelo mesmo código, a partir da configuração em
  ``constants.LAYOUTS``.
"""

import datetime
import difflib
import io
import os
import re
import subprocess
import time
import unicodedata
import urllib.parse
from enum import Enum
from pathlib import Path
from zipfile import ZipFile

import basedosdados as bd
import pandas as pd
import polars as pl
import requests
from bs4 import BeautifulSoup
from dateutil import relativedelta
from rarfile import RarFile
from string_utils import asciify

from pipelines.datasets.br_senatran_estatisticas.constants import Layout
from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.utils.utils import log, to_partitions


class DenatranType(Enum):
    """Tipo de arquivo de frota por tipo de veículo: município ou UF."""

    Municipio = "Municipio"
    UF = "UF"


def update_yearmonth(year: str | int, month: str | int):
    """Devolve o ano e o mês seguintes.

    Args:
        year: Ano.
        month: Mês, de 1 a 12.

    Returns:
        Ano e mês do mês seguinte.
    """
    if isinstance(year, str):
        year = int(year)
    if isinstance(month, str):
        month = int(month)
    new_date = (
        datetime.datetime(year=year, month=month, day=1)
        + relativedelta.relativedelta(months=1)
    ).date()

    return new_date.year, new_date.month


def guess_header(
    df: pd.DataFrame, type_of_file: DenatranType, max_header_guess: int = 10
) -> int:
    """Procura a linha de cabeçalho de uma planilha de frota por tipo.

    Compara as colunas e as primeiras linhas com o cabeçalho esperado do tipo
    de arquivo. Uma linha é cabeçalho quando ao menos 60% das colunas batem.

    Args:
        df: Planilha lida.
        type_of_file: Tipo do arquivo, que define o cabeçalho esperado.
        max_header_guess: Quantas linhas, a partir da primeira, são
            examinadas.

    Returns:
        -1 se as colunas já são o cabeçalho; senão, o índice da última linha
        que bate, ou 0 se nenhuma bate.

    Raises:
        ValueError: Se ``type_of_file`` não é ``UF`` nem ``Municipio``.
    """
    possible_headers = []
    if type_of_file == DenatranType.UF:
        expected_header = senatran_constants.UF_TIPO_HEADER.value
    elif type_of_file == DenatranType.Municipio:
        expected_header = senatran_constants.MUNICIPIO_TIPO_HEADER.value
    else:
        raise ValueError("Unrecognized type of dataframe.")
    current_header = [c for c in df.columns]
    equal_column_names = [
        (x, y)
        for x, y in zip(expected_header, current_header, strict=False)
        if x == y
    ]
    if len(equal_column_names) / len(expected_header) >= 0.6:
        return -1
    header_guess = 0
    while header_guess < max_header_guess:
        if len(df) - 1 < header_guess:
            break
        current_row = df.iloc[header_guess].to_list()
        equal_column_names = [
            (x, y)
            for x, y in zip(expected_header, current_row, strict=False)
            if x == y
        ]
        if len(equal_column_names) / len(expected_header) >= 0.6:
            possible_headers.append(header_guess)
        header_guess += 1
    if possible_headers:
        return max(possible_headers)
    return 0


def change_df_header(df: pd.DataFrame, header_row: int) -> pd.DataFrame:
    """Usa uma linha da planilha como cabeçalho e descarta as anteriores.

    Args:
        df: Planilha.
        header_row: Índice da linha de cabeçalho, como devolvido por
            ``guess_header``; -1 mantém o cabeçalho atual.

    Returns:
        A planilha com o novo cabeçalho, sem a linha dele e as anteriores.
    """
    if header_row == -1:
        return df
    new_header = df.iloc[header_row]
    new_df = df[(header_row + 1) :].reset_index(drop=True)
    # pyrefly: ignore [no-matching-overload]
    new_df = new_df.rename(columns=new_header)
    return new_df


def is_int_row(row):
    """Diz se todos os valores da linha, menos o primeiro, são inteiros.

    Args:
        row: Linha da planilha.

    Returns:
        ``True`` se todos os valores a partir do segundo convertem para
        ``int``.
    """
    str_row = [str(x) for x in row[1:]]

    for element in str_row:
        try:
            int(element)
        except ValueError:
            return False

    return True


def get_year_month_from_filename(filename: str) -> tuple[int, int]:
    """Lê o ano e o mês de um nome no formato ``<nome>_<mês>-<ano>.xls[x]``.

    Args:
        filename: Nome do arquivo, como gravado por ``make_file_path``.

    Returns:
        Ano e mês.

    Raises:
        ValueError: Se o nome não segue o formato.
    """
    match = re.search(r"(\w+)_(\d{1,2})-(\d{4})\.(xls|xlsx)$", filename)
    if match:
        month = match.group(2)
        year = match.group(3)
        log(f"{year} && {month}")
        return int(year), int(month)
    else:
        raise ValueError("No match found")


# pyrefly: ignore [bad-return]
def verify_total(df: pl.DataFrame) -> pl.DataFrame:
    """Confere a coluna ``TOTAL`` contra a soma das colunas numéricas.

    Se alguma linha não fecha, divide por 10 uma coluna de cada vez até a soma
    fechar.

    Args:
        df: Planilha em formato largo, com a coluna ``TOTAL``.

    Returns:
        A planilha; com uma coluna dividida por 10, se foi preciso.

    Raises:
        ValueError: Se a soma não fecha com nenhuma coluna dividida por 10.
    """

    def calculate_total(df):
        """Soma, por linha, as colunas numéricas menos ``TOTAL``."""
        columns_for_total = df.select(
            [col for col in df.columns if df[col].dtype != pl.Utf8]
        ).select(pl.exclude("TOTAL"))
        calculated_total = columns_for_total.select(
            pl.fold(
                acc=pl.lit(0),
                function=lambda acc, x: acc + x,
                exprs=pl.col("*"),
            ).alias("calculated_total")
        )["calculated_total"]
        return calculated_total

    calculated_total = calculate_total(df)
    mask = df["TOTAL"] != calculated_total

    if mask.sum() != 0:
        columns_to_try = df.select(
            [col for col in df.columns if df[col].dtype != pl.Utf8]
        ).select(pl.exclude("TOTAL"))

        for col in columns_to_try.columns:
            new_df = clean_dirty_data(df=df, column_name=col)
            new_calculated_total = calculate_total(new_df)
            mask = new_df["TOTAL"] != new_calculated_total
            if mask.sum() == 0:
                return new_df
        if mask.sum() != 0:
            raise ValueError(
                "A coluna de TOTAL da base original tem inconsistências e é diferente da soma das demais colunas."
            )
    else:
        return df


def clean_dirty_data(
    df: pl.DataFrame, column_name: str = "QUADRICICLO"
) -> pl.DataFrame:
    """Divide uma coluna por 10 e a converte para inteiro.

    Args:
        df: Planilha em formato largo.
        column_name: Coluna a dividir.

    Returns:
        A planilha com a coluna dividida.
    """
    old_column = df[column_name]
    new_column = old_column / 10
    return df.with_columns(new_column.cast(pl.Int32).alias(column_name))


def fix_suggested_nome_ibge(row: tuple[str, ...]) -> str:
    """Aplica ``constants.SUBSTITUTIONS`` ao nome sugerido do diretório.

    Args:
        row: Linha com ``sigla_uf`` e ``nome_denatran`` nas duas primeiras
            posições e o nome sugerido na última.

    Returns:
        O nome de ``SUBSTITUTIONS`` para o par (UF, nome do Senatran), se
        houver; senão, o nome sugerido.

    Raises:
        ValueError: Se a UF ou o nome do Senatran não é texto.
    """
    key = (row[0], row[1])
    if (not isinstance(row[0], str)) or (not isinstance(row[1], str)):
        raise ValueError("This is not a valid key to be checked.")
    if key in senatran_constants.SUBSTITUTIONS.value:
        return senatran_constants.SUBSTITUTIONS.value[key]
    else:
        return row[-1]


def verify_match_ibge(
    denatran_uf: pl.DataFrame, ibge_uf: pl.DataFrame
) -> None:
    """Junta os municípios do Senatran aos do diretório pelo nome sugerido.

    Registra no log, como erro, os municípios que ficaram sem
    ``id_municipio``.

    Args:
        denatran_uf: Municípios do Senatran de uma UF, com
            ``suggested_nome_ibge``.
        ibge_uf: Municípios do diretório na mesma UF.

    Returns:
        A junção (left join), com ``id_municipio`` nulo nos municípios sem
        par.
    """
    joined_df = denatran_uf.join(
        ibge_uf,
        left_on=["suggested_nome_ibge", "sigla_uf"],
        right_on=["nome", "sigla_uf"],
        how="left",
    )
    mismatched_rows = joined_df.filter(pl.col("id_municipio").is_null())
    if len(mismatched_rows) > 0:
        error_message = "Os seguintes municípios falharam: \n"
        for row in mismatched_rows.rows(named=True):
            error_message += f"{row['nome_denatran']} ({row['sigla_uf']})\n"
        log(error_message, "error")
    # pyrefly: ignore [bad-return]
    return joined_df


def get_city_name_ibge(denatran_name: str, ibge_uf: pl.DataFrame) -> str:
    """Acha o nome do diretório mais parecido com o nome do Senatran.

    Args:
        denatran_name: Nome do município no arquivo do Senatran.
        ibge_uf: Municípios do diretório na mesma UF, com a coluna ``nome``.

    Returns:
        O nome mais parecido (``difflib.get_close_matches``), em minúsculas,
        ou string vazia se nenhum é parecido o bastante.
    """
    matches = difflib.get_close_matches(
        denatran_name.lower(), ibge_uf["nome"].str.to_lowercase(), n=1
    )
    if matches:
        return matches[0]
    else:
        # sem erro aqui, para o verify_match_ibge listar de uma vez todos os
        # municípios sem par
        return ""


def download_file(url: str, filename: str) -> None:
    """Baixa um arquivo e o grava em disco.

    Troca ``arquivos-denatran`` por ``arquivos-senatran`` na URL antes de
    baixar.

    Args:
        url: Endereço do arquivo.
        filename: Caminho onde gravar.

    Raises:
        requests.HTTPError: Se a resposta não é de sucesso.
    """
    new_url = url.replace("arquivos-denatran", "arquivos-senatran")
    log(new_url)
    response = requests.get(new_url, headers=senatran_constants.HEADERS.value)
    response.raise_for_status()
    with open(filename, "wb") as f:
        f.write(response.content)

    log(f"Download of {filename} complete")


def verify_file(
    url: str,
) -> bool:
    """Diz se uma URL responde com status 200.

    Troca ``arquivos-denatran`` por ``arquivos-senatran`` na URL antes de
    consultar.

    Args:
        url: Endereço do arquivo.

    Returns:
        ``True`` se o GET devolve 200.
    """
    log(f"Verify {url}")
    new_url = url.replace("arquivos-denatran", "arquivos-senatran")
    log(new_url)
    response = requests.get(new_url, headers=senatran_constants.HEADERS.value)
    return response.status_code == 200


def check_file_available(
    url: str,
    retry_waits: tuple[int, ...] = senatran_constants.VERIFY_RETRY_WAITS.value,
) -> None:
    """Confere se um arquivo da fonte responde com status 200.

    Tenta uma vez e, se o status é outro, tenta de novo depois de esperar cada
    um dos ``retry_waits``, em segundos.

    Args:
        url: Endereço do arquivo.
        retry_waits: Segundos de espera antes de cada nova tentativa.

    Raises:
        RuntimeError: Se nenhuma tentativa devolve 200.
    """
    attempts = len(retry_waits) + 1
    for attempt in range(attempts):
        if attempt:
            time.sleep(retry_waits[attempt - 1])
        if verify_file(url):
            return
    raise RuntimeError(
        f"O arquivo {url} está na página, mas não respondeu com status 200 "
        f"em {attempts} tentativas."
    )


def generic_extractor(dest_path_file: str):
    """Extrai de um .zip ou .rar os arquivos de UF e de município.

    Cada arquivo do pacote cujo nome contém ``UF`` ou ``munic`` é extraído na
    pasta do pacote e renomeado com o nome do pacote e a própria extensão.

    Args:
        dest_path_file: Caminho do .zip ou .rar.

    Raises:
        ValueError: Se o arquivo não é .zip nem .rar.
    """
    extension = dest_path_file.split(".")[-1]
    if extension == "rar":
        extractor_function = RarFile
    elif extension == "zip":
        extractor_function = ZipFile
    else:
        raise ValueError(f"Unsupported type {extension} for compressed file.")
    with extractor_function(dest_path_file, "r") as f:
        compressed_filename = f.filename
        # pyrefly: ignore [missing-attribute]
        compressed_filename_split = compressed_filename.split("/")
        directory = "/".join(
            compressed_filename_split[: len(compressed_filename_split) - 1]
        )
        for file in f.infolist():
            log(file)
            if (
                re.search("UF|munic", file.filename, re.IGNORECASE)
                and not file.is_dir()
            ):
                new_extension = file.filename.split(".")[-1]
                # pyrefly: ignore [missing-attribute]
                new_filename = f"{f.filename.split('.')[0]}.{new_extension}"
                f.extract(file.filename, path=directory)
                os.rename(f"{directory}/{file.filename}", new_filename)


# pyrefly: ignore [bad-return]
def make_file_path(file_info: dict, ext: bool = True) -> str:
    """Monta o caminho local de um arquivo de frota por tipo.

    A partir de 2013, o nome sai do texto do link, sem números nem hífens. Até
    2012, sai do nome-base do tipo de arquivo, com o mês lido do nome
    original. Nos dois casos termina em ``_<mês>-<ano>``.

    Args:
        file_info: Dados do arquivo (``ano``, ``mes``, ``raw_file_name``,
            ``file_extension``, ``type_of_file``, ``destination_dir``).
        ext: Se acrescenta a extensão ao caminho; só vale a partir de 2013.

    Returns:
        O caminho. Até 2012, ``None`` quando o nome original não tem mês ou
        tem outro mês que não ``mes``.

    Raises:
        ValueError: Até 2012, se ``type_of_file`` não é ``UF`` nem
            ``Municipio``.
    """
    if "ano" in file_info:
        year = int(file_info["ano"])
        if year > 2012:
            raw_file_name = asciify(file_info["raw_file_name"])
            if year == 2013:
                raw_file_name = raw_file_name.replace(
                    "tipo", "uf e tipo"
                ).replace("Municipio", "municipio e tipo")
            file_name = (
                re.sub(r"\d+|\-", "", raw_file_name, flags=re.UNICODE)
                .lower()
                .strip()
            )
            file_name = re.sub(
                "\\s+", "_", file_name, flags=re.UNICODE
            ).lower()
            file_path = (
                file_info["destination_dir"]
                + f"/{file_name}"
                + f"_{file_info['mes']}"
                + f"-{year}"
            )
            if ext:
                file_path += f".{file_info['file_extension']}"
            log(f"FILEPATH:{file_path}")
            return file_path

        else:
            if file_info["type_of_file"] == DenatranType.UF:
                raw_filename = senatran_constants.UF_TIPO_BASIC_FILENAME.value
                if year > 2005:
                    regex_to_search = r"UF\s+([^\s\d]+\s*)*([12]\d{3})"
                else:
                    regex_to_search = (
                        rf"UF[_\s]?([^\s\d]+\s*)_{str(year)[2:4]}"
                    )
            elif file_info["type_of_file"] == DenatranType.Municipio:
                raw_filename = (
                    senatran_constants.MUNIC_TIPO_BASIC_FILENAME.value
                )
                if year > 2003:
                    regex_to_search = rf"Munic\.?\s*(.*?)\s*\.?{year}"
                else:
                    regex_to_search = rf"Mun\w*_(.*?)_{str(year)[2:4]}"
            else:
                log(file_info)
                raise ValueError
            match = re.search(regex_to_search, file_info["raw_file_name"])

            if match:
                if (year == 2004 or year == 2005) and file_info[
                    "type_of_file"
                ] == DenatranType.Municipio:
                    month_value = int(match.group(1))
                else:
                    month_in_file = match.group(1).lower().replace(".", "")
                    month_value = senatran_constants.MONTHS.value.get(
                        str(month_in_file).lower()
                    ) or senatran_constants.MONTHS_SHORT.value.get(
                        str(month_in_file).lower()
                    )
                if file_info["file_extension"] == "":
                    extension = str(file_info["raw_file_name"]).split(".")[-1]
                else:
                    extension = file_info["file_extension"]
                file_path = (
                    file_info["destination_dir"]
                    + f"/{raw_filename}_{month_value}-{year}.{extension}"
                )
                if month_value == int(file_info["mes"]):
                    log(f"FILEPATH:{file_path}")
                    return file_path


def call_downloader(file_info: dict):
    """Baixa um arquivo de frota por tipo e, se for compactado, o extrai.

    Args:
        file_info: Dados do arquivo, como em ``make_file_path``, com
            ``file_url``.
    """
    file_path = make_file_path(file_info)
    log(f"File path: {file_path}")
    if file_info["file_extension"] in ["xlsx", "xls"]:
        download_file(file_info["file_url"], file_path)
    elif (
        file_info["file_extension"] == "zip"
        or file_info["file_extension"] == "rar"
    ):
        download_file(file_info["file_url"], file_path)
        generic_extractor(file_path)


def extract_links_post_2012(
    month: int, year: int, directory: str | Path
) -> list[dict]:
    """Lista os arquivos de frota por UF e por município de um mês.

    Lê a página anual ``frota-de-veiculos-<ano>`` e procura os links pelo
    texto deles, comparado sem acento, e dos títulos dos blocos, que trazem o
    mês e o ano entre parênteses.

    Args:
        month: Mês, de 1 a 12.
        year: Ano, a partir de 2013.
        directory: Pasta onde os arquivos serão gravados.

    Returns:
        Um dicionário por arquivo, com as chaves de ``make_file_path`` e
        ``file_url``. Lista vazia se a página não tem link de arquivo de frota
        e é mais antiga que a do ano anterior, ou é a do ano corrente em
        janeiro ou fevereiro.

    Raises:
        requests.HTTPError: Se a página do ano corrente ou a do anterior não
            tem link de arquivo de frota e responde com erro que não é 404.
        ValueError: Se a página do ano anterior, ou a do ano corrente fora de
            janeiro e fevereiro, não tem nenhum link de arquivo de frota.
    """
    url = f"{senatran_constants.BASE_URL_POST_2012.value}/frota-de-veiculos-{year}"
    response = requests.get(url, headers=senatran_constants.HEADERS.value)
    soup = BeautifulSoup(response.text, "html.parser")

    tags = soup.find_all(
        lambda tag: (
            (tag.name == "div" and "pageBreak" in tag.get("class", []))
            or tag.name == "p"
        )
    )
    tags_of_interest = [
        tag
        for tag in tags
        if (
            tag.a
            and not re.search(
                re.compile(
                    r"Q*uantidade\s*.+",
                    re.I,
                ),
                asciify(tag.a.text),
            )
            and re.search(
                re.compile(
                    r"(F*rota\s*(por)*\s*(UF\s*e*\s*Tipo\s*(de)*\s*Veiculo)|(Municipio\s*e*\s*Tipo))",
                    re.I,
                ),
                asciify(tag.a.text),
            )
        )
        or (
            tag.find("strong")
            and re.search(
                re.compile(r"F*rota\s*.+", re.I), tag.find("strong").text
            )
            and not re.search(
                re.compile(r"Q*uantidade\s*.+", re.I), tag.find("strong").text
            )
        )
    ]
    # Página recente sem nenhum link de arquivo de frota quer dizer que o
    # formato dos links mudou, e não que o mês ainda não saiu. Páginas mais
    # antigas são puladas para não travar uma carga histórica, e a do ano
    # corrente pode estar vazia ou nem existir em janeiro e fevereiro.
    today = datetime.date.today()
    has_files = any(
        file_link(str(anchor.get("href") or ""))
        for tag in tags_of_interest
        for anchor in tag.select("a")
    )
    if not has_files:
        recent_page = year >= today.year - 1
        if recent_page and response.status_code != 404:
            response.raise_for_status()
        if recent_page and not (year == today.year and today.month <= 2):
            raise ValueError(
                f"Nenhum link de arquivo de frota em {url} "
                f"(HTTP {response.status_code}). O formato da página pode ter mudado."
            )
        # sem arquivos não há o que procurar nos títulos, que podem nem ter data
        return []

    tags_of_interest.reverse()
    valid_links = []
    matched_year = None
    matched_month = None
    matched_date = datetime.date(year=year, month=month, day=1)
    ref_date = datetime.date(year=year, month=month, day=1)
    i = 0
    while i < len(tags_of_interest) and matched_date <= ref_date:
        current_tag = tags_of_interest[i]
        title_index = i + 1
        parent_txt = tags_of_interest[
            title_index if title_index < len(tags_of_interest) else i
        ].get_text(" ", strip=True)

        parent_match = re.search(
            r"(?i)\(\s*([\w]+)(?:\s\w*\s*)(\d{4})\s*\)", parent_txt
        )

        if not parent_match and i < len(tags_of_interest) + 2:
            title_index += 1
            parent_txt = tags_of_interest[title_index].get_text(
                " ", strip=True
            )
            parent_match = re.search(
                r"(?i)\(\s*([\w]+)(?:\s\w*\s*)(\d{4})\s*\)", parent_txt
            )
        if parent_match:
            matched_month = parent_match.group(1)
            matched_year = parent_match.group(2)
            matched_date = datetime.date(
                year=int(matched_year),
                month=int(
                    # pyrefly: ignore [bad-argument-type]
                    senatran_constants.MONTHS.value.get(
                        str(matched_month).lower()
                    )
                ),
                day=1,
            )

        if current_tag.find("a"):
            for child_node in current_tag.select("a"):
                txt = child_node.text
                if "quantidade" not in txt.lower():
                    link = file_link(str(child_node.get("href") or ""))
                    file_url, file_name = link or ("", "")
                    match = re.search(r"(?i)\.(xls|xlsx|rar|zip)$", file_name)
                    search_municipio = re.search(
                        "municipio", asciify(txt), flags=re.IGNORECASE
                    )
                    search_uf = re.search("tipo|uf", txt, flags=re.IGNORECASE)
                    if (
                        match
                        and (search_uf or search_municipio)
                        and senatran_constants.MONTHS.value.get(
                            str(matched_month).lower()
                        )
                        == int(month)  # pyrefly: ignore [unnecessary-type-conversion]
                        and matched_year == str(year)
                    ):
                        info = {
                            "raw_file_name": txt,
                            "file_url": file_url,
                            "mes": month,
                            "ano": year,
                            "file_extension": match.group(1).lower(),
                            "type_of_file": DenatranType.Municipio
                            if search_municipio
                            else DenatranType.UF,
                            "destination_dir": str(directory),
                        }
                        valid_links.append(info)
        i += 1
    log(f"There are {len(valid_links)} valid links.")
    return valid_links


def select_table_files(
    month_files: list[dict],
    table_id: str,
    filetype: str,
    year: int,
    month: int,
) -> list[dict]:
    """Separa, entre os arquivos de um mês, os de uma tabela.

    Escolhe pelo nome que ``make_file_path`` dá ao arquivo.

    Args:
        month_files: Arquivos do mês, de ``extract_links_post_2012``.
        table_id: Tabela, ``uf_tipo`` ou ``municipio_tipo``.
        filetype: Nome-base do arquivo da tabela, um dos ``*_BASIC_FILENAME``
            de ``constants``.
        year: Ano.
        month: Mês, de 1 a 12.

    Returns:
        Os arquivos da tabela.

    Raises:
        ValueError: Se nenhum arquivo é da tabela.
    """
    table_files = [
        file_info
        for file_info in month_files
        if re.search(filetype, os.path.basename(make_file_path(file_info)))
    ]
    if not table_files:
        raise ValueError(
            f"A página de {year} não tem o arquivo de {table_id} de "
            f"{year}-{month:02d}"
        )
    return table_files


def extraction_pre_2012(
    month: int, year: int, year_dir_name: str, zip_file: str
):
    """Extrai de um zip anual, até 2012, os arquivos de um mês.

    Classifica cada arquivo do zip como de UF ou de município pelo nome e
    grava na pasta do ano, com o nome de ``make_file_path``, só os do mês
    pedido. Ignora arquivo que não é .zip.

    Args:
        month: Mês, de 1 a 12.
        year: Ano, até 2012.
        year_dir_name: Pasta do ano, onde os arquivos são gravados.
        zip_file: Caminho do zip.
    """
    if not zip_file.endswith(".zip"):
        return
    with ZipFile(zip_file, "r") as g:
        compressed_files = [file for file in g.infolist() if not file.is_dir()]
        for _, file in enumerate(compressed_files):
            file_path = None
            split_file_name = file.filename.split("/")[-1]
            split_file_name = split_file_name.split(".")
            raw_file_name = ".".join([split for split in split_file_name[:-1]])
            file_info = {
                "raw_file_name": raw_file_name,
                "file_url": None,
                "mes": month,
                "ano": year,
                "file_extension": split_file_name[-1],
                "type_of_file": "",
                # pyrefly: ignore [unnecessary-type-conversion]
                "destination_dir": str(year_dir_name),
            }

            if re.search("Tipo", raw_file_name, re.IGNORECASE) or re.search(
                r"Tipo[-\s]UF", zip_file.split("/")[-1]
            ):
                # pyrefly: ignore [bad-assignment]
                file_info["type_of_file"] = DenatranType.UF
            elif re.search(r"Mun\w*", raw_file_name, re.IGNORECASE):
                # pyrefly: ignore [bad-assignment]
                file_info["type_of_file"] = DenatranType.Municipio

            try:
                file_path = make_file_path(file_info=file_info, ext=True)
            except Exception as e:
                log(e)
            if file_path:
                log(file_path)
                g.extract(file, path=year_dir_name)
                os.rename(f"{year_dir_name}/{file.filename}", file_path)


def treat_uf(
    denatran_df: pl.DataFrame, ibge_df: pl.DataFrame, uf: str
) -> None:
    """Casa os municípios do Senatran de uma UF com os do diretório.

    Sugere para cada município o nome mais parecido do diretório, aplica
    ``SUBSTITUTIONS`` e junta pelo nome. Registra no log, como aviso, nomes
    sugeridos repetidos e nomes que não estão no diretório.

    Args:
        denatran_df: Frota por município, com ``sigla_uf`` e
            ``nome_denatran``.
        ibge_df: Municípios do diretório (``nome``, ``id_municipio``,
            ``sigla_uf``).
        uf: Sigla da UF.

    Returns:
        Os municípios da UF com ``id_municipio``, como em
        ``verify_match_ibge``.
    """
    denatran_uf = denatran_df.filter(pl.col("sigla_uf") == uf)
    ibge_uf = ibge_df.filter(pl.col("sigla_uf") == uf)
    ibge_uf = ibge_uf.with_columns(
        pl.col("nome").apply(asciify).str.to_lowercase()
    )
    municipios_na_bd = ibge_uf["nome"].to_list()
    suggested_name_ibge = denatran_uf["nome_denatran"].apply(
        lambda x: get_city_name_ibge(x, ibge_uf)
    )
    denatran_uf = denatran_uf.with_columns(
        suggested_name_ibge.alias("suggested_nome_ibge")
    )
    denatran_uf = denatran_uf.with_columns(
        denatran_uf.apply(fix_suggested_nome_ibge)["map"].alias(
            "suggested_nome_ibge"
        )
    )
    municipios_no_denatran = denatran_uf["suggested_nome_ibge"].to_list()
    d = set(municipios_no_denatran) - set(municipios_na_bd)
    municipios_duplicados = (
        denatran_uf.groupby("suggested_nome_ibge")
        .count()
        .filter(pl.col("count") > 1)
    )
    if not municipios_duplicados.is_empty():
        log(
            f"Existem municípios com mesmo nome do IBGE em {uf}! São eles {municipios_duplicados['suggested_nome_ibge'].to_list()}",
            "warning",
        )
    if d:
        # This here is probably impossible and shouldn't happen due to the matching coming from the BD data.
        # The set difference might occur the other way around, but still, better safe.
        log(f"Existem municípios em {uf} que não estão na BD.", "warning")
    return verify_match_ibge(denatran_uf, ibge_uf)


def output_file_to_parquet(
    df: pl.DataFrame,
    table_id: str,
    output_dir: str | Path,
) -> Path:
    """Grava a tabela em parquet particionado por ``ano`` e ``mes``.

    Todas as colunas são gravadas como texto, e o nulo continua nulo.

    Args:
        df: Tabela tratada.
        table_id: Tabela, usada como nome da subpasta.
        output_dir: Pasta de saída.

    Returns:
        A pasta da tabela, ``<output_dir>/<table_id>``.
    """

    pd_df = df.with_columns(pl.all().cast(pl.Utf8)).to_pandas()
    savepath = Path(output_dir) / table_id

    to_partitions(
        pd_df,
        partition_columns=["ano", "mes"],
        savepath=savepath.as_posix(),
        file_type="parquet",
    )
    return savepath


# pyrefly: ignore [bad-return]
def get_data_from_prod(dataset_id: str, table_id: str) -> list:
    """Lê os CSV da staging de uma tabela no bucket ``basedosdados-dev``.

    Lê os arquivos em ``staging/<dataset_id>/<table_id>/`` e acrescenta as
    colunas de partição a partir do caminho.

    Args:
        dataset_id: Conjunto.
        table_id: Tabela.

    Returns:
        Os arquivos concatenados, ou ``None`` se não há nenhum.
    """

    storage = bd.Storage(dataset_id=dataset_id, table_id=table_id)
    blobs = list(
        storage.client["storage_staging"]
        .bucket("basedosdados-dev")
        .list_blobs(prefix=f"staging/{storage.dataset_id}/{storage.table_id}/")
    )

    dfs = []

    for blob in blobs:
        partitions = re.findall(r"\w+(?==)", blob.name)
        if len(set(partitions)) == 0:
            df = pd.read_csv(blob.public_url)
            dfs.append(df)
        else:
            columns2add = list(set(partitions))
            df = pd.read_csv(blob.public_url)
            for column in columns2add:
                df[column] = blob.name.split(column + "=")[1].split("/")[0]
            dfs.append(df)
    if dfs:
        df = pd.concat(dfs)

        # pyrefly: ignore [bad-return]
        return df


def fix_utf8_read_as_latin1(text: str | None) -> str | None:
    """Desfaz texto UTF-8 lido como Latin-1 (``NÃ£o`` volta a ``Não``).

    Args:
        text: Texto da célula.

    Returns:
        O texto reparado; o original, se não tem ``Ã`` nem ``Â`` ou se não
        reverte sem erro.
    """
    if text is None or ("Ã" not in text and "Â" not in text):
        return text
    for encoding in ("latin-1", "cp1252"):
        try:
            return text.encode(encoding).decode("utf-8")
        except UnicodeError:
            continue
    return text


def normalize(text: str) -> str:
    """Normaliza um nome de arquivo ou cabeçalho para comparação.

    Decodifica escapes de URL, remove acentos, passa para minúsculas e troca
    cada sequência de caracteres não alfanuméricos por ``_``.

    Args:
        text: Texto a normalizar.

    Returns:
        O texto normalizado, sem ``_`` nas pontas.
    """
    text = urllib.parse.unquote(text)
    text = unicodedata.normalize("NFKD", text)
    text = text.encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def filename_from_url(url: str) -> str:
    """Extrai o nome do arquivo de um link do gov.br.

    Tira o sufixo ``/@@download/file``, se houver, e decodifica o último
    trecho do caminho. Um trecho que termina em hífen e extensão, sem ponto
    (``...-janeiro-2020-xlsx``), ganha o ponto (``...-janeiro-2020.xlsx``).

    Args:
        url: Link absoluto ou relativo.

    Returns:
        O nome do arquivo, como ``frota_cor_outubro_2026.xlsx``.
    """
    path = urllib.parse.urlsplit(url).path
    path = re.sub(r"/@@download/file/?$", "", path)
    filename = urllib.parse.unquote(path.rstrip("/").rsplit("/", 1)[-1])
    extensions = "|".join(senatran_constants.FILE_EXTENSIONS.value)
    return re.sub(rf"-({extensions})$", r".\1", filename, flags=re.I)


def file_link(href: str) -> tuple[str, str] | None:
    """Devolve a URL absoluta e o nome de um link de planilha ou pacote.

    Args:
        href: ``href`` do link na página.

    Returns:
        ``(url absoluta, nome do arquivo)``, com a URL mantendo o sufixo
        ``/@@download/file``; ``None`` se o nome não termina numa extensão de
        ``constants.FILE_EXTENSIONS`` ou se contém ``/`` ou ``\\`` depois de
        decodificado.
    """
    filename = filename_from_url(href)
    if "/" in filename or "\\" in filename:
        return None
    extensions = "|".join(senatran_constants.FILE_EXTENSIONS.value)
    if not re.search(rf"\.({extensions})$", filename, re.I):
        return None
    return urllib.parse.urljoin("https://www.gov.br", href), filename


def month_from_filename(filename: str) -> int | None:
    """Lê o mês do nome de um arquivo de recorte.

    Procura no nome normalizado, como palavra, um dos nomes de
    ``constants.MONTH_ALIASES``, dos mais longos aos mais curtos.

    Args:
        filename: Nome do arquivo.

    Returns:
        O mês, de 1 a 12, ou ``None`` se o nome não tem mês.
    """
    normalized = normalize(filename)
    aliases = senatran_constants.MONTH_ALIASES.value
    for name in sorted(aliases, key=len, reverse=True):
        if re.search(rf"(?:^|_){name}(?:_|$|\d)", normalized):
            return aliases[name]
    return None


def matches_layout(filename: str, layout: Layout) -> bool:
    """Diz se um arquivo é do recorte, pelo nome.

    O nome normalizado casa se tem, como palavra, um dos ``layout.tokens``,
    ou se, sem os ``_``, o trecho logo depois de ``municipio`` (com ou sem
    ``e``) começa com um dos ``layout.glued_tokens``, como em
    ``3_frotaporufmunicipiocombustivel_jan2014``. Nome com um dos
    ``layout.excludes`` nunca casa.

    Args:
        filename: Nome do arquivo.
        layout: Recorte.

    Returns:
        ``True`` se o arquivo é do recorte.
    """
    normalized = normalize(filename)
    if any(bad in normalized for bad in layout.excludes):
        return False
    if any(
        re.search(rf"(?:^|_){re.escape(t)}(?:_|$)", normalized)
        for t in layout.tokens
    ):
        return True
    compact = normalized.replace("_", "")
    if "municipio" not in compact:
        return False
    rest = compact.split("municipio", 1)[1]
    candidates = [rest, rest[1:]] if rest.startswith("e") else [rest]
    return any(
        candidate.startswith(token)
        for candidate in candidates
        for token in layout.glued_tokens
    )


def extract_breakdown_links(
    year: int,
    layout: Layout,
    session: requests.Session | None = None,
) -> dict[int, str]:
    """Lista os arquivos de um recorte na página anual do gov.br.

    Fica o arquivo cujo nome é do recorte (``matches_layout``) e tem mês.
    Entre arquivos do mesmo mês, fica o nome sem ``copy`` e, empatando, o
    mais curto.

    Args:
        year: Ano da página.
        layout: Recorte.
        session: Sessão HTTP; sem ela, abre uma nova.

    Returns:
        ``{mês: url absoluta}``.

    Raises:
        requests.HTTPError: Se a página não responde com sucesso.
    """
    session = session or requests.Session()
    url = f"{senatran_constants.BASE_URL_POST_2012.value}/frota-de-veiculos-{year}"
    response = session.get(
        url, headers=senatran_constants.HEADERS.value, timeout=180
    )
    response.raise_for_status()
    soup = BeautifulSoup(response.text, "html.parser")

    candidates: dict[int, list[str]] = {}
    for anchor in soup.find_all("a", href=True):
        link = file_link(str(anchor["href"]))
        if link is None:
            continue
        absolute, filename = link
        if not matches_layout(filename, layout):
            continue
        month = month_from_filename(filename)
        if month is None:
            continue
        candidates.setdefault(month, []).append(absolute)

    resolved: dict[int, str] = {}
    for month, urls in candidates.items():
        resolved[month] = sorted(
            urls,
            key=lambda u: (
                "copy" in normalize(filename_from_url(u)),
                len(filename_from_url(u)),
            ),
        )[0]
    return resolved


class UnsupportedArchiveError(RuntimeError):
    """O arquivo compactado não pôde ser extraído ou não tem planilha."""


def _spreadsheet_from_archive(path: Path) -> Path:
    """Extrai um .zip ou .rar e devolve a planilha ou o banco Access de dentro.

    Extrai na pasta ``<nome>_extraido``, ao lado do pacote. Uma planilha tem
    preferência sobre um banco Access.

    Args:
        path: Caminho do .zip ou .rar.

    Returns:
        O caminho do primeiro .xlsx ou .xls extraído, em ordem alfabética, ou,
        se não há planilha, o do primeiro .mdb ou .accdb.

    Raises:
        ValueError: Se a extensão não é .zip nem .rar.
        UnsupportedArchiveError: Se a extração falha ou o pacote não tem
            planilha nem banco Access.
    """
    extension = path.suffix.lower().lstrip(".")
    if extension == "zip":
        opener = ZipFile
    elif extension == "rar":
        opener = RarFile
    else:
        raise ValueError(f"Extensão não suportada: {extension}")

    destino = path.parent / f"{path.stem}_extraido"
    destino.mkdir(parents=True, exist_ok=True)
    try:
        with opener(path) as arquivo:  # type: ignore[operator]
            arquivo.extractall(path=destino)
    except Exception as erro:
        raise UnsupportedArchiveError(
            f"Não foi possível extrair {path.name}: {erro}"
        ) from erro

    extraidos = sorted(destino.rglob("*"))
    planilhas = [f for f in extraidos if f.suffix.lower() in {".xlsx", ".xls"}]
    if planilhas:
        return planilhas[0]
    bancos = [
        f
        for f in extraidos
        if f.suffix.lower() in senatran_constants.ACCESS_SUFFIXES.value
    ]
    if bancos:
        return bancos[0]
    raise UnsupportedArchiveError(
        f"Nenhuma planilha nem banco Access dentro de {path.name}"
    )


def _read_access(path: Path) -> pd.DataFrame:
    """Lê a tabela de um banco Access (.mdb ou .accdb) com o ``mdbtools``.

    O banco precisa ter uma tabela de dados só. As tabelas
    ``<tabela>_ImportErrors``, em que o Access registra as células que não
    conseguiu importar, são ignoradas. A coluna ``Identificação``, número de
    linha que o Access acrescenta, sai.

    Args:
        path: Caminho do banco.

    Returns:
        A tabela, com todas as colunas como texto.

    Raises:
        UnsupportedArchiveError: Se o ``mdbtools`` não está instalado, se a
            leitura falha ou se o banco não tem exatamente uma tabela de
            dados.
    """
    erros_de_importacao = senatran_constants.ACCESS_IMPORT_ERRORS_SUFFIX.value
    try:
        tabelas = subprocess.run(
            ["mdb-tables", "-1", str(path)],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.splitlines()
        tabelas = [
            tabela
            for tabela in tabelas
            if tabela.strip()
            and not tabela.lower().endswith(erros_de_importacao)
        ]
        if len(tabelas) != 1:
            raise UnsupportedArchiveError(
                f"{path.name}: esperava uma tabela, encontrou {tabelas}"
            )
        csv = subprocess.run(
            ["mdb-export", str(path), tabelas[0]],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    except FileNotFoundError as erro:
        raise UnsupportedArchiveError(
            f"{path.name}: o mdbtools não está instalado ({erro.filename})"
        ) from erro
    except subprocess.CalledProcessError as erro:
        raise UnsupportedArchiveError(
            f"Não foi possível ler {path.name}: {erro.stderr.strip()}"
        ) from erro
    frame = pd.read_csv(io.StringIO(csv), dtype=str)
    if normalize(frame.columns[0]) == "identificacao":
        frame = frame.iloc[:, 1:]
    return frame


def read_breakdown(
    path: str | Path,
    layout: Layout,
    continuation_min_rows: int = senatran_constants.CONTINUATION_MIN_ROWS.value,
) -> pl.DataFrame:
    """Lê um arquivo de recorte, com as colunas já renomeadas.

    Aceita .xlsx/.xls ou um .zip/.rar com a planilha, ou um banco Access
    (``_read_access``), dentro. Lê como texto as abas, menos o glossário e
    as vazias, recorta cada uma, por posição,
    nas colunas ``nome_uf``, ``nome_denatran``, dimensões e ``quantidade``,
    e empilha a primeira com as que são continuação dela. Uma aba é
    continuação se a aba lida antes dela tem pelo menos
    ``continuation_min_rows`` linhas ou se o nome dela começa com
    "Continuação"; senão, é ignorada, com um aviso no log.

    Args:
        path: Caminho do arquivo baixado.
        layout: Recorte.
        continuation_min_rows: Linhas que uma aba precisa ter para a aba
            seguinte ser lida como continuação dela.

    Returns:
        As linhas da primeira aba e das continuações, com todas as colunas
        como texto e as células vazias como nulo.

    Raises:
        ValueError: Se não há aba com dados, ou se uma aba com dados tem
            menos colunas que o recorte pede.
    """
    path = Path(path)
    if path.suffix.lower() in {".zip", ".rar"}:
        path = _spreadsheet_from_archive(path)
    access = path.suffix.lower() in senatran_constants.ACCESS_SUFFIXES.value
    if access:
        sheets = [path.name]
    else:
        excel = pd.ExcelFile(path)
        sheets = [
            s for s in excel.sheet_names if normalize(str(s)) != "glossario"
        ]
    if not sheets:
        raise ValueError(f"Nenhuma aba de dados em {path}")
    expected = 2 + len(layout.dimensions) + 1
    colunas = ["nome_uf", "nome_denatran", *layout.dimensions, "quantidade"]

    partes = []
    for aba in sheets:
        if access:
            parte = _read_access(path)
        else:
            parte = pd.read_excel(path, sheet_name=aba, dtype=str)
        if parte.dropna(how="all").empty:
            continue
        if partes:
            previous_is_full = len(partes[-1]) >= continuation_min_rows
            named_continuation = normalize(str(aba)).startswith(
                senatran_constants.CONTINUATION_SHEET_PREFIX.value
            )
            if not (previous_is_full or named_continuation):
                log(
                    f"{path.name} [{aba}]: aba ignorada; o nome não começa "
                    f'com "Continuação" e a aba anterior tem '
                    f"{len(partes[-1])} linhas, menos que as "
                    f"{continuation_min_rows} de uma aba que continua na "
                    "seguinte",
                    "warning",
                )
                continue
        if parte.shape[1] < expected:
            raise ValueError(
                f"{path} [{aba}]: esperava >= {expected} colunas para o "
                f"recorte {layout.table_id}, encontrou {parte.shape[1]}"
            )
        parte = parte.iloc[:, :expected]
        parte.columns = colunas
        partes.append(parte)

    if not partes:
        raise ValueError(f"Nenhuma aba com dados em {path}")
    frame = (
        partes[0] if len(partes) == 1 else pd.concat(partes, ignore_index=True)
    )
    return pl.from_pandas(frame.astype("string"))


def build_municipio_lookup(
    nomes: pl.DataFrame, ibge: pl.DataFrame
) -> pl.DataFrame:
    """Monta o cruzamento ``(sigla_uf, nome_denatran) -> id_municipio``.

    Trabalha sobre os nomes distintos de cada UF: sugere o nome mais parecido
    do diretório, aplica ``SUBSTITUTIONS`` e junta pelo nome.

    Args:
        nomes: Pares ``sigla_uf`` e ``nome_denatran`` do arquivo.
        ibge: Municípios do diretório (``nome``, ``id_municipio``,
            ``sigla_uf``).

    Returns:
        Uma linha por ``(sigla_uf, nome_denatran)``, com ``id_municipio``
        nulo quando o nome não tem par.

    Raises:
        ValueError: Se nenhuma UF tem município para cruzar.
    """
    pieces = []
    for uf in sorted(nomes["sigla_uf"].unique().to_list()):
        nomes_uf = nomes.filter(pl.col("sigla_uf") == uf).unique(
            subset=["nome_denatran"]
        )
        ibge_uf = ibge.filter(pl.col("sigla_uf") == uf).with_columns(
            pl.col("nome")
            .apply(
                lambda n: normalize(n).replace("_", " "),
                return_dtype=pl.Utf8,
            )
            .alias("nome")
        )
        if ibge_uf.is_empty() or nomes_uf.is_empty():
            continue
        # ibge_uf ligado como default: sem isso o lambda captura a variável
        # do laço por referência (ruff B023)
        sugerido = nomes_uf["nome_denatran"].apply(
            lambda x, _ibge=ibge_uf: get_city_name_ibge(x, _ibge),
            return_dtype=pl.Utf8,
        )
        nomes_uf = nomes_uf.with_columns(sugerido.alias("suggested_nome_ibge"))
        nomes_uf = nomes_uf.with_columns(
            nomes_uf.apply(fix_suggested_nome_ibge)["map"].alias(
                "suggested_nome_ibge"
            )
        )
        pieces.append(
            nomes_uf.join(
                ibge_uf.select(["nome", "sigla_uf", "id_municipio"]),
                left_on=["suggested_nome_ibge", "sigla_uf"],
                right_on=["nome", "sigla_uf"],
                how="left",
            ).select(["sigla_uf", "nome_denatran", "id_municipio"])
        )
    if not pieces:
        raise ValueError("Nenhum município pôde ser cruzado com o IBGE")
    return pl.concat(pieces)


def clean_breakdown(
    frame: pl.DataFrame,
    layout: Layout,
    year: int,
    month: int,
    ibge: pl.DataFrame,
) -> tuple[pl.DataFrame, int]:
    """Transforma um recorte bruto no formato final da tabela.

    Troca o nome da UF pela sigla, descarta as linhas sem UF reconhecida e as
    de "município não informado", acrescenta ``id_municipio``, ``ano`` e
    ``mes``, converte a quantidade em inteiro (``"58.0"`` vira 58 e
    ``"1.000"`` vira 1000), repara o texto das dimensões e soma as linhas que
    ficam com a mesma chave depois de tirar os espaços das pontas. Dimensão
    nula continua nula; município sem nome fica sem ``id_municipio``.

    Args:
        frame: Saída de ``read_breakdown``.
        layout: Recorte.
        year: Ano do arquivo.
        month: Mês do arquivo.
        ibge: Municípios do diretório (``nome``, ``id_municipio``,
            ``sigla_uf``).

    Returns:
        A tabela final e o número de linhas descartadas.
    """
    reverse_ufs = {
        normalize(nome): sigla
        for sigla, nome in senatran_constants.DICT_UFS.value.items()
    }

    frame = frame.with_columns(
        pl.col("nome_uf")
        .apply(lambda x: reverse_ufs.get(normalize(x)), return_dtype=pl.Utf8)
        .alias("sigla_uf"),
        pl.col("nome_denatran")
        .apply(asciify, return_dtype=pl.Utf8)
        .str.to_lowercase()
        .fill_null("")
        .alias("nome_denatran"),
    )

    descartadas = frame.filter(
        pl.col("sigla_uf").is_null()
        | (pl.col("nome_denatran") == "municipio nao informado")
    )
    frame = frame.filter(
        pl.col("sigla_uf").is_not_null()
        & (pl.col("nome_denatran") != "municipio nao informado")
    )

    lookup = build_municipio_lookup(
        frame.select(["sigla_uf", "nome_denatran"]), ibge
    )
    frame = frame.join(lookup, on=["sigla_uf", "nome_denatran"], how="left")

    frame = frame.with_columns(
        pl.lit(year, dtype=pl.Int64).alias("ano"),
        pl.lit(month, dtype=pl.Int64).alias("mes"),
        pl.col("id_municipio").cast(pl.Utf8).alias("id_municipio"),
        pl.col("quantidade")
        .str.strip_chars()
        .str.replace(r"\.0$", "")
        .str.replace_all(r"[^0-9-]", "")
        .cast(pl.Int64, strict=False)
        .alias("quantidade"),
    )

    final = frame.select(
        [
            "ano",
            "mes",
            "sigla_uf",
            "id_municipio",
            *layout.dimensions,
            "quantidade",
        ]
    )
    final = final.with_columns(
        [
            pl.col(dim)
            .apply(fix_utf8_read_as_latin1, return_dtype=pl.Utf8)
            .str.strip_chars()
            .alias(dim)
            for dim in layout.dimensions
        ]
    )

    chave = ["ano", "mes", "sigla_uf", "id_municipio", *layout.dimensions]
    final = final.group_by(chave, maintain_order=True).agg(
        pl.when(pl.col("quantidade").is_null().all())
        .then(None)
        .otherwise(pl.col("quantidade").sum())
        .alias("quantidade")
    )

    return final, len(descartadas)


class NoFilesOnPageError(RuntimeError):
    """A página anual que deveria ter o recorte não tem arquivo dele."""


def _page_not_found(erro: Exception) -> bool:
    """Diz se o erro é uma resposta HTTP 404.

    Args:
        erro: Exceção levantada ao ler a página.

    Returns:
        ``True`` se ``erro`` é um ``requests.HTTPError`` com status 404.
    """
    return (
        isinstance(erro, requests.HTTPError)
        and erro.response is not None
        and erro.response.status_code == 404
    )


def reference_date(year: int, month: int) -> datetime.date:
    """Devolve o primeiro dia do mês.

    Args:
        year: Ano.
        month: Mês, de 1 a 12.

    Returns:
        A data ``<year>-<month>-01``.
    """
    return datetime.date(year, month, 1)


def available_months(
    layout: Layout,
    start_after: datetime.date,
    today: datetime.date | None = None,
    session: requests.Session | None = None,
) -> list[tuple[int, int, str]]:
    """Lista os meses publicados de um recorte posteriores a ``start_after``.

    Lê cada página anual uma vez, do ano de ``start_after`` (ou de
    ``constants.FIRST_BREAKDOWN_YEAR``) até o ano de ``today``. Pula página
    mais antiga que a do ano anterior que não abre, e a do ano corrente com
    404 em janeiro.

    Args:
        layout: Recorte.
        start_after: Último mês já carregado; entram só os meses depois dele.
        today: Data de referência; sem ela, hoje.
        session: Sessão HTTP; sem ela, abre uma nova.

    Returns:
        ``[(ano, mês, url), …]`` em ordem cronológica, até ``today``.

    Raises:
        requests.RequestException: Se a página do ano corrente ou a do
            anterior não abre, fora o 404 do ano corrente em janeiro.
        NoFilesOnPageError: Se a página do ano corrente não tem arquivo do
            recorte ou, em janeiro, se nem ela nem a do ano anterior têm.
    """
    session = session or requests.Session()
    today = today or datetime.date.today()
    encontrados: list[tuple[int, int, str]] = []
    links_por_ano: dict[int, dict[int, str]] = {}
    first_year = max(
        start_after.year, senatran_constants.FIRST_BREAKDOWN_YEAR.value
    )
    for year in range(first_year, today.year + 1):
        try:
            links = extract_breakdown_links(year, layout, session=session)
        except Exception as erro:
            # A página do ano corrente pode ainda não existir no começo do ano.
            if (
                year == today.year
                and today.month == 1
                and _page_not_found(erro)
            ):
                continue
            # As páginas dos dois últimos anos sempre existem: se uma delas não
            # pode ser lida, o flow tem que falhar, e não dizer "0 meses".
            if year >= today.year - 1:
                raise
            # uma página antiga indisponível não deve abortar o backfill inteiro
            continue
        links_por_ano[year] = links
        for month, url in sorted(links.items()):
            reference = datetime.date(year, month, 1)
            if start_after < reference <= today:
                encontrados.append((year, month, url))
    _check_recent_files(layout, links_por_ano, today, session)
    return sorted(encontrados)


def _check_recent_files(
    layout: Layout,
    links_por_ano: dict[int, dict[int, str]],
    today: datetime.date,
    session: requests.Session,
) -> None:
    """Confere se a página do ano corrente tem o recorte.

    Em janeiro, aceita a página do ano anterior no lugar dela, e a lê se
    ainda não está em ``links_por_ano``.

    Args:
        layout: Recorte.
        links_por_ano: ``{ano: {mês: url}}`` das páginas já lidas; recebe a
            do ano anterior, se ela for lida aqui.
        today: Data de referência.
        session: Sessão HTTP.

    Raises:
        requests.RequestException: Se a página do ano anterior precisa ser
            lida e não abre.
        NoFilesOnPageError: Se a página do ano corrente não tem arquivo do
            recorte ou, em janeiro, se nenhuma das duas tem.
    """
    if links_por_ano.get(today.year):
        return
    if today.month > 1:
        raise NoFilesOnPageError(
            f"Nenhum arquivo de {layout.table_id} na página de {today.year}. "
            "O formato dos links do gov.br pode ter mudado."
        )
    anterior = today.year - 1
    if anterior not in links_por_ano:
        links_por_ano[anterior] = extract_breakdown_links(
            anterior, layout, session=session
        )
    if not links_por_ano[anterior]:
        raise NoFilesOnPageError(
            f"Nenhum arquivo de {layout.table_id} nas páginas de {anterior} "
            f"e {today.year}. O formato dos links do gov.br pode ter mudado."
        )


def download(
    url: str,
    dest_dir: str | Path,
    session=None,
    retry_waits: tuple[
        int, ...
    ] = senatran_constants.DOWNLOAD_RETRY_WAITS.value,
) -> Path:
    """Baixa um arquivo de recorte para ``dest_dir``.

    Tenta uma vez e, se falha, tenta de novo depois de esperar cada um dos
    ``retry_waits``, em segundos. Recusa o corpo de tamanho diferente do
    ``Content-Length``, quando a resposta não vem comprimida, e o que não
    começa com uma das assinaturas de ``constants.FILE_SIGNATURES`` (xlsx
    ou zip, xls, rar), o que inclui o corpo vazio.

    Args:
        url: URL do arquivo, com o sufixo ``/@@download/file`` se houver.
        dest_dir: Pasta de destino.
        session: Sessão HTTP; sem ela, abre uma nova.
        retry_waits: Segundos de espera antes de cada nova tentativa.

    Returns:
        O caminho do arquivo, com o nome de ``filename_from_url``.

    Raises:
        RuntimeError: Se todas as tentativas falham.
    """
    session = session or requests.Session()
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    destino = dest_dir / filename_from_url(url)
    ultimo_erro: Exception | None = None
    for tentativa in range(len(retry_waits) + 1):
        if tentativa:
            time.sleep(retry_waits[tentativa - 1])
        try:
            resposta = session.get(
                url, headers=senatran_constants.HEADERS.value, timeout=600
            )
            resposta.raise_for_status()
            esperado = resposta.headers.get("Content-Length")
            comprimido = resposta.headers.get("Content-Encoding", "identity")
            if (
                esperado is not None
                and comprimido == "identity"
                and len(resposta.content) != int(esperado)
            ):
                raise OSError(
                    f"download truncado: {len(resposta.content)} de "
                    f"{esperado} bytes"
                )
            if not resposta.content.startswith(
                senatran_constants.FILE_SIGNATURES.value
            ):
                raise OSError(
                    "resposta não é planilha nem pacote: começa com "
                    f"{resposta.content[:16]!r}"
                )
            destino.write_bytes(resposta.content)
            return destino
        except Exception as erro:
            ultimo_erro = erro
    raise RuntimeError(f"Falha ao baixar {url}: {ultimo_erro}")
