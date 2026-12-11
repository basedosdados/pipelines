"""
Tasks para br_ibge_pnadc.

`get_latest_update`/`extract_load_data`: lógica da tabela `microdados`,
migrada pro pipeline em estágios (staged pipeline) — ver `flows.py`.
`build_dicionario_task`: wrapper fino sobre as funções puras de `utils.py`
(que não importam Prefect), pra tabela `dicionario` (ainda não migrada).
"""

import os
import zipfile
from datetime import datetime
from glob import glob
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from bs4 import BeautifulSoup
from prefect import task
from tqdm import tqdm

from pipelines.datasets.br_ibge_pnadc.constants import (
    MICRODADOS_TABLE_ID,
)
from pipelines.datasets.br_ibge_pnadc.constants import (
    constants as pnad_constants,
)
from pipelines.datasets.br_ibge_pnadc.utils import (
    build_dicionario,
    check_columns_layout,
    get_extraction_year,
    replace_null_strings,
)
from pipelines.utils.stage_dispatch import ExtractAndLoad, SourceInspection
from pipelines.utils.to_download.tasks import download_async
from pipelines.utils.utils import log

# ──────────────────────────────────────────────────────────────────────────────
# tasks reaproveitadas do antigo crawler (microdados)
# ──────────────────────────────────────────────────────────────────────────────


@task
def build_table_paths(
    table_id: str, parent_dir: str | Path = pnad_constants.DATASET_DIR.value
) -> tuple[Path, Path]:
    parent_dir = Path(parent_dir)
    parent_dir.mkdir(parents=True, exist_ok=True)

    table_dir = parent_dir / table_id
    table_dir.mkdir(exist_ok=True)
    table_input_dir = table_dir / "input"
    table_output_dir = table_dir / "output"

    table_input_dir.mkdir(exist_ok=True)
    table_output_dir.mkdir(exist_ok=True)

    return table_input_dir, table_output_dir


@task
def get_data_source_date_and_url(
    year: int | None = None, quarter: int | None = None
) -> tuple[datetime, str]:
    """Escolhe o arquivo de microdados a baixar no FTP do IBGE.

    O ano faz parte do caminho da URL (`.../Microdados/{year}/`), e cada pasta
    traz um arquivo por trimestre. A função devolve um arquivo só.

    Args:
        year: ano da pasta a consultar. `None` (padrão) usa o ano corrente, via
            `get_extraction_year`.
        quarter: trimestre a baixar, de 1 a 4. `None` (padrão) devolve o arquivo
            de modificação mais recente da pasta — é o caminho da execução
            agendada, que busca o trimestre recém-publicado.

    Returns:
        Uma tupla `(last_modified, url)`: a data de modificação do arquivo
        escolhido, no fuso do FTP, e a URL para baixá-lo.

    Raises:
        Exception: se a listagem devolver erro HTTP, se a pasta não tiver nenhum
            `.zip`, ou se o trimestre pedido não existir nela.
    """

    year = year or get_extraction_year()

    download_page = pnad_constants.URL_PREFIX.value.format(year=year)

    response = requests.get(download_page, timeout=60)

    if response.status_code >= 400 and response.status_code <= 599:
        raise Exception(
            f"Erro de requisição: status code {response.status_code}"
        )

    soup = BeautifulSoup(response.text)

    hrefs = [row.get("href") for row in soup.select("tr td a")]
    dates = [
        row.text.strip().split(" ")[0]
        for row in soup.select("table td:nth-child(3)")
    ]
    files = [
        (href, date)
        for href, date in zip(hrefs, dates, strict=False)
        if href and href.endswith(".zip")
    ]

    if not files:
        raise Exception("Nenhum arquivo .zip encontrado")

    if quarter is None:
        candidates = files
    else:
        candidates = [
            f for f in files if f[0].startswith(f"PNADC_{quarter:02d}{year}")
        ]

        if not candidates:
            raise Exception(f"Trimestre {quarter} de {year} não encontrado.")

    filename, last_update = max(candidates, key=lambda item: item[1])

    last_modified = datetime.strptime(last_update, "%Y-%m-%d")
    url = download_page + f"{filename}"
    log(f"LAST MODIFIED: {last_modified}\nURL: {url}")

    return last_modified, url


@task
def download_txt(url, chunk_size=128, mkdir=False) -> str:
    """
    Gets all csv files from a url and saves them to a directory.
    """
    if mkdir:
        os.system("mkdir -p /tmp/data/input/")

    request_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/80.0.3987.149 Safari/537.36",
    }
    r = requests.get(url, headers=request_headers, stream=True, timeout=10)
    save_path = "/tmp/data/"
    save_path = save_path + url.split("/")[-1]
    with open(save_path, "wb") as fd:
        for chunk in tqdm(r.iter_content(chunk_size=chunk_size)):
            fd.write(chunk)

    with zipfile.ZipFile(save_path) as z:
        z.extractall("/tmp/data/input")
    os.system('cd /tmp/data/input; find . -type f ! -iname "*.txt" -delete')
    filepath = glob("/tmp/data/input/*.txt")[0]

    log(f"Using file {filepath}")

    return filepath


@task
def build_partitions(input_path: str | Path, output_dir: str | Path) -> str:
    """
    Build parquets from txt original file.
    """

    filepaths = glob(f"{input_path}/*.txt")
    log(f"Found filepaths of interest {filepaths}")
    filepath = filepaths[0] if len(filepaths) > 0 else filepaths
    # pyrefly: ignore [no-matching-overload]
    chunks = pd.read_fwf(
        filepath,
        widths=pnad_constants.COLUMNS_WIDTHS.value,
        names=pnad_constants.COLUMNS_NAMES.value,
        header=None,
        encoding="utf-8",
        dtype=str,
        chunksize=25000,
    )

    for i, chunk in enumerate(chunks):
        log(
            f"------------------------------ Chunk {i + 1} ------------------------------"
        )
        # partition by year, quarter and region

        chunk = chunk.rename(
            columns={
                "UF": "id_uf",
                "Estrato": "id_estrato",
                "UPA": "id_upa",
                "Capital": "capital",
                "RM_RIDE": "rm_ride",
                "Trimestre": "trimestre",
                "Ano": "ano",
            }
        )

        log("Renaming Columns...")

        chunk["sigla_uf"] = chunk["id_uf"].map(
            pnad_constants.map_codigo_sigla_uf.value
        )
        chunk["id_domicilio"] = (
            chunk["id_estrato"] + chunk["V1008"] + chunk["V1014"]
        )

        chunk["habitual"] = [np.nan] * len(chunk)
        chunk["efetivo"] = [np.nan] * len(chunk)
        ordered_columns = pnad_constants.COLUMNS_ORDER.value
        chunk = chunk[ordered_columns]
        chunk = replace_null_strings(chunk)

        trimestre = chunk["trimestre"].unique()[0]
        ano = chunk["ano"].unique()[0]
        chunk = chunk.drop(columns=["trimestre", "ano"])
        ufs = chunk["sigla_uf"].unique()

        log("Partitioning chunk...")
        for uf in ufs:
            df_uf = chunk[chunk["sigla_uf"] == uf]
            df_uf = df_uf.drop(columns=["sigla_uf"])

            os.makedirs(
                os.path.join(
                    output_dir,
                    f"ano={ano}/trimestre={trimestre}/sigla_uf={uf}",
                ),
                exist_ok=True,
            )

            # Save to CSV incrementally
            df_uf.to_csv(
                f"{output_dir}/ano={ano}/trimestre={trimestre}/sigla_uf={uf}/microdados.csv",
                index=False,
                mode="a",
                header=not os.path.exists(
                    f"{output_dir}/ano={ano}/trimestre={trimestre}/sigla_uf={uf}/microdados.csv"
                ),
            )

        # Release memory
        # pyrefly: ignore[unbound-name]
        del df_uf
        del chunk
    log("Partitions created")

    return "/tmp/data/output/"


# ──────────────────────────────────────────────────────────────────────────────
# microdados
# ──────────────────────────────────────────────────────────────────────────────


def get_latest_update() -> SourceInspection:
    """Acha o arquivo de microdados mais recente publicado no FTP do IBGE.

    `get_data_source_date_and_url` já faz a checagem de frescor em si (lista
    a pasta do ano corrente e acha o arquivo mais recentemente modificado) —
    aqui só se empacota o resultado pro `check_update`.

    Returns:
        `SourceInspection` com a data de modificação do arquivo encontrado
        (comparada contra `Table.Update.latest`, não coverage — ver
        `compare_against`) e a URL do arquivo em `extra_download_params`,
        pro `extract_and_load` baixar sem precisar relistar o FTP.

    Raises:
        ValueError: Se `COLUMNS_WIDTHS` e `COLUMNS_NAMES` tiverem tamanhos
            diferentes (`check_columns_layout`).
    """
    check_columns_layout()
    last_modified, url = get_data_source_date_and_url(year=None, quarter=None)
    return SourceInspection(
        reference_date=last_modified.date(),
        extra_download_params={"url": url},
        compare_against="table_update",
    )


def extract_load_data(download_params: dict) -> ExtractAndLoad:
    """Baixa o zip de microdados encontrado pelo check_update e particiona.

    Args:
        download_params: recebido do check_update — usa `url`, a URL do
            arquivo achada por `get_latest_update` (`extra_download_params`).

    Returns:
        `ExtractAndLoad` com a coverage da tabela e o diretório particionado
        (`ano=/trimestre=/sigla_uf=`) escrito por `build_partitions`.
    """
    url = download_params["url"]

    input_dir, output_dir = build_table_paths(table_id=MICRODADOS_TABLE_ID)
    # pyrefly: ignore [no-matching-overload]
    download_async(url, input_dir, "zip")
    build_partitions(input_dir, output_dir)

    return ExtractAndLoad(
        data_path=str(output_dir),
        dump_mode="append",
    )


# ──────────────────────────────────────────────────────────────────────────────
# dicionario (ainda não migrado)
# ──────────────────────────────────────────────────────────────────────────────


@task
def build_dicionario_task(work_dir: str, output_dir: str) -> str:
    """Monta o dicionário e escreve um parquet all-string para upload.

    Args:
        work_dir: Diretório de trabalho para baixar a documentação do IBGE.
        output_dir: Diretório onde escrever o parquet a ser enviado ao staging.

    Returns:
        Caminho do parquet gerado.
    """
    df = build_dicionario(Path(work_dir))

    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    path = out / "dicionario.parquet"

    # build_dicionario já devolve tudo como string; parquet all-string é o que o
    # upload_to_gcs espera (ver "Staging parquet must be all-STRING" nas convenções).
    df.to_parquet(path, index=False)

    return str(path)
