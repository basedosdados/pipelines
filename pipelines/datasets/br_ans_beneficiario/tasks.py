"""
Tasks for br_ans_beneficiario.
"""

import asyncio
import gc
import os
import re
from datetime import date, datetime

import requests
from prefect import task
from tqdm import tqdm

from pipelines.datasets.br_ans_beneficiario.constants import (
    DATASET_ID,
    INFORMACAO_CONSOLIDADA_TABLE_ID,
    INFORMACAO_CONSOLIDADA_URL,
)
from pipelines.datasets.br_ans_beneficiario.utils import (
    get_url_from_template,
    parquet_partition,
)
from pipelines.utils.metadata.client import MetadataClient
from pipelines.utils.stage_dispatch import ExtractAndLoad, SourceInspection
from pipelines.utils.to_download.utils import download_files_async
from pipelines.utils.utils import log


def list_folders(url: str) -> list[str]:
    """pastas de competência (aaaamm) da listagem da ans."""
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    return re.findall(r'href="(\d{6})/"', response.text)


def folder_last_modified(url: str, folder: str) -> datetime:
    """data de modificação mais recente dos zips de uma pasta."""
    response = requests.get(f"{url}{folder}/", timeout=60)
    response.raise_for_status()
    dates = re.findall(
        r'\.zip">.*?(\d{4}-\d{2}-\d{2} \d{2}:\d{2})', response.text
    )
    return max(datetime.strptime(d, "%Y-%m-%d %H:%M") for d in dates)


@task
def get_publications(url: str) -> dict[str, datetime]:
    """data de modificação dos zips de cada pasta da listagem."""
    return {
        folder: folder_last_modified(url, folder)
        for folder in list_folders(url)
    }


@task
def get_table_last_update() -> date | None:
    """última carga da tabela na bd (table.update.latest em prod)."""
    return MetadataClient(env="prod").get_table_update_latest(
        DATASET_ID, INFORMACAO_CONSOLIDADA_TABLE_ID
    )


def changed_folders(
    publications: dict[str, datetime], last_update: date | None
) -> list[str]:
    """pastas novas ou republicadas depois da última carga da tabela."""
    return sorted(
        folder
        for folder, modified in publications.items()
        if last_update is None or modified.date() > last_update
    )


@task
def crawler_ans(files):
    for file in tqdm(files):
        urls, _ = get_url_from_template(file)

        save_path = "/tmp/data/br_ans_beneficiario/beneficiario/input/"
        os.makedirs(save_path, exist_ok=True)
        log(f"`mkdir = True` >>> {save_path} directory was created.")
        # pyrefly: ignore [bad-argument-type]
        asyncio.run(download_files_async(urls, save_path, "zip"))

        log(f"DOWNLOADED FILE ->>> {file}")

        os.makedirs(
            "/tmp/data/br_ans_beneficiario/beneficiario/input/", exist_ok=True
        )

        parquet_partition(
            path="/tmp/data/br_ans_beneficiario/beneficiario/input/"
        )

        os.system(
            'cd /tmp/data/br_ans_beneficiario/beneficiario/input; find . -type f -iname "*.csv" -delete'
        )
        log(f"CSV`s files have been deleted for ->>> {file}")

        gc.collect()

    return "/tmp/data/br_ans_beneficiario/output/"


# informacao_consolidada — ver README.md


def br_ans_beneficiario_get_latest_update() -> SourceInspection:
    publications = get_publications(url=INFORMACAO_CONSOLIDADA_URL)
    last_update = get_table_last_update()
    folders = changed_folders(publications, last_update)
    log(f"última carga da tabela: {last_update}; pastas alteradas: {folders}")
    return SourceInspection(
        reference_date=max(publications.values()).date(),
        extra_download_params={"arquivos": folders},
        compare_against="table_update",
    )


def br_ans_beneficiario_download(download_params: dict) -> ExtractAndLoad:
    output_filepath = crawler_ans(files=download_params["arquivos"])

    return ExtractAndLoad(
        data_path=output_filepath,
        # crawler_ans -> parquet_partition grava .parquet, não .csv (default).
    )
