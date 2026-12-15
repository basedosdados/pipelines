"""
Download e limpeza de br_bndes_mapeamento_cnae.

O módulo não importa Prefect. As funções são chamadas pelas tasks de `tasks.py`
e também podem ser executadas diretamente, o que permite conferir a contagem de
linhas antes do upload.
"""

import hashlib
import re
import shutil
from datetime import date, datetime
from pathlib import Path
from typing import Any

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from pipelines.datasets.br_bndes_mapeamento_cnae.constants import constants
from pipelines.utils.utils import brasil_proxy_url, log


def build_paths(table_id: str) -> tuple[Path, Path]:
    """Cria os diretórios de trabalho da tabela, apagando o `output/`.

    Args:
        table_id: Slug da tabela.

    Returns:
        Os caminhos de `input/` e de `output/`, nessa ordem.
    """
    base = Path(constants.PATH.value) / table_id
    input_dir, output_dir = base / "input", base / "output"
    shutil.rmtree(output_dir, ignore_errors=True)
    input_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)
    return input_dir, output_dir


def get_resource() -> dict[str, Any]:
    """Lê os metadados do recurso do mapeamento no CKAN.

    Returns:
        O campo `result` do `resource_show`, com `last_modified`, `url` e
        `hash`, entre outros.
    """
    response = httpx.get(
        constants.RESOURCE_SHOW_URL.value,
        params={"id": constants.CKAN_RESOURCE_ID.value},
        timeout=60,
        proxy=brasil_proxy_url(),
    )
    response.raise_for_status()
    return response.json()["result"]


def get_source_last_modified() -> date:
    """Lê o dia em que o BNDES substituiu o CSV pela última vez.

    Returns:
        O dia do `last_modified` do recurso no CKAN.
    """
    last_modified = datetime.fromisoformat(get_resource()["last_modified"])
    log(f"last_modified do recurso: {last_modified}")
    return last_modified.date()


def download_table(table_id: str) -> Path:
    """Baixa o CSV do recurso e confere o MD5 contra o que o CKAN publica.

    Args:
        table_id: Slug da tabela.

    Returns:
        O caminho do CSV baixado.

    Raises:
        ValueError: Quando o CKAN não publica o MD5, ou quando o arquivo
            baixado não bate com ele.
    """
    input_dir, _ = build_paths(table_id)
    csv_path = input_dir / f"{table_id}.csv"

    resource = get_resource()
    expected_md5 = resource["hash"]
    if not expected_md5:
        raise ValueError(
            "O recurso não publica o MD5 no campo `hash`; sem ele o download "
            "não tem como ser conferido."
        )

    md5 = hashlib.md5(usedforsecurity=False)
    with httpx.stream(
        method="GET",
        url=resource["url"],
        timeout=5 * 60,
        follow_redirects=True,
        proxy=brasil_proxy_url(),
    ) as response:
        response.raise_for_status()
        with open(csv_path, "wb") as file:
            for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                file.write(chunk)
                md5.update(chunk)

    if md5.hexdigest() != expected_md5:
        raise ValueError(
            f"O MD5 do CSV baixado ({md5.hexdigest()}) não bate com o que o "
            f"CKAN publica ({expected_md5})."
        )

    log(f"Download conferido pelo MD5: {csv_path.stat().st_size} bytes")
    return csv_path


def parse_cnae_codes(text: str) -> list[str]:
    """Separa a célula de códigos CNAE do mapeamento em um código por item.

    Listas (`D352 e D353`, `K64, K65 e K66`) viram um código por item, e
    faixas de divisões (`A01 a A03`) viram uma divisão por número. A marca
    `(restante)` de `H49 (restante)` sai, e a linha fica com a divisão 49.

    Args:
        text: Célula como a fonte publica, com os espaços já normalizados.

    Returns:
        Os códigos, cada um com a letra da seção seguida dos dígitos.

    Raises:
        ValueError: Quando um item não é código CNAE nem faixa de divisões
            de uma mesma seção.
    """
    text = text.replace(constants.REMAINDER_MARKER.value, "").strip()

    codes = []
    for item in re.split(r", | e ", text):
        range_match = re.fullmatch(r"([A-Z])(\d{2}) a ([A-Z])(\d{2})", item)
        if range_match:
            secao_start, divisao_start, secao_end, divisao_end = (
                range_match.groups()
            )
            if secao_start != secao_end:
                raise ValueError(
                    f"Faixa de divisões CNAE entre seções diferentes: {item!r}"
                )
            for divisao in range(int(divisao_start), int(divisao_end) + 1):
                codes.append(f"{secao_start}{divisao:02d}")
        elif re.fullmatch(r"[A-Z](\d{2}|\d{3}|\d{4}|\d{5}|\d{7})", item):
            codes.append(item)
        else:
            raise ValueError(f"Código CNAE fora do padrão: {item!r}")
    return codes


def clean_table(table_id: str, csv_path: Path) -> Path:
    """Limpa o mapeamento BNDES → CNAE e grava uma linha por código CNAE.

    Cada linha da fonte vira tantas linhas quantos forem os códigos da célula
    `codigo_cnae_ibge`. O código é decomposto em seção, divisão, grupo, classe
    e subclasse, nos formatos do diretório `br_bd_diretorios_brasil.cnae_2`;
    os níveis abaixo do código ficam nulos. A classe que a fonte publica sem
    dígito verificador (4 dígitos) segue assim e é completada no dbt.

    Args:
        table_id: Slug da tabela.
        csv_path: CSV baixado por `download_table`.

    Returns:
        O diretório com o parquet, no formato esperado pelo upload.
    """
    _, output_dir = build_paths(table_id)

    dataframe = pd.read_csv(
        csv_path,
        sep=constants.SEPARATOR.value,
        encoding=constants.ENCODING.value,
        dtype=str,
        keep_default_na=False,
    )
    rows_read = len(dataframe)
    dataframe = dataframe.rename(columns=constants.RENAME.value)
    dataframe = dataframe.apply(
        lambda column: column.str.split().str.join(" ")
    )
    accents = constants.ACCENTS.value
    for column in constants.CATEGORICAL_COLUMNS.value:
        dataframe[column] = dataframe[column].str.capitalize()
        for word, accented in accents.items():
            dataframe[column] = dataframe[column].str.replace(
                rf"\b{word}\b", accented, regex=True
            )

    dataframe["codigo_cnae"] = dataframe["codigo_cnae"].map(parse_cnae_codes)
    dataframe = dataframe.explode("codigo_cnae", ignore_index=True)

    digits = dataframe["codigo_cnae"].str[1:]
    length = digits.str.len()
    dataframe["cnae_2_secao"] = dataframe["codigo_cnae"].str[0]
    dataframe["cnae_2_divisao"] = digits.str[:2]
    dataframe["cnae_2_grupo"] = digits.str[:3].where(length >= 3)
    dataframe["cnae_2_classe"] = digits.str[:5].where(length >= 4)
    dataframe["cnae_2_subclasse"] = digits.where(length == 7)

    columns = constants.COLUMNS.value
    schema = pa.schema([(column, pa.string()) for column in columns])
    pq.write_table(
        pa.Table.from_pandas(
            dataframe[columns], schema=schema, preserve_index=False
        ),
        output_dir / "data.parquet",
        compression="snappy",
    )

    log(
        f"{rows_read} linhas lidas, {len(dataframe)} gravadas (uma por código "
        f"CNAE) em {output_dir}"
    )
    return output_dir
