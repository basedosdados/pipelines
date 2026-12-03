"""
Funções puras compartilhadas pelos conjuntos do BNDES: o acesso ao CKAN do
portal de dados abertos e a leitura do mapeamento BNDES → CNAE.

O módulo não importa Prefect.
"""

import hashlib
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

import httpx
import pandas as pd

from pipelines.shared.bndes.constants import constants
from pipelines.utils.utils import brasil_proxy_url, log


def get_resource(resource_id: str) -> dict[str, Any]:
    """Lê os metadados do recurso no CKAN do BNDES.

    Args:
        resource_id: ID do recurso no CKAN.

    Returns:
        O campo `result` do `resource_show`, com `last_modified`, `url` e
        `hash`, entre outros.
    """
    response = httpx.get(
        constants.RESOURCE_SHOW_URL.value,
        params={"id": resource_id},
        timeout=60,
        proxy=brasil_proxy_url(),
    )
    response.raise_for_status()
    return response.json()["result"]


def get_source_last_modified(resource_id: str) -> date:
    """Lê o dia em que o BNDES substituiu o arquivo do recurso pela última vez.

    Args:
        resource_id: ID do recurso no CKAN.

    Returns:
        O dia do `last_modified` do recurso.
    """
    last_modified = datetime.fromisoformat(
        get_resource(resource_id=resource_id)["last_modified"]
    )
    log(f"last_modified do recurso {resource_id}: {last_modified}")
    return last_modified.date()


def download_resource(resource_id: str, csv_path: Path) -> Path:
    """Baixa o arquivo do recurso e confere o MD5 com o que o CKAN publica.

    Args:
        resource_id: ID do recurso no CKAN.
        csv_path: Caminho em que o arquivo é gravado.

    Returns:
        O caminho do arquivo baixado.

    Raises:
        ValueError: Quando o CKAN não publica o MD5, ou quando o arquivo
            baixado não bate com ele.
    """
    resource = get_resource(resource_id=resource_id)
    expected_md5 = resource.get("hash")
    if not expected_md5:
        raise ValueError(
            f"O recurso {resource_id} não publica o MD5 no campo `hash`; sem "
            "ele o download não tem como ser conferido."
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
            f"O MD5 de {csv_path} ({md5.hexdigest()}) não bate com o que o "
            f"CKAN publica ({expected_md5})."
        )

    log(f"Download conferido pelo MD5: {csv_path.stat().st_size} bytes")
    return csv_path


def download_mapeamento_bndes_cnae(csv_path: Path) -> Path:
    """Baixa o CSV do mapeamento BNDES → CNAE.

    Args:
        csv_path: Caminho em que o CSV é gravado.

    Returns:
        O caminho do CSV baixado.
    """
    return download_resource(
        resource_id=constants.MAPEAMENTO_BNDES_CNAE_CKAN_RESOURCE_ID.value,
        csv_path=csv_path,
    )


def get_mapeamento_bndes_cnae_last_modified() -> date:
    """Lê o dia da última substituição do CSV do mapeamento BNDES → CNAE.

    Returns:
        O dia do `last_modified` do recurso.
    """
    return get_source_last_modified(
        resource_id=constants.MAPEAMENTO_BNDES_CNAE_CKAN_RESOURCE_ID.value
    )


def read_mapeamento_bndes_cnae(csv_path: Path) -> pd.DataFrame:
    """Lê o mapeamento BNDES → CNAE e padroniza os rótulos.

    Os espaços repetidos saem de todas as colunas. Nas colunas de categoria, o
    rótulo fica com a inicial maiúscula e o resto minúsculo, com os acentos de
    `constants.MAPEAMENTO_BNDES_CNAE_ACCENTS` repostos.

    Args:
        csv_path: CSV baixado por `download_mapeamento_bndes_cnae`.

    Returns:
        Uma linha por linha da fonte, com as colunas renomeadas e a célula de
        códigos CNAE (`codigo_cnae`) como a fonte publica.
    """
    dataframe = pd.read_csv(
        csv_path,
        sep=constants.SEPARATOR.value,
        encoding=constants.ENCODING.value,
        dtype=str,
        keep_default_na=False,
    )
    dataframe = dataframe.rename(
        columns=constants.MAPEAMENTO_BNDES_CNAE_RENAME.value
    )
    dataframe = dataframe.apply(
        lambda column: column.str.split().str.join(" ")
    )
    accents = constants.MAPEAMENTO_BNDES_CNAE_ACCENTS.value
    for column in constants.MAPEAMENTO_BNDES_CNAE_CATEGORICAL_COLUMNS.value:
        dataframe[column] = dataframe[column].str.capitalize()
        for word, accented in accents.items():
            dataframe[column] = dataframe[column].str.replace(
                rf"\b{word}\b", accented, regex=True
            )
    return dataframe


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
    text = text.replace(
        constants.MAPEAMENTO_BNDES_CNAE_REMAINDER_MARKER.value, ""
    ).strip()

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


def explode_cnae_codes(dataframe: pd.DataFrame) -> pd.DataFrame:
    """Abre a célula de códigos CNAE em uma linha por código.

    O código é decomposto em seção, divisão, grupo, classe e subclasse, nos
    formatos do diretório `br_bd_diretorios_brasil.cnae_2`; os níveis abaixo
    do código ficam nulos. A classe que a fonte publica sem dígito
    verificador (4 dígitos) segue assim.

    Args:
        dataframe: Mapeamento lido por `read_mapeamento_bndes_cnae`.

    Returns:
        Uma linha por código CNAE, com as colunas `cnae_2_secao`,
        `cnae_2_divisao`, `cnae_2_grupo`, `cnae_2_classe` e
        `cnae_2_subclasse` acrescentadas.
    """
    dataframe = dataframe.copy()
    dataframe["codigo_cnae"] = dataframe["codigo_cnae"].map(parse_cnae_codes)
    dataframe = dataframe.explode("codigo_cnae", ignore_index=True)

    digits = dataframe["codigo_cnae"].str[1:]
    length = digits.str.len()
    dataframe["cnae_2_secao"] = dataframe["codigo_cnae"].str[0]
    dataframe["cnae_2_divisao"] = digits.str[:2]
    dataframe["cnae_2_grupo"] = digits.str[:3].where(length >= 3)
    dataframe["cnae_2_classe"] = digits.str[:5].where(length >= 4)
    dataframe["cnae_2_subclasse"] = digits.where(length == 7)
    return dataframe
