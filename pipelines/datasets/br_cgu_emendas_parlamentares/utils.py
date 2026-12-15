"""
Funções do br_cgu_emendas_parlamentares que não são tasks: download da
fonte, preparo do `microdados.csv` e detecção de dado novo. As tasks que o
pipeline chama ficam em `tasks.py`.
"""

import os
import re
import time
import zipfile
from datetime import date, datetime
from pathlib import Path

import basedosdados as bd
import pandas as pd
import requests
from google.api_core.exceptions import NotFound

from pipelines.datasets.br_cgu_emendas_parlamentares.constants import (
    DATASET_ID,
    MICRODADOS_TABLE_ID,
    OUTPUT_CSV,
    PROD_PROJECT,
    QUERY,
    SOURCE_CSV,
    SOURCE_ZIP,
    STAGING_PROJECT,
    URL,
    VALUES_FLOAT,
)
from pipelines.utils.schema_check import StagingSchema
from pipelines.utils.utils import bq_safe_column_name, log


def download_unzip_file(
    input_dir: Path | str, timeout: int = 60, retries: int = 2
) -> None:
    """Baixa o .zip de Emendas Parlamentares do Portal da Transparência e o extrai.
    Em caso de falha na requisição, tenta de novo com espera exponencial. O .zip é removido após a extração.

    Args:
        input_dir: Diretório onde o .zip é salvo e extraído. Criado se não
            existir.
        timeout: Tempo máximo, em segundos, de cada requisição.
        retries: Número de novas tentativas após a primeira falha.

    Raises:
        RuntimeError: Se todas as tentativas de download falharem.
        zipfile.BadZipFile: Se a resposta não for um .zip válido.
    """
    input_dir = Path(input_dir)
    input_dir.mkdir(exist_ok=True, parents=True)

    for attempt in range(retries + 1):
        try:
            r = requests.get(
                url=URL,
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=timeout,
                verify=False,
            )
            r.raise_for_status()
            with open(  # nosec
                input_dir / SOURCE_ZIP, "wb"
            ) as code:
                code.write(r.content)

            with zipfile.ZipFile(input_dir / SOURCE_ZIP, "r") as zp:
                zp.extractall(input_dir)

            os.remove(input_dir / SOURCE_ZIP)
            log("Arquivo baixado e descompactado com sucesso", level="info")
            return
        except requests.RequestException as e:
            if attempt == retries:
                raise RuntimeError(f"Falha ao baixar {URL}: {e}") from e
            time.sleep(2**attempt)


def clean_column_name(name: str) -> str:
    """Limpa um nome de coluna da fonte.

    Troca por espaço todo caractere que não é letra, dígito, `_` ou
    espaço, junta os espaços seguidos e tira os das pontas. Acento e espaço
    ficam: `Possui Apoiador/Solicitante? ` vira `Possui Apoiador Solicitante`.

    Args:
        name: Nome da coluna como vem no CSV da fonte.

    Returns:
        O nome limpo.
    """
    without_symbols = re.sub(r"[^\w\s]", " ", name)
    return " ".join(without_symbols.split())


def get_staging_columns() -> list[str] | None:
    """Lê as colunas da staging de `microdados`, na ordem da tabela.

    A tabela lida é a mesma que o `upload_to_gcs` compara no `schema_check`:
    a do `bd.Table` com o bucket `STAGING_PROJECT`.

    Returns:
        Os nomes normalizados por `bq_safe_column_name`, na ordem da staging,
        ou `None` se a staging ainda não existe.
    """
    tb = bd.Table(
        dataset_id=DATASET_ID,
        table_id=MICRODADOS_TABLE_ID,
        bucket_name=STAGING_PROJECT,
        billing_project_id=STAGING_PROJECT,
    )
    try:
        table = tb.client["bigquery_staging"].get_table(
            tb.table_full_name["staging"]
        )
    except NotFound:
        return None
    return [column.name for column in StagingSchema.from_table(table).columns]


def order_like_staging(
    df: pd.DataFrame, staging_columns: list[str] | None
) -> pd.DataFrame:
    """Põe as colunas de `df` na ordem da staging, com as novas no fim.

    As colunas são casadas pelo nome normalizado por `bq_safe_column_name`.
    Coluna da staging ausente em `df` fica de fora; coluna de `df` ausente na
    staging vai para o fim, na ordem da fonte.

    Args:
        df: Microdados com os nomes de coluna da fonte.
        staging_columns: Saída de `get_staging_columns`. `None` mantém a
            ordem da fonte.

    Returns:
        `df` com as colunas reordenadas.
    """
    if staging_columns is None:
        return df
    source_by_safe_name = {
        bq_safe_column_name(name): name for name in df.columns
    }
    known = [
        source_by_safe_name[name]
        for name in staging_columns
        if name in source_by_safe_name
    ]
    new = [name for name in df.columns if name not in known]
    return df[known + new]


def build_microdados_csv(
    input_dir: Path | str,
    output_dir: Path | str,
    staging_columns: list[str] | None,
) -> Path:
    """Gera o `microdados.csv` a partir do CSV da fonte.

    Limpa os nomes das colunas com `clean_column_name`, troca a vírgula
    decimal por ponto nas colunas de `VALUES_FLOAT`, põe as colunas
    na ordem da staging com `order_like_staging` e grava `microdados.csv` com
    UTF-8.

    Args:
        input_dir: Diretório com o CSV extraído da fonte (`SOURCE_CSV`).
        output_dir: Diretório de saída do `OUTPUT_CSV`. Criado se não
            existir.
        staging_columns: Saída de `get_staging_columns`. `None` mantém a
            ordem da fonte.

    Returns:
        O diretório de saída, pronto para ser passado a `upload_to_gcs`.
    """
    input_dir = Path(input_dir)
    df = pd.read_csv(
        input_dir / SOURCE_CSV,
        sep=";",
        encoding="latin1",
    )
    df = df.rename(columns=clean_column_name)
    log("Convertendo valores para float")

    for column in VALUES_FLOAT:
        df[column] = df[column].str.replace(",", ".").astype(float)

    df = order_like_staging(df, staging_columns)
    output_dir = Path(output_dir)
    output_dir.mkdir(exist_ok=True, parents=True)
    output = output_dir / OUTPUT_CSV

    df.to_csv(output, sep=",", encoding="utf-8", index=False)
    log("---------------- Tabela salva -------------------")
    return output_dir


def get_last_modified_time(input_dir: Path | str) -> date:
    """Baixa a fonte e estima a data da última atualização dos dados, por meio
    da comparação do número de linhas do arquivo recém-baixado com o da tabela
    `basedosdados.br_cgu_emendas_parlamentares.microdados`.

    Args:
        input_dir: Diretório onde a fonte é baixada e extraída.

    Returns:
        A data de hoje se houver linhas novas; senão, o `creation_time` da
        tabela em prod, como `datetime.date`.
    """
    input_dir = Path(input_dir)
    download_unzip_file(input_dir)
    emendas = pd.read_csv(
        input_dir / SOURCE_CSV,
        sep=";",
        encoding="latin1",
    )

    data = bd.read_sql(
        QUERY,
        billing_project_id=PROD_PROJECT,
        from_file=True,
    )

    row = data.iloc[0].to_numpy()
    prod_rows, prod_last_modified = row[0], row[1]
    log("Data da última atualização: " + str(prod_last_modified))
    log("Quantidade de linhas na tabela: " + str(prod_rows))
    log("Quantidade de linhas no arquivo: " + str(emendas.shape[0]))
    if emendas.shape[0] > prod_rows:
        return datetime.today().date()

    return prod_last_modified.date()
