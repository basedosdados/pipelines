#!/usr/bin/env python3
"""Recarrega 2013 da frota por tipo na staging de ``basedosdados-dev``.

Baixa as planilhas de 2013, trata ``uf_tipo`` e ``municipio_tipo`` e sobrescreve
as 12 partições de cada tabela. O README do conjunto diz por que 2013 não passa
pelo flow.

Uso:
    uv run pipelines/datasets/br_senatran_estatisticas/run_local_2013.py
"""

import shutil
from pathlib import Path

import pandas as pd
import polars as pl

from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.tasks import (
    treat_municipio_tipo_task,
    treat_uf_tipo_task,
)
from pipelines.datasets.br_senatran_estatisticas.utils import (
    DenatranType,
    change_df_header,
    download,
    generic_extractor,
    guess_header,
    output_file_to_parquet,
)
from pipelines.utils.tasks import upload_to_gcs

DATASET_ID = "br_senatran_estatisticas"
YEAR = 2013
BASE_URL = (
    "https://www.gov.br/transportes/pt-br/assuntos/transito/"
    "arquivos-senatran/estatisticas/renavam/2013"
)
MONTH_FOLDERS = {
    1: "janeiro",
    2: "fevereiro",
    3: "marco",
    4: "abril",
    5: "maio",
    6: "junho",
    7: "julho",
    8: "agosto",
    9: "setembro",
    10: "outubro",
    11: "novembro",
    12: "dezembro",
}
WRONG_UF_SHEET_MONTHS = (8, 9)
WRONG_TOTAL_MONTH = 8
WORK_DIR = Path(__file__).resolve().parents[3] / "tmp" / DATASET_ID / "2013"


def fetch_sheet(month: int, table_id: str, input_dir: Path) -> Path:
    """Baixa e extrai a planilha de uma tabela em um mês.

    Args:
        month: Mês, de 1 a 12.
        table_id: ``uf_tipo`` ou ``municipio_tipo``.
        input_dir: Pasta de destino.

    Returns:
        O caminho do .xls, com o nome que as funções de tratamento esperam.
    """
    folder = MONTH_FOLDERS[month]
    if table_id == "uf_tipo":
        base_name = senatran_constants.UF_TIPO_BASIC_FILENAME.value
        old_name = f"frotaregtipouf{folder[:3]}-2013.zip"
        new_name = f"frotaregioestipo2013_{folder}.zip"
    else:
        base_name = senatran_constants.MUNIC_TIPO_BASIC_FILENAME.value
        old_name = f"frotamunic-{folder[:3]}-2013.zip"
        new_name = f"frotamunic2013_{folder}.zip"
    source_name = old_name if month <= 7 else new_name

    package = download(
        f"{BASE_URL}/{folder}/{source_name}/@@download/file", input_dir
    )
    renamed = package.rename(input_dir / f"{base_name}_{month}-{YEAR}.zip")
    generic_extractor(str(renamed))
    return renamed.with_suffix(".xls")


def read_municipio_sheet(path: Path) -> pd.DataFrame:
    """Lê a planilha por município com o cabeçalho no lugar.

    Args:
        path: Caminho do .xls.

    Returns:
        A planilha, com ``UF``, ``MUNICIPIO``, ``TOTAL`` e uma coluna por tipo.
    """
    workbook = pd.ExcelFile(path)
    sheet = next(n for n in workbook.sheet_names if n != "Glossário")
    df = workbook.parse(sheet)
    return change_df_header(df, guess_header(df, DenatranType.Municipio))


def sum_by_uf(municipio_sheet: pd.DataFrame, month: int) -> pl.DataFrame:
    """Soma a planilha por município em cada UF, no formato da ``uf_tipo``.

    Args:
        municipio_sheet: Saída de ``read_municipio_sheet``.
        month: Mês, de 1 a 12.

    Returns:
        Uma linha por UF e tipo de veículo.
    """
    vehicle_types = list(municipio_sheet.columns[3:])
    df = municipio_sheet.rename(columns={"UF": "sigla_uf"})
    df["sigla_uf"] = df["sigla_uf"].str.strip()
    df = df[df["sigla_uf"].isin(list(senatran_constants.DICT_UFS.value))]
    df[vehicle_types] = df[vehicle_types].astype("int64")
    totals = df.groupby("sigla_uf", as_index=False)[vehicle_types].sum()
    totals.insert(0, "mes", month)
    totals.insert(0, "ano", YEAR)
    return pl.from_pandas(
        totals.melt(
            id_vars=["ano", "mes", "sigla_uf"],
            var_name="tipo_veiculo",
            value_name="quantidade",
        )
    )


def with_recomputed_total(path: Path) -> Path:
    """Regrava a planilha por município com o ``TOTAL`` igual à soma dos tipos.

    Args:
        path: Caminho do .xls.

    Returns:
        O caminho do .xlsx regravado.
    """
    df = read_municipio_sheet(path)
    df["TOTAL"] = df[list(df.columns[3:])].sum(axis=1)
    output = path.with_suffix(".xlsx")
    df.to_excel(output, index=False)
    return output


def build(work_dir: Path) -> Path:
    """Baixa e trata os 12 meses das duas tabelas.

    Args:
        work_dir: Pasta de trabalho, apagada no começo.

    Returns:
        A pasta com uma subpasta de parquet por tabela.
    """
    shutil.rmtree(work_dir, ignore_errors=True)
    input_dir = work_dir / "input"
    output_dir = work_dir / "output"
    input_dir.mkdir(parents=True)

    for month in MONTH_FOLDERS:
        print(f"=== {YEAR}-{month:02d} ===")
        municipio_file = fetch_sheet(month, "municipio_tipo", input_dir)

        if month in WRONG_UF_SHEET_MONTHS:
            uf = sum_by_uf(read_municipio_sheet(municipio_file), month)
            output_file_to_parquet(uf, "uf_tipo", output_dir)
        else:
            uf_file = fetch_sheet(month, "uf_tipo", input_dir)
            treat_uf_tipo_task.fn(str(uf_file), output_dir)

        if month == WRONG_TOTAL_MONTH:
            municipio_file = with_recomputed_total(municipio_file)
        treat_municipio_tipo_task.fn(str(municipio_file), output_dir)

    return output_dir


def upload(output_dir: Path) -> None:
    """Sobrescreve as partições de 2013 na staging de ``basedosdados-dev``.

    Args:
        output_dir: Saída de ``build``.
    """
    for table_id in ("uf_tipo", "municipio_tipo"):
        upload_to_gcs.fn(
            data_path=output_dir / table_id,
            dataset_id=DATASET_ID,
            table_id=table_id,
            bucket_name="basedosdados-dev",
            dump_mode="append",
        )


if __name__ == "__main__":
    upload(build(WORK_DIR))
