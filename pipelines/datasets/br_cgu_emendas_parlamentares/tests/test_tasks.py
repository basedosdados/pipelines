"""Testes das colunas do `microdados.csv`, sem rede nem BigQuery."""

from pathlib import Path

import pandas as pd

from pipelines.datasets.br_cgu_emendas_parlamentares.tasks import (
    convert_str_to_float,
)
from pipelines.utils.schema_check import (
    Column,
    SchemaCheckResult,
    StagingSchema,
    UploadSchema,
    check,
)
from pipelines.utils.utils import bq_safe_column_name

SOURCE_COLUMNS = [
    "Ano da Emenda",
    "Código da Emenda",
    "Possui Apoiador/Solicitante? ",
    "Valor Empenhado",
    "Valor Liquidado",
    "Valor Pago",
    "Valor Restos A Pagar Inscritos",
    "Valor Restos A Pagar Cancelados",
    "Valor Restos A Pagar Pagos",
]

STAGING_COLUMNS = [
    "Ano da Emenda",
    "Código da Emenda",
    "Possui Apoiador Solicitante",
    "Valor Empenhado",
    "Valor Liquidado",
    "Valor Pago",
    "Valor Restos A Pagar Inscritos",
    "Valor Restos A Pagar Cancelados",
    "Valor Restos A Pagar Pagos",
]

NEW_COLUMN = "Data da Publicação"


def convert_source(tmp_path: Path, source_columns: list[str]) -> Path:
    """Grava uma fonte de uma linha e a passa pelo `convert_str_to_float`.

    Args:
        tmp_path: Diretório temporário do teste.
        source_columns: Cabeçalho do `EmendasParlamentares.csv`, como a
            fonte manda.

    Returns:
        O diretório com o `microdados.csv` gerado.
    """
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    row = [
        "1,5" if name.startswith("Valor") else "x" for name in source_columns
    ]
    content = ";".join(source_columns) + "\n" + ";".join(row) + "\n"
    (input_dir / "EmendasParlamentares.csv").write_bytes(
        content.encode("latin1")
    )
    staging_columns = [bq_safe_column_name(name) for name in STAGING_COLUMNS]
    return convert_str_to_float.fn(
        input_dir=input_dir,
        output_dir=tmp_path / "output",
        staging_columns=staging_columns,
    )


def check_against_staging(output_dir: Path) -> SchemaCheckResult:
    """Compara o `microdados.csv` gerado com a staging de `STAGING_COLUMNS`.

    Args:
        output_dir: Diretório com o `microdados.csv`.

    Returns:
        O resultado do `check` do `schema_check`, o mesmo do upload.
    """
    staging = StagingSchema(tuple(Column.of(name) for name in STAGING_COLUMNS))
    upload = UploadSchema.from_files(output_dir, "csv")
    return check(staging, upload, "csv")


def read_header(output_dir: Path) -> list[str]:
    """Lê o cabeçalho do `microdados.csv` gerado."""
    return pd.read_csv(output_dir / "microdados.csv", nrows=0).columns.tolist()


def test_unchanged_source_matches_staging(tmp_path: Path) -> None:
    """Sem mudança na fonte, o CSV sai igual à staging e nada é acusado."""
    output_dir = convert_source(tmp_path, SOURCE_COLUMNS)

    assert read_header(output_dir) == STAGING_COLUMNS
    assert not check_against_staging(output_dir).has_changes


def test_new_column_in_the_middle_goes_to_the_end(tmp_path: Path) -> None:
    """Coluna nova no meio da fonte vai para o fim do CSV e só gera aviso."""
    source_columns = SOURCE_COLUMNS[:2] + [NEW_COLUMN] + SOURCE_COLUMNS[2:]  # noqa: RUF005
    output_dir = convert_source(tmp_path, source_columns)
    result = check_against_staging(output_dir)

    assert read_header(output_dir) == STAGING_COLUMNS + [NEW_COLUMN]  # noqa: RUF005
    assert result.errors == []
    assert result.warnings
    assert [column.name for column in result.added_columns] == [
        bq_safe_column_name(NEW_COLUMN)
    ]


def test_missing_column_stops_the_load(tmp_path: Path) -> None:
    """Coluna da staging que some da fonte gera erro."""
    source_columns = [
        name for name in SOURCE_COLUMNS if name != "Código da Emenda"
    ]
    output_dir = convert_source(tmp_path, source_columns)

    assert check_against_staging(output_dir).errors
