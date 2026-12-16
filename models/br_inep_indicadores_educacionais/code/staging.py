"""Ordem das colunas dos CSVs enviados à staging de dev.

A tabela externa CSV lê as colunas pela posição, não pelo nome. Um arquivo com os
mesmos nomes em outra ordem é lido sem erro, com os valores nas colunas erradas
(#2453). Por isso a ordem vem sempre do schema da **staging de dev**, onde os
arquivos são gravados, e não da tabela final (que segue o `select` do modelo) nem
da staging de prod.
"""

import csv
import os
from pathlib import Path

import basedosdados as bd

STAGING = "basedosdados-dev.br_inep_indicadores_educacionais_staging"


def staging_columns(table_id: str, drop: list[str] | None = None) -> list[str]:
    """Colunas da staging de dev, na ordem da tabela externa, menos `drop`."""
    columns = bd.read_sql(
        f"select * from `{STAGING}.{table_id}` limit 0",
        billing_project_id="basedosdados-dev",
    ).columns
    return columns.drop(drop or []).to_list()


def check_headers(path: str | os.PathLike, table_id: str) -> None:
    """Falha se algum CSV em `path` não tiver o cabeçalho da staging de dev.

    Chamar antes de `bd.Table.create`: com `if_table_exists="replace"`, ele
    recria a tabela externa a partir dos arquivos enviados, e um cabeçalho
    diferente desalinha todos os anos que já estão na staging.
    """
    staging = staging_columns(table_id)
    root = Path(path)
    files = sorted(root.rglob("*.csv"))
    if not files:
        raise FileNotFoundError(f"Nenhum CSV em {root}")
    for file in files:
        partitions = [
            part.split("=")[0]
            for part in file.relative_to(root).parts[:-1]
            if "=" in part
        ]
        expected = [c for c in staging if c not in partitions]
        with open(file, newline="", encoding="utf-8") as f:
            header = next(csv.reader(f))
        if header != expected:
            wrong = [
                (i, got, exp)
                for i, (got, exp) in enumerate(
                    zip(header, expected, strict=False)
                )
                if got != exp
            ]
            raise ValueError(
                f"{file}: cabeçalho difere da staging {STAGING}.{table_id} "
                f"({len(header)} colunas, esperado {len(expected)}; "
                f"primeiras posições diferentes: {wrong[:5]})"
            )
