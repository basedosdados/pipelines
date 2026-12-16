"""
Corrige o dicionario na staging de basedosdados-dev.

Tira o espaço do fim de nome_coluna, regrava as chaves de
tipo_localizacao_diferenciada da escola com os rótulos do INEP e acrescenta a
chave 8 dessa coluna na turma. Sobe o arquivo com o mesmo nome e recria a
tabela externa. O original fica em
models/br_inep_censo_escolar/code/input/staging_dicionario/.

Rode a partir da raiz do repositório:

    uv run python models/br_inep_censo_escolar/code/dicionario_staging.py
"""

import csv
import shutil
from pathlib import Path

import basedosdados as bd

DATASET_ID = "br_inep_censo_escolar"
TABLE_ID = "dicionario"

ROOT = Path("models") / "br_inep_censo_escolar" / "code"

BACKUP = ROOT / "input" / "staging_dicionario"
OUTPUT = ROOT / "output" / TABLE_ID

PREFIX = f"staging/{DATASET_ID}/{TABLE_ID}/"

HEADER = ["id_tabela", "nome_coluna", "chave", "cobertura_temporal", "valor"]

COLUNA = "tipo_localizacao_diferenciada"

POVOS_TRADICIONAIS = "Área onde se localizam povos e comunidades tradicionais"

ESCOLA = [
    ["0", "(1)", "A escola não está em área de localização diferenciada"],
    ["1", "(1)", "Área de assentamento"],
    ["2", "(1)", "Terra indígena"],
    ["3", "(1)", "Área onde se localiza comunidade remanescente de quilombos"],
    ["4", "2012(1)2018", "Unidade de uso sustentável"],
    ["5", "2012(1)2018", "Unidade de uso sustentável em terra indígena"],
    [
        "6",
        "2012(1)2018",
        "Unidade de uso sustentável em área remanescente de quilombos",
    ],
    ["8", "2023(1)", POVOS_TRADICIONAIS],
]

TURMA = [["8", "2023(1)", POVOS_TRADICIONAIS]]


def download_staging(storage: bd.Storage) -> Path:
    """Baixa o CSV da staging para `BACKUP`, se ainda não estiver lá.

    Returns:
        O caminho do arquivo, relativo a `BACKUP`.
    """
    blobs = [
        blob
        for blob in storage.bucket.list_blobs(prefix=PREFIX)
        if blob.name.endswith(".csv")
    ]
    assert len(blobs) == 1, [blob.name for blob in blobs]
    path = Path(blobs[0].name.removeprefix(PREFIX))
    assert "=" not in path.as_posix(), path
    source = BACKUP / path
    if not source.exists():
        source.parent.mkdir(parents=True, exist_ok=True)
        blobs[0].download_to_filename(source)
    return path


def fix(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    """Aplica as correções às linhas do dicionário.

    Returns:
        As linhas corrigidas, sem repetição de tabela, coluna, chave e
        cobertura.
    """
    for row in rows:
        row["nome_coluna"] = row["nome_coluna"].strip()

    fixed = [
        row
        for row in rows
        if not (row["id_tabela"] == "escola" and row["nome_coluna"] == COLUNA)
    ]
    fixed += [
        dict(zip(HEADER, ["escola", COLUNA, *row], strict=True))
        for row in ESCOLA
    ]

    turma = {
        row["chave"]
        for row in fixed
        if row["id_tabela"] == "turma" and row["nome_coluna"] == COLUNA
    }
    fixed += [
        dict(zip(HEADER, ["turma", COLUNA, *row], strict=True))
        for row in TURMA
        if row[0] not in turma
    ]

    keys = [
        tuple(row[column] for column in HEADER if column != "valor")
        for row in fixed
    ]
    assert len(keys) == len(set(keys)), "chave repetida no dicionário"
    return fixed


def main() -> None:
    """Corrige o dicionário da staging e recria a tabela externa."""
    assert not OUTPUT.exists() or not any(OUTPUT.iterdir()), (
        f"Apague {OUTPUT} antes de rodar: tudo que estiver lá é enviado"
    )

    storage = bd.Storage(dataset_id=DATASET_ID, table_id=TABLE_ID)
    path = download_staging(storage)

    with (BACKUP / path).open(newline="", encoding="utf-8") as fin:
        reader = csv.DictReader(fin)
        assert reader.fieldnames == HEADER, reader.fieldnames
        rows = list(reader)

    trimmed = sum(
        row["nome_coluna"] != row["nome_coluna"].strip() for row in rows
    )
    fixed = fix(rows)
    print(
        f"{len(rows)} linhas antes, {len(fixed)} depois; "
        f"{trimmed} nomes com espaço corrigidos"
    )

    target = OUTPUT / path
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", newline="", encoding="utf-8") as fout:
        writer = csv.DictWriter(fout, fieldnames=HEADER, lineterminator="\n")
        writer.writeheader()
        writer.writerows(fixed)

    bd.Table(dataset_id=DATASET_ID, table_id=TABLE_ID).create(
        OUTPUT,
        if_table_exists="replace",
        if_storage_data_exists="replace",
    )

    shutil.rmtree(OUTPUT)


if __name__ == "__main__":
    main()
