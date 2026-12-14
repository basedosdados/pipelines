"""
Script para subir dados da tabela turma do censo escolar de 2025

Rode a partir da raiz do repositório:

    uv run python models/br_inep_censo_escolar/code/turma_2025.py

O arquivo bruto do INEP deve estar em
models/br_inep_censo_escolar/code/input/TURMAS_2025.CSV
"""

import io
import os
import shutil
from pathlib import Path

import basedosdados as bd
import pandas as pd
import requests

ANO = 2025

ROOT = Path("models") / "br_inep_censo_escolar" / "code"

INPUT = ROOT / "input"
OUTPUT = ROOT / "output"

RAW_FILE = INPUT / f"TURMAS_{ANO}.CSV"

ARCH_URL = "https://docs.google.com/spreadsheets/d/1qRf25hLSPYX-bSSyffk0DJP_C_mpCHngDY2x_kIohVo/export?format=csv"

# NOTE: a arquitetura ainda não tem a coluna original_name_2025. Os nomes das
# colunas do arquivo de 2025 são os mesmos de 2024, então usamos o mapeamento
# de 2024. Se o INEP mudar algum nome, adicione original_name_2025 na
# arquitetura e troque aqui.
ORIGINAL_NAME_COL = "original_name_2024"

REDE = {"1": "federal", "2": "estadual", "3": "municipal", "4": "privada"}


def read_architecture() -> pd.DataFrame:
    return pd.read_csv(
        io.StringIO(
            requests.get(ARCH_URL, timeout=10).content.decode("utf-8")
        ),
        dtype=str,
        na_values="",
    )


def get_renames(arch: pd.DataFrame) -> dict[str, str]:
    """Mapeia nome original do INEP -> nome na arquitetura"""
    # pyrefly: ignore [bad-index]
    mapped = arch.loc[
        (arch["name"] != "(deletado)") & (arch[ORIGINAL_NAME_COL].notna()),
    ][[ORIGINAL_NAME_COL, "name"]]
    return dict(zip(mapped[ORIGINAL_NAME_COL], mapped["name"], strict=True))


def read_raw(renames: dict[str, str]) -> pd.DataFrame:
    header = pd.read_csv(RAW_FILE, sep=";", nrows=0).columns

    missing = [i for i in renames if i not in header]
    unmapped = [i for i in header if i not in renames]

    # Essas colunas existem na arquitetura mas não vêm no arquivo do INEP.
    # Em 2024 eram as mesmas (IN_CONVENIADA_PP, IN_EDUCACAO_INDIGENA,
    # TP_CONVENIO_PODER_PUBLICO, TX_HR_INICIAL, TX_MI_INICIAL) e ficaram nulas.
    print(f"Colunas da arquitetura ausentes em {ANO}: {missing}")
    print(f"Colunas de {ANO} fora da arquitetura (descartadas): {unmapped}")

    # Lê só as colunas usadas: o arquivo tem 104 colunas e ~650 MB
    df = pd.read_csv(
        RAW_FILE,
        sep=";",
        usecols=[i for i in renames if i in header],
    )

    df[missing] = None

    return df[list(renames)].rename(columns=renames)  # type: ignore


def clean(
    df: pd.DataFrame, arch: pd.DataFrame, uf_map: dict[str, str]
) -> pd.DataFrame:
    assert (df["ano"] == ANO).all(), df["ano"].unique()

    for i in arch.loc[arch["bigquery_type"] == "STRING"]["name"]:
        if i in df.columns:
            # NOTE: fillna("") porque a coerção astype("Int64").astype("String")
            # cria <NA> e ao salvar o csv, <NA> não é salvo como um valor
            # vazio i.e "", ele salva como <NA> e isso é intepretado como uma string no BQ
            df[i] = df[i].astype("Int64").astype("string").fillna("")  # type: ignore

    # NOTE: em 2025 NU_DURACAO_TURMA vem com casas decimais em ~3.760 turmas
    # (ex.: 313.33333333). A coluna é INT64 na arquitetura e o safe_cast do dbt
    # transformaria esses valores em NULL, então arredondamos para o minuto
    # mais próximo. Nas demais colunas INT64 o astype abaixo falha se houver
    # valor não inteiro.
    df["numero_duracao_turma"] = df["numero_duracao_turma"].round()

    for i in arch.loc[arch["bigquery_type"] == "INT64"]["name"]:
        if i in df.columns:
            df[i] = df[i].astype("Int64")

    df["sigla_uf"] = df["sigla_uf"].replace(uf_map)  # type: ignore
    df["rede"] = df["rede"].replace(REDE)  # type: ignore

    ufs_invalidas = set(df["sigla_uf"].unique()) - set(uf_map.values())
    assert not ufs_invalidas, f"CO_UF sem sigla: {ufs_invalidas}"

    redes_invalidas = set(df["rede"].unique()) - set(REDE.values())
    assert not redes_invalidas, (
        f"TP_DEPENDENCIA desconhecido: {redes_invalidas}"
    )

    return df


def save_partitions(
    df: pd.DataFrame,
    partitions: list[str],
    cols_order: list[str],
    output: Path,
) -> None:
    assert partitions == ["ano", "sigla_uf"], partitions

    missing_cols = [i for i in cols_order if i not in df.columns]
    print(
        f"Colunas da staging que não existem no dado (nulas): {missing_cols}"
    )
    df[missing_cols] = None

    # Remove só a partição do ano, pra não subir arquivos de execuções antigas
    shutil.rmtree(output / f"ano={ANO}", ignore_errors=True)

    n_rows = 0
    for keys, df_split in df.groupby(partitions):
        ano, sigla_uf = keys  # type: ignore
        save_path = output / f"ano={ano}" / f"sigla_uf={sigla_uf}"
        os.makedirs(save_path, exist_ok=True)
        df_split.drop(columns=partitions)[cols_order].to_csv(  # type: ignore
            save_path / f"{ano}_{sigla_uf}.csv", index=False
        )
        n_rows += len(df_split)

    assert n_rows == len(df), (n_rows, len(df))
    print(f"{n_rows} linhas salvas em {output / f'ano={ANO}'}")


if __name__ == "__main__":
    os.makedirs(OUTPUT, exist_ok=True)

    arch = read_architecture()
    renames = get_renames(arch)

    df_turma = read_raw(renames)

    bd_dir = bd.read_sql(
        "SELECT id_uf, sigla FROM `basedosdados.br_bd_diretorios_brasil.uf`",
        billing_project_id="basedosdados-dev",
    )
    uf_map = {i["id_uf"]: i["sigla"] for i in bd_dir.to_dict("records")}  # type: ignore

    df_turma = clean(df_turma, arch, uf_map)

    tb = bd.Table(dataset_id="br_inep_censo_escolar", table_id="turma")

    # A staging é uma external table de CSV, que lê as colunas por posição:
    # a ordem tem que ser a mesma dos CSVs dos anos anteriores
    bq_cols = tb._get_columns_from_bq()
    partitions = [i["name"] for i in bq_cols["partition_columns"]]
    bq_storage_cols_order = [i["name"] for i in bq_cols["columns"]]

    save_partitions(df_turma, partitions, bq_storage_cols_order, OUTPUT)

    tb.create(
        OUTPUT, if_table_exists="replace", if_storage_data_exists="replace"
    )
