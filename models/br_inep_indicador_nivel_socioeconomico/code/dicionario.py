"""Tabela `dicionario`: rótulos dos códigos das quatro tabelas do INSE.

Rode depois dos scripts das tabelas: a cobertura temporal de cada código é
calculada a partir dos anos em que ele aparece no parquet de cada tabela, em
vez de mantida à mão.

`classificacao` (só na tabela `escola`) tem um texto por edição, tirado da
nota técnica do Inep daquele ano (ver `constants.NOTAS_TECNICAS`): até 2015 é
um grupo de escolas; de 2019 em diante, um nível da escala do Inse.

Uso:
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.dicionario
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.dicionario --upload
"""

import sys

import pandas as pd

from models.br_inep_indicador_nivel_socioeconomico.code.constants import (
    CLASSIFICACAO,
    ROTULOS,
)
from models.br_inep_indicador_nivel_socioeconomico.code.utils import (
    OUTPUT,
    upload,
    write_parquet,
)

TABLE_ID = "dicionario"
TABELAS = ["brasil", "escola", "municipio", "uf"]
COLUNAS = ["id_tabela", "nome_coluna", "chave", "cobertura_temporal", "valor"]


def cobertura(anos: list[int]) -> str:
    """Anos -> notação da BD, agrupando as edições bienais do Saeb.

    >>> cobertura([2013, 2015, 2019, 2021, 2023])
    '2013(2)2015, 2019(2)2023'
    >>> cobertura([2021])
    '2021(1)2021'
    """
    anos = sorted(set(anos))
    trechos: list[list[int]] = [[anos[0]]]
    for ano in anos[1:]:
        if ano - trechos[-1][-1] == 2:
            trechos[-1].append(ano)
        else:
            trechos.append([ano])
    return ", ".join(
        f"{t[0]}(2){t[-1]}" if len(t) > 1 else f"{t[0]}(1){t[0]}"
        for t in trechos
    )


def codigos(table_id: str) -> list[dict]:
    df = pd.read_parquet(OUTPUT / table_id)
    df["ano"] = df["ano"].astype(int)
    linhas = []
    for coluna, rotulos in ROTULOS.items():
        if coluna not in df.columns:
            continue
        anos_por_codigo = df.groupby(coluna)["ano"].unique()
        sem_rotulo = set(anos_por_codigo.index) - set(rotulos)
        if sem_rotulo:
            raise ValueError(
                f"{table_id}.{coluna}: códigos sem rótulo {sem_rotulo}"
            )
        for codigo, anos in anos_por_codigo.items():
            linhas.append(
                {
                    "id_tabela": table_id,
                    "nome_coluna": coluna,
                    "chave": codigo,
                    "cobertura_temporal": cobertura(list(anos)),
                    "valor": rotulos[str(codigo)],
                }
            )
    return linhas


def classificacao() -> list[dict]:
    df = pd.read_parquet(OUTPUT / "escola", columns=["ano", "classificacao"])
    df["ano"] = df["ano"].astype(int)
    for ano in df["ano"].unique().tolist():
        valores = df.loc[df["ano"] == ano, "classificacao"]
        sem_texto = set(valores.dropna()) - set(CLASSIFICACAO[ano])
        if sem_texto:
            raise ValueError(
                f"escola.classificacao {ano}: sem texto {sem_texto}"
            )
    return [
        {
            "id_tabela": "escola",
            "nome_coluna": "classificacao",
            "chave": chave,
            "cobertura_temporal": cobertura([ano]),
            "valor": valor,
        }
        for ano, textos in CLASSIFICACAO.items()
        for chave, valor in textos.items()
    ]


def main() -> None:
    linhas = [linha for t in TABELAS for linha in codigos(t)] + classificacao()
    df = pd.DataFrame(linhas, columns=COLUNAS).sort_values(COLUNAS[:4])

    duplicadas = df.duplicated(COLUNAS[:4])
    if duplicadas.any():
        raise ValueError(f"dicionario: chaves repetidas\n{df[duplicadas]}")

    write_parquet(df, TABLE_ID, partition=None)
    print(f"dicionario: {len(df)} linhas")

    if "--upload" in sys.argv:
        upload(TABLE_ID)


if __name__ == "__main__":
    main()
