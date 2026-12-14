"""Célula vazia na fonte chega nula à staging, e não como o texto `nan` ou `None`.

No ano de fabricação de 2013, `Ano Modelo` e `Ano Fabricação` vêm vazios em
parte das linhas. A gravação em parquet converte as colunas em texto, e uma
quantidade inteira com nulo no mês não pode virar `"58.0"`.
"""

import pandas as pd
import polars as pl

from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.utils import (
    clean_breakdown,
    output_file_to_parquet,
)

IBGE = pl.DataFrame(
    {
        "nome": ["Acrelândia"],
        "id_municipio": ["1200013"],
        "sigla_uf": ["AC"],
    }
)

LAYOUT = senatran_constants.LAYOUTS.value["municipio_ano_fabricacao_modelo"]


def test_dimensao_nula_continua_nula_na_limpeza():
    bruto = pl.DataFrame(
        {
            "nome_uf": ["ACRE", "ACRE"],
            "nome_denatran": ["ACRELANDIA", "ACRELANDIA"],
            "ano_modelo": [None, "2010"],
            "ano_fabricacao": [None, "2009"],
            "quantidade": ["2", "31"],
        },
        schema={
            c: pl.Utf8
            for c in (
                "nome_uf",
                "nome_denatran",
                "ano_modelo",
                "ano_fabricacao",
                "quantidade",
            )
        },
    )

    final, descartadas = clean_breakdown(bruto, LAYOUT, 2013, 10, IBGE)

    assert descartadas == 0
    assert final.sort("quantidade").select(
        "ano_modelo", "ano_fabricacao", "quantidade"
    ).rows() == [(None, None, 2), ("2010", "2009", 31)]


def test_parquet_grava_nulo_e_inteiro_sem_ponto(tmp_path):
    tabela = pl.DataFrame(
        {
            "ano": [2013, 2013],
            "mes": [10, 10],
            "sigla_uf": ["AC", "AC"],
            "id_municipio": ["1200013", "1200013"],
            "ano_modelo": [None, "2010"],
            "ano_fabricacao": [None, "2009"],
            "quantidade": [58, None],
        },
        schema_overrides={"quantidade": pl.Int64},
    )

    pasta = output_file_to_parquet(
        tabela, "municipio_ano_fabricacao_modelo", tmp_path
    )

    lido = pd.read_parquet(pasta / "ano=2013" / "mes=10" / "data.parquet")
    assert lido.to_dict(orient="list") == {
        "sigla_uf": ["AC", "AC"],
        "id_municipio": ["1200013", "1200013"],
        "ano_modelo": [None, "2010"],
        "ano_fabricacao": [None, "2009"],
        "quantidade": ["58", None],
    }
