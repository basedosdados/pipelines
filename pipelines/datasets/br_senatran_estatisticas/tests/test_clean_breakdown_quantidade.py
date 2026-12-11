"""`clean_breakdown` converte a quantidade em inteiro sem multiplicá-la por 10.

Em 2015-02 e 2015-06 de `municipio_combustivel`, a planilha chega como
`" 58.0"`; tirar todo caractere que não é dígito deixava 580.
"""

import polars as pl
import pytest

from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.utils import clean_breakdown

IBGE = pl.DataFrame(
    {
        "nome": ["Goiânia"],
        "id_municipio": ["5208707"],
        "sigla_uf": ["GO"],
    }
)

LAYOUT = senatran_constants.LAYOUTS.value["municipio_combustivel"]


@pytest.mark.parametrize(
    ("texto", "esperado"),
    [
        ("58", 58),
        ("58.0", 58),
        (" 58.0", 58),
        ("889.0 ", 889),
        ("1.000", 1000),
        ("1.000.0", 1000),
        ("12 345", 12345),
        ("nan", None),
    ],
)
def test_quantidade_vira_inteiro(texto, esperado):
    bruto = pl.DataFrame(
        {
            "nome_uf": ["GOIAS"],
            "nome_denatran": ["GOIANIA"],
            "combustivel": ["GASOLINA"],
            "quantidade": [texto],
        }
    )
    final, _ = clean_breakdown(bruto, LAYOUT, 2015, 2, IBGE)
    assert final.get_column("quantidade").item() == esperado
