"""Nomes emendados de 2013 e 2014 e variantes do ano de fabricação que o extrator tem que reconhecer.

De jun/2013 a ago/2014, os sete recortes vêm com o nome colado depois de
``municipio`` (``3_frotaporufmunicipiocombustivel_jan2014.xlsx``), e o ano de
fabricação usa ``anofabrmodelo``, ``anomodelofabr``, ``ano_modelo_fabr`` e
``ano_fabr_modelo`` até 2016. Os arquivos por UF e os de marca e modelo, que
também falam em ano de fabricação, não são do recorte. A série começa em
2013: a página de 2012 não é lida.
"""

import datetime

import pytest

from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.utils import (
    available_months,
    matches_layout,
)

LAYOUTS = senatran_constants.LAYOUTS.value


@pytest.mark.parametrize(
    ("table_id", "nome"),
    [
        (
            "municipio_combustivel",
            "3_frotaporufmunicipiocombustivel_jan2014.xlsx",
        ),
        (
            "municipio_cor",
            "4_quantidadeveiculosporufmunicipiocor_jan2014.xlsx",
        ),
        ("municipio_cep", "2_frotaporufmunicipiocep_ago2014.xls"),
        ("municipio_potencia", "5_frotaporufmunicipiopotencia_jan2014.xlsx"),
        ("municipio_restricao", "6_frotaporufmunicipiorestricao_jan2014.xlsx"),
        (
            "municipio_tipo_especie_eixos",
            "8_frotaporufmunicipiotipoespecieeixos_jul.xls",
        ),
        (
            "municipio_ano_fabricacao_modelo",
            "1_frotaporufmunicipioanofabrmodelo_jan2014.xlsx",
        ),
        (
            "municipio_ano_fabricacao_modelo",
            "1_frotaporufmunicipioanomodelofabr_abr2014.xlsx",
        ),
        (
            "municipio_ano_fabricacao_modelo",
            "1_frota_uf_municipio_ano_modelo_fabr_set_2014.xlsx",
        ),
        (
            "municipio_ano_fabricacao_modelo",
            "1_frota_por_uf_municipio_ano_fabr_modelo_dez_2016.xlsx",
        ),
        (
            "municipio_ano_fabricacao_modelo",
            "1-_ano_de_fabricacao_e_modelo_novembro_2016.xlsx",
        ),
        ("municipio_cor", "frota_por_uf_municipio_e_cor_set_2017.xlsx"),
        (
            "municipio_ano_fabricacao_modelo",
            "1quantidadeveiculosufmunicipioanofabr_modelo_jun-2013.zip",
        ),
        (
            "municipio_ano_fabricacao_modelo",
            "1_quantidadedeveiculosporufmunicipioeanodefabrmodelo_ago2013.rar",
        ),
        ("municipio_cep", "2quantidadeveiculosufmunicipiocep_jun_2013.zip"),
        (
            "municipio_combustivel",
            "3_quantidadedeveiculosporufmunicipiocombustivel_set2013.rar",
        ),
        (
            "municipio_cor",
            "4quantidadeveiculosporufmunicipioecor_out_2013.zip",
        ),
        (
            "municipio_potencia",
            "5quantidadeveiculosporufmunicipiopotencia_dez2013.zip",
        ),
        (
            "municipio_restricao",
            "6quantidadeveiculosufmunicipiotiporestricao_jul_2013.zip",
        ),
        (
            "municipio_restricao",
            "6quantidadeveiculosporufmunicipiotipo_de_restricao_nov2013.zip",
        ),
        (
            "municipio_tipo_especie_eixos",
            "8quantidadeveiculosporufmunicipiotipoespecie_eixos_out_2013.zip",
        ),
    ],
)
def test_nome_e_do_recorte(table_id, nome):
    assert matches_layout(nome, LAYOUTS[table_id])


@pytest.mark.parametrize(
    "nome",
    [
        "7_frotaufmunicipiomarcamodeloanofabr_dez_16.rar",
        "frota_por_ano_de_fabr-dez_16.xls",
        "frotaregufanofabrjan-2014.xlsx",
        "frota_reg_uf_ano_de_fabr_set_2017.xls",
        "frota_por_uf_e_ano_de_fabr_out_2014.xlsx",
        "frota_por_municipio_e_tipo_dez_2014.xlsx",
        "frotamunicjan2014.xlsx",
        "7_frotaporufmunicipiomarcamodelo_jan2014.zip",
        "7quantidadeveiculosufmunicipimarca_modelo_jul_2013.zip",
        "frotaregufanodefabr2013_agosto.zip",
    ],
)
def test_nome_de_outra_tabela_nao_e_de_nenhum_recorte(nome):
    assert not any(matches_layout(nome, layout) for layout in LAYOUTS.values())


class _Resposta:
    def __init__(self, texto: str):
        self.text = texto
        self.status_code = 200

    def raise_for_status(self) -> None:
        return None


class _Sessao:
    """Devolve a página de cada ano e guarda quais anos foram pedidos."""

    def __init__(self, paginas: dict[int, str]):
        self.paginas = paginas
        self.anos: list[int] = []

    def get(self, url, headers=None, timeout=None):
        ano = int(url.rsplit("-", 1)[-1])
        self.anos.append(ano)
        return _Resposta(self.paginas[ano])


def test_serie_comeca_em_2013_sem_ler_a_pagina_de_2012():
    pasta = "/transportes/pt-br/x"
    paginas = {
        2012: f'<a href="{pasta}/frotamunic-dez-2012.zip">x</a>',
        2013: (
            f'<a href="{pasta}/6quantidadeveiculosufmunicipiotiporestricao.zip">x</a>'
            f'<a href="{pasta}/6quantidadeveiculosufmunicipiotiporestricao_jul_2013.zip">x</a>'
        ),
        2014: (
            f'<a href="{pasta}/6_frotaporufmunicipiorestricao_jan2014.xlsx">x</a>'
            f'<a href="{pasta}/6_frota_uf_municipio_restricao_set_2014.xlsx">x</a>'
        ),
    }
    sessao = _Sessao(paginas)
    meses = available_months(
        LAYOUTS["municipio_restricao"],
        start_after=datetime.date(2011, 12, 1),
        today=datetime.date(2014, 12, 15),
        session=sessao,  # pyrefly: ignore [bad-argument-type]
    )
    assert [(ano, mes) for ano, mes, _ in meses] == [
        (2013, 7),
        (2014, 1),
        (2014, 9),
    ]
    assert 2012 not in sessao.anos
