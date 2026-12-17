"""Nomes de arquivo fora do padrão que a fonte publica e o extrator tem que reconhecer.

De jan a mai/2020, os sete recortes têm links sem ponto antes da extensão
(``...-janeiro-2020-xlsx/@@download/file``). Em jan/2019, o combustível vem
como ``janeito``; em mar/2018, a cor vem como ``mac``.
"""

import pytest

from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.utils import (
    extract_breakdown_links,
    file_link,
    filename_from_url,
    month_from_filename,
)

PASTA = "/transportes/pt-br/centrais-de-conteudo"
SUFIXO = "/@@download/file"
SEM_PONTO = (
    f"{PASTA}/d-frota-por-uf-municipio-combustivel-janeiro-2020-xlsx{SUFIXO}"
)


class _Resposta:
    def __init__(self, texto: str):
        self.text = texto
        self.status_code = 200

    def raise_for_status(self) -> None:
        return None


class _Sessao:
    def __init__(self, texto: str):
        self.texto = texto

    def get(self, url, headers=None, timeout=None):
        return _Resposta(self.texto)


def test_nome_sem_ponto_ganha_a_extensao():
    assert (
        filename_from_url(f"https://www.gov.br{SEM_PONTO}")
        == "d-frota-por-uf-municipio-combustivel-janeiro-2020.xlsx"
    )


def test_link_sem_ponto_e_aceito():
    assert file_link(SEM_PONTO) == (
        f"https://www.gov.br{SEM_PONTO}",
        "d-frota-por-uf-municipio-combustivel-janeiro-2020.xlsx",
    )


@pytest.mark.parametrize(
    ("nome", "mes"),
    [
        ("d_frota_por_uf_municipio_combustivel_janeito_2019.xlsx", 1),
        ("frota_por_uf_municipio_cor_mac_18.xlsx", 3),
        ("d-frota-por-uf-municipio-combustivel-maio-2020.xlsx", 5),
        ("d_frota_por_uf_municipio_combustivel_janeiro_2019.xlsx", 1),
    ],
)
def test_mes_do_nome(nome, mes):
    assert month_from_filename(nome) == mes


def test_recorte_acha_os_meses_de_2020_sem_ponto():
    meses = ("janeiro", "fevereiro", "marco", "abril", "maio")
    pagina = "".join(
        f'<a href="{PASTA}/d-frota-por-uf-municipio-combustivel-{mes}-2020-xlsx{SUFIXO}">x</a>'
        for mes in meses
    )
    layout = senatran_constants.LAYOUTS.value["municipio_combustivel"]
    links = extract_breakdown_links(2020, layout, session=_Sessao(pagina))  # pyrefly: ignore [bad-argument-type]
    assert sorted(links) == [1, 2, 3, 4, 5]
