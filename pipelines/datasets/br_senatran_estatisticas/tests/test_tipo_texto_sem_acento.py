"""Páginas de 2014 a 2016, em que o texto dos links da frota por tipo vem sem acento."""

from types import SimpleNamespace

import pytest

from pipelines.datasets.br_senatran_estatisticas import utils
from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)

PASTA = "/transportes/pt-br/assuntos/transito/arquivos-senatran/estatisticas/renavam/2015"
SUFIXO = "/@@download/file"


def _bloco(mes: str, abreviado: str, uf: str, municipio: str) -> str:
    def link(nome: str, texto: str) -> str:
        return f'<a href="{PASTA}/{mes}/{nome}_{abreviado}_15.rar{SUFIXO}">{texto}</a>'

    return (
        f"<p><strong>frota nacional ({mes} de 2015)</strong></p>"
        f"<p>01-{link('frota_por_uf_e_tipo', uf)}<br/>"
        f"02-{link('frota_por_uf_e_ano_de_fabr', 'frota por uf e ano de fabricacao')}<br/>"
        f"03-{link('frota_por_municipio_e_tipo', municipio)}</p>"
    )


def _pagina(uf: str, municipio: str) -> str:
    return (
        "<html><body>"
        + _bloco("abril", "abr", uf, municipio)
        + _bloco("março", "mar", uf, municipio)
        + "</body></html>"
    )


@pytest.mark.parametrize(
    ("uf", "municipio"),
    [
        ("frota por uf e tipo de veiculo", "frota por municipio e tipo"),
        ("Frota por UF e Tipo de Veículo", "Frota por Município e Tipo"),
    ],
    ids=["sem_acento", "com_acento"],
)
@pytest.mark.parametrize(
    ("table_id", "filetype", "nome"),
    [
        (
            "uf_tipo",
            senatran_constants.UF_TIPO_BASIC_FILENAME.value,
            "frota_por_uf_e_tipo",
        ),
        (
            "municipio_tipo",
            senatran_constants.MUNIC_TIPO_BASIC_FILENAME.value,
            "frota_por_municipio_e_tipo",
        ),
    ],
)
@pytest.mark.parametrize(("month", "abreviado"), [(3, "mar"), (4, "abr")])
def test_acha_o_arquivo_com_e_sem_acento(
    monkeypatch, uf, municipio, table_id, filetype, nome, month, abreviado
):
    monkeypatch.setattr(utils, "log", lambda *args: None)
    monkeypatch.setattr(
        utils.requests,
        "get",
        lambda url, headers=None: SimpleNamespace(
            text=_pagina(uf, municipio), status_code=200
        ),
    )
    links = utils.extract_links_post_2012(month, 2015, "pasta")
    arquivos = utils.select_table_files(links, table_id, filetype, 2015, month)
    assert [utils.filename_from_url(a["file_url"]) for a in arquivos] == [
        f"{nome}_{abreviado}_15.rar"
    ]
    assert arquivos[0]["type_of_file"] == (
        utils.DenatranType.UF
        if table_id == "uf_tipo"
        else utils.DenatranType.Municipio
    )
