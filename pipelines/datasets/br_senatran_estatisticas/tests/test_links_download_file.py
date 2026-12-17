"""Links no formato do gov.br desde nov/2026: relativos e com ``/@@download/file``.

Com esse formato, os dois extratores deixaram de reconhecer os arquivos e os
flows terminavam em ``Completed`` dizendo "0 meses disponíveis" (#2381).
"""

import datetime

import pytest
import requests

from pipelines.datasets.br_senatran_estatisticas import utils
from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.utils import (
    NoFilesOnPageError,
    available_months,
    download,
    extract_breakdown_links,
    file_link,
    filename_from_url,
)

PASTA = "/transportes/pt-br/assuntos/transito/conteudo-Senatran/frota-de-veiculos-2026-2"
SUFIXO = "/@@download/file"

RECORTES = {
    "municipio_ano_fabricacao_modelo": "f_frota_por_uf_municipio_ano_fab_mod",
    "municipio_cep": "a_frota_por_uf_municipio_cep",
    "municipio_combustivel": "d_frota_por_uf_municipio_combustivel",
    "municipio_cor": "c_frota_por_uf_municipio_cor",
    "municipio_potencia": "e_frota_por_uf_municipio_potencia",
    "municipio_restricao": "h_frota_por_uf_municipio_restricao",
    "municipio_tipo_especie_eixos": "g_frota_por_uf_municipio_tipo_especie_eixos",
}


def _bloco(mes: str) -> str:
    """Um mês da página anual, no HTML que o gov.br publica hoje."""
    recortes = "<br/>".join(
        f'<a href="{PASTA}/{nome}_{mes.lower()}_2026.xlsx{SUFIXO}">{nome}</a>'
        for nome in RECORTES.values()
    )
    return (
        f"<p><strong>Frota Nacional ({mes} de 2026)</strong></p>"
        f'<p>01 - <a href="{PASTA}/frota_por_uf_e_tipo_de_veiculo_{mes.lower()}_2026.xlsx{SUFIXO}">'
        "Frota por UF e Tipo de Veículo</a><br/>"
        f'02 - <a href="{PASTA}/frota_por_municipio_e_tipo_{mes.lower()}_2026.xlsx{SUFIXO}">'
        "Frota por Município e Tipo</a></p>"
        f"<p><strong>Quantidade de Veículos por Município ({mes} de 2026)</strong></p>"
        f"<p>{recortes}</p>"
    )


PAGINA_2026 = (
    f"<html><body>{_bloco('Outubro')}{_bloco('Setembro')}</body></html>"
)
PAGINA_SEM_ARQUIVOS = (
    "<html><body><p><strong>Frota Nacional (Outubro de 2026)</strong></p>"
    '<p><a href="/transportes/pt-br/outra-pagina">Frota por UF e Tipo</a></p>'
    "</body></html>"
)


class _Resposta:
    def __init__(self, texto: str, status: int = 200):
        self.text = texto
        self.status_code = status

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}", response=self)  # pyrefly: ignore [bad-argument-type]


class _Sessao:
    """Devolve uma resposta por ano, a partir do fim da URL da página anual."""

    def __init__(self, paginas: dict[int, _Resposta]):
        self.paginas = paginas

    def get(self, url, headers=None, timeout=None):
        return self.paginas[int(url.rsplit("-", 1)[-1])]


def test_nome_do_arquivo_vem_antes_do_sufixo():
    url = f"https://www.gov.br{PASTA}/c_frota_por_uf_municipio_cor_outubro_2026.xlsx{SUFIXO}"
    assert (
        filename_from_url(url)
        == "c_frota_por_uf_municipio_cor_outubro_2026.xlsx"
    )
    # o formato antigo continua funcionando
    assert filename_from_url(
        "https://www.gov.br/x/frota_cor_jan_2019.xlsx"
    ) == ("frota_cor_jan_2019.xlsx")


@pytest.mark.parametrize(
    "nome",
    [
        "%2Ftmp%2Ffrota_cor_outubro_2026.xlsx",
        "..%2Ffrota_cor_outubro_2026.xlsx",
    ],
)
def test_nome_com_separador_de_pasta_nao_vira_arquivo(nome):
    # decodificado, o nome levaria o download para fora da pasta de destino
    assert file_link(f"{PASTA}/{nome}{SUFIXO}") is None


@pytest.mark.parametrize("table_id", sorted(RECORTES))
def test_recortes_encontram_os_meses_no_formato_atual(table_id):
    sessao = _Sessao({2026: _Resposta(PAGINA_2026)})
    layout = senatran_constants.LAYOUTS.value[table_id]
    links = extract_breakdown_links(2026, layout, session=sessao)  # pyrefly: ignore [bad-argument-type]

    assert sorted(links) == [9, 10]
    esperado = f"{RECORTES[table_id]}_outubro_2026.xlsx"
    # URL absoluta e com o sufixo: sem ele o gov.br devolve HTML, não a planilha
    assert links[10] == f"https://www.gov.br{PASTA}/{esperado}{SUFIXO}"
    assert filename_from_url(links[10]) == esperado


def test_download_grava_com_o_nome_do_arquivo(tmp_path):
    class _Download:
        content = b"PK\x03\x04"
        headers: dict[str, str] = {}

        def raise_for_status(self) -> None:
            pass

    class _SessaoDownload:
        def get(self, url, headers=None, timeout=None):
            return _Download()

    url = f"https://www.gov.br{PASTA}/c_frota_por_uf_municipio_cor_outubro_2026.xlsx{SUFIXO}"
    arquivo = download(url, tmp_path, session=_SessaoDownload())
    assert arquivo.name == "c_frota_por_uf_municipio_cor_outubro_2026.xlsx"


def test_available_months_devolve_outubro():
    sessao = _Sessao({2026: _Resposta(PAGINA_2026)})
    meses = available_months(
        senatran_constants.LAYOUTS.value["municipio_cor"],
        start_after=datetime.date(2026, 9, 1),
        today=datetime.date(2026, 12, 7),
        session=sessao,  # pyrefly: ignore [bad-argument-type]
    )
    assert [(ano, mes) for ano, mes, _ in meses] == [(2026, 10)]


@pytest.mark.parametrize(
    "hoje", [datetime.date(2027, 2, 10), datetime.date(2027, 12, 7)]
)
def test_falha_quando_so_a_pagina_do_ano_corrente_nao_tem_o_recorte(hoje):
    sessao = _Sessao(
        {
            2026: _Resposta(PAGINA_2026),
            2027: _Resposta(PAGINA_SEM_ARQUIVOS),
        }
    )
    with pytest.raises(NoFilesOnPageError, match="na página de 2027"):
        available_months(
            senatran_constants.LAYOUTS.value["municipio_cor"],
            start_after=datetime.date(2026, 10, 1),
            today=hoje,
            session=sessao,  # pyrefly: ignore [bad-argument-type]
        )


def test_falha_em_janeiro_quando_nenhuma_das_duas_paginas_tem_o_recorte():
    sessao = _Sessao(
        {
            2026: _Resposta(PAGINA_SEM_ARQUIVOS),
            2027: _Resposta(PAGINA_SEM_ARQUIVOS),
        }
    )
    with pytest.raises(NoFilesOnPageError, match="páginas de 2026 e 2027"):
        available_months(
            senatran_constants.LAYOUTS.value["municipio_cor"],
            start_after=datetime.date(2026, 10, 1),
            today=datetime.date(2027, 1, 10),
            session=sessao,  # pyrefly: ignore [bad-argument-type]
        )


def test_falha_quando_a_pagina_do_ano_corrente_nao_pode_ser_lida():
    sessao = _Sessao({2026: _Resposta("", status=403)})
    with pytest.raises(requests.HTTPError):
        available_months(
            senatran_constants.LAYOUTS.value["municipio_cor"],
            start_after=datetime.date(2026, 9, 1),
            today=datetime.date(2026, 12, 7),
            session=sessao,  # pyrefly: ignore [bad-argument-type]
        )


def test_falha_em_fevereiro_quando_a_pagina_do_ano_corrente_da_404():
    sessao = _Sessao(
        {2026: _Resposta(PAGINA_2026), 2027: _Resposta("", status=404)}
    )
    with pytest.raises(requests.HTTPError):
        available_months(
            senatran_constants.LAYOUTS.value["municipio_cor"],
            start_after=datetime.date(2026, 10, 1),
            today=datetime.date(2027, 2, 10),
            session=sessao,  # pyrefly: ignore [bad-argument-type]
        )


@pytest.mark.parametrize(
    "pagina_2027",
    [_Resposta("", status=404), _Resposta(PAGINA_SEM_ARQUIVOS)],
    ids=["404", "sem_arquivos"],
)
def test_em_janeiro_usa_a_pagina_do_ano_anterior(pagina_2027):
    sessao = _Sessao({2026: _Resposta(PAGINA_2026), 2027: pagina_2027})
    meses = available_months(
        senatran_constants.LAYOUTS.value["municipio_cor"],
        start_after=datetime.date(2026, 10, 1),
        today=datetime.date(2027, 1, 10),
        session=sessao,  # pyrefly: ignore [bad-argument-type]
    )
    assert meses == []


def test_extrator_de_tipo_encontra_outubro(monkeypatch, tmp_path):
    monkeypatch.setattr(
        utils.requests, "get", lambda url, headers=None: _Resposta(PAGINA_2026)
    )
    links = utils.extract_links_post_2012(10, 2026, tmp_path)

    assert sorted(link["type_of_file"].name for link in links) == [
        "Municipio",
        "UF",
    ]
    for link in links:
        assert link["file_extension"] == "xlsx"
        assert link["file_url"].startswith(f"https://www.gov.br{PASTA}/")
        assert link["file_url"].endswith(SUFIXO)


def test_extrator_de_tipo_falha_sem_nenhum_link_de_frota(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(
        utils.requests,
        "get",
        lambda url, headers=None: _Resposta(PAGINA_SEM_ARQUIVOS),
    )
    ano_anterior = datetime.date.today().year - 1
    with pytest.raises(ValueError, match="Nenhum link de arquivo de frota"):
        utils.extract_links_post_2012(10, ano_anterior, tmp_path)


@pytest.mark.parametrize(
    "pagina",
    [
        PAGINA_SEM_ARQUIVOS,
        # título sem data: antes estourava IndexError ao procurar o mês
        "<html><body><p><strong>Frota Nacional</strong></p></body></html>",
    ],
)
def test_extrator_de_tipo_pula_pagina_antiga_sem_links(
    monkeypatch, tmp_path, pagina
):
    # uma carga histórica não pode parar numa página antiga vazia
    monkeypatch.setattr(
        utils.requests,
        "get",
        lambda url, headers=None: _Resposta(pagina),
    )
    ano_antigo = datetime.date.today().year - 3
    assert utils.extract_links_post_2012(10, ano_antigo, tmp_path) == []
