"""Falhas da fonte na frota por tipo: página, arquivo e download."""

import datetime
from types import SimpleNamespace

import pytest
import requests

from pipelines.datasets.br_senatran_estatisticas import tasks, utils
from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)

URL = "https://www.gov.br/frota_por_uf_e_tipo_de_veiculo_outubro_2026.xlsx/@@download/file"


def _resposta(status: int) -> requests.Response:
    resposta = requests.Response()
    resposta.status_code = status
    resposta._content = b"<html></html>"
    return resposta


def _finge_hoje(monkeypatch, hoje: datetime.date) -> None:
    class _Data(datetime.date):
        @classmethod
        def today(cls):
            return cls(hoje.year, hoje.month, hoje.day)

    monkeypatch.setattr(utils, "datetime", SimpleNamespace(date=_Data))


@pytest.mark.parametrize("status", [403, 500])
@pytest.mark.parametrize("mes", [1, 2, 3])
def test_erro_http_na_pagina_do_ano_corrente_falha(
    monkeypatch, tmp_path, status, mes
):
    monkeypatch.setattr(
        utils.requests, "get", lambda url, headers=None: _resposta(status)
    )
    _finge_hoje(monkeypatch, datetime.date(2027, mes, 15))
    with pytest.raises(requests.HTTPError, match=str(status)):
        utils.extract_links_post_2012(mes, 2027, tmp_path)


@pytest.mark.parametrize("status", [200, 404])
@pytest.mark.parametrize("mes", [1, 2])
def test_pagina_nova_ausente_ou_vazia_passa_no_comeco_do_ano(
    monkeypatch, tmp_path, status, mes
):
    monkeypatch.setattr(
        utils.requests, "get", lambda url, headers=None: _resposta(status)
    )
    _finge_hoje(monkeypatch, datetime.date(2027, mes, 15))
    assert utils.extract_links_post_2012(mes, 2027, tmp_path) == []


def test_pagina_antiga_com_erro_http_e_pulada(monkeypatch, tmp_path):
    monkeypatch.setattr(
        utils.requests, "get", lambda url, headers=None: _resposta(500)
    )
    _finge_hoje(monkeypatch, datetime.date(2027, 3, 15))
    assert utils.extract_links_post_2012(1, 2024, tmp_path) == []


def test_sao_tres_novas_tentativas_de_30_segundos():
    assert senatran_constants.VERIFY_RETRY_WAITS.value == (30, 30, 30)


def test_arquivo_que_nao_responde_para_depois_das_tentativas(monkeypatch):
    chamadas = []
    esperas = []
    monkeypatch.setattr(
        utils, "verify_file", lambda url: chamadas.append(url) or False
    )
    monkeypatch.setattr(utils.time, "sleep", esperas.append)
    with pytest.raises(RuntimeError, match="em 4 tentativas"):
        utils.check_file_available(URL)
    assert len(chamadas) == 4
    assert esperas == [30, 30, 30]


def test_arquivo_que_volta_a_responder_segue(monkeypatch):
    respostas = iter([False, True])
    esperas = []
    monkeypatch.setattr(utils, "verify_file", lambda url: next(respostas))
    monkeypatch.setattr(utils.time, "sleep", esperas.append)
    utils.check_file_available(URL)
    assert esperas == [30]


UF = senatran_constants.UF_TIPO_BASIC_FILENAME.value
MUNICIPIO = senatran_constants.MUNIC_TIPO_BASIC_FILENAME.value


def _link(texto: str, url: str, tipo: utils.DenatranType) -> dict:
    return {
        "raw_file_name": texto,
        "file_url": url,
        "mes": 10,
        "ano": 2026,
        "file_extension": "xlsx",
        "type_of_file": tipo,
        "destination_dir": "pasta",
    }


LINK_UF = _link(
    "Frota por UF e Tipo de Veículo", "url-uf", utils.DenatranType.UF
)
LINK_MUNICIPIO = _link(
    "Frota por Município e Tipo",
    "url-municipio",
    utils.DenatranType.Municipio,
)


def _baixa(tmp_path, table_id: str, filetype: str) -> None:
    tasks.crawl_task.fn(
        source_max_date=datetime.datetime(2026, 10, 1),
        table_id=table_id,
        temp_dir=tmp_path,
        filetype=filetype,
    )


@pytest.mark.parametrize(
    ("table_id", "filetype", "esperado"),
    [
        ("uf_tipo", UF, "url-uf"),
        ("municipio_tipo", MUNICIPIO, "url-municipio"),
    ],
)
def test_baixa_so_o_arquivo_da_tabela(
    monkeypatch, tmp_path, table_id, filetype, esperado
):
    baixados = []
    monkeypatch.setattr(tasks, "log", lambda *args: None)
    monkeypatch.setattr(
        tasks,
        "extract_links_post_2012",
        lambda *args: [LINK_UF, LINK_MUNICIPIO],
    )
    monkeypatch.setattr(
        tasks,
        "call_downloader",
        lambda link: baixados.append(link["file_url"]),
    )
    _baixa(tmp_path, table_id, filetype)
    assert baixados == [esperado]


def test_pagina_que_falha_no_download_diz_que_foi_a_pagina(
    monkeypatch, tmp_path
):
    def _falha(*args):
        raise ValueError("sem links")

    monkeypatch.setattr(tasks, "log", lambda *args: None)
    monkeypatch.setattr(tasks, "extract_links_post_2012", _falha)
    with pytest.raises(
        RuntimeError, match=r"Falha ao ler a página de 2026.*sem links"
    ):
        _baixa(tmp_path, "uf_tipo", UF)


def test_download_que_falha_diz_qual_arquivo(monkeypatch, tmp_path):
    def _falha(link):
        raise RuntimeError("503")

    monkeypatch.setattr(tasks, "log", lambda *args: None)
    monkeypatch.setattr(
        tasks, "extract_links_post_2012", lambda *args: [LINK_UF]
    )
    monkeypatch.setattr(tasks, "call_downloader", _falha)
    with pytest.raises(RuntimeError, match="Falha ao baixar url-uf: 503"):
        _baixa(tmp_path, "uf_tipo", UF)


def test_mes_sem_o_arquivo_da_tabela_diz_a_tabela_e_o_mes(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(tasks, "log", lambda *args: None)
    monkeypatch.setattr(
        tasks, "extract_links_post_2012", lambda *args: [LINK_UF]
    )
    with pytest.raises(ValueError, match="municipio_tipo de 2026-10"):
        _baixa(tmp_path, "municipio_tipo", MUNICIPIO)


def _busca(tmp_path, table_id: str, filetype: str):
    return tasks.get_latest_date_task.fn(
        table_id=table_id,
        dataset_id="br_senatran_estatisticas",
        input_dir=tmp_path,
        filetype=filetype,
        backfill_start="2026-09",
    )


def _pagina_com_outubro(monkeypatch, links: list[dict]) -> None:
    monkeypatch.setattr(tasks, "log", lambda *args: None)
    monkeypatch.setattr(
        tasks,
        "extract_links_post_2012",
        lambda month, year, directory: (
            links if (year, month) == (2026, 10) else []
        ),
    )


def test_busca_falha_em_vez_de_repetir_o_mes(monkeypatch, tmp_path):
    chamadas = []
    _pagina_com_outubro(monkeypatch, [LINK_UF, LINK_MUNICIPIO])
    monkeypatch.setattr(
        utils, "verify_file", lambda url: chamadas.append(url) or False
    )
    monkeypatch.setattr(utils.time, "sleep", lambda segundos: None)
    with pytest.raises(RuntimeError, match="não respondeu com status 200"):
        _busca(tmp_path, "uf_tipo", UF)
    assert chamadas == ["url-uf"] * 4


@pytest.mark.parametrize(
    ("table_id", "filetype", "no_ar"),
    [
        ("uf_tipo", UF, "url-uf"),
        ("municipio_tipo", MUNICIPIO, "url-municipio"),
    ],
)
def test_busca_nao_depende_do_arquivo_da_outra_tabela(
    monkeypatch, tmp_path, table_id, filetype, no_ar
):
    _pagina_com_outubro(monkeypatch, [LINK_UF, LINK_MUNICIPIO])
    monkeypatch.setattr(utils, "verify_file", lambda url: url == no_ar)
    monkeypatch.setattr(utils.time, "sleep", lambda segundos: None)
    _, meses, _, _ = _busca(tmp_path, table_id, filetype)
    assert meses == ["2026-10"]


def test_busca_falha_no_mes_sem_o_arquivo_da_tabela(monkeypatch, tmp_path):
    _pagina_com_outubro(monkeypatch, [LINK_UF])
    with pytest.raises(ValueError, match="municipio_tipo de 2026-10"):
        _busca(tmp_path, "municipio_tipo", MUNICIPIO)
