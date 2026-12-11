"""`download` tem que recusar uma resposta que não é planilha nem pacote, e esperar antes de tentar de novo.

Em dez/2026 o gov.br devolveu, com status 200, um corpo que o pandas não
reconheceu como Excel, e o backfill inteiro caiu num mês que lia normalmente
uma hora antes.
"""

import pytest

from pipelines.datasets.br_senatran_estatisticas import utils
from pipelines.datasets.br_senatran_estatisticas.utils import download

URL = "https://www.gov.br/x/frota_cor_jan_2019.xlsx"
SEM_ESPERA = (0, 0, 0)
HTML = b"<!DOCTYPE html><html><body>erro</body></html>"


class _Resposta:
    def __init__(self, corpo: bytes):
        self.content = corpo
        self.headers: dict[str, str] = {}

    def raise_for_status(self) -> None:
        pass


class _Sessao:
    def __init__(self, respostas: list[_Resposta]):
        self.respostas = respostas
        self.chamadas = 0

    def get(self, url, headers=None, timeout=None):
        resposta = self.respostas[min(self.chamadas, len(self.respostas) - 1)]
        self.chamadas += 1
        return resposta


@pytest.mark.parametrize(
    "corpo",
    [
        b"PK\x03\x04resto",
        b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1resto",
        b"Rar!\x1a\x07\x00resto",
    ],
    ids=["xlsx_ou_zip", "xls", "rar"],
)
def test_aceita_planilha_e_pacote(tmp_path, corpo):
    sessao = _Sessao([_Resposta(corpo)])
    assert (
        download(
            URL, tmp_path, session=sessao, retry_waits=SEM_ESPERA
        ).read_bytes()
        == corpo
    )


def test_tenta_de_novo_quando_a_resposta_nao_e_planilha(tmp_path):
    sessao = _Sessao([_Resposta(HTML), _Resposta(b"PK\x03\x04resto")])
    assert download(
        URL, tmp_path, session=sessao, retry_waits=SEM_ESPERA
    ).read_bytes() == (b"PK\x03\x04resto")
    assert sessao.chamadas == 2


@pytest.mark.parametrize("corpo", [HTML, b""], ids=["html", "vazio"])
def test_falha_se_nunca_vem_planilha(tmp_path, corpo):
    sessao = _Sessao([_Resposta(corpo)])
    with pytest.raises(RuntimeError, match="não é planilha nem pacote"):
        download(URL, tmp_path, session=sessao, retry_waits=SEM_ESPERA)
    assert sessao.chamadas == 4


def test_espera_30_60_e_120_segundos_entre_as_tentativas(
    tmp_path, monkeypatch
):
    esperas: list[float] = []
    monkeypatch.setattr(utils.time, "sleep", esperas.append)
    sessao = _Sessao([_Resposta(HTML)])
    with pytest.raises(RuntimeError):
        download(URL, tmp_path, session=sessao)
    assert esperas == [30, 60, 120]
    assert sessao.chamadas == 4
