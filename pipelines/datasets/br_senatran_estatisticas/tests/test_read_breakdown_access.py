"""`read_breakdown` tem que ler o recorte que vem em banco Access dentro do pacote.

A restrição de mai/2018 e os eixos de jun a ago/2018 só existem como `.accdb`
dentro de `.rar`. O `mdb-export` devolve a tabela com uma coluna
`Identificação`, `Campo1` a `CampoN` e o cabeçalho real na primeira linha.
Os recortes de jun a dez/2013 vêm em `.mdb` ou `.accdb`, com o cabeçalho real
nos nomes das colunas; os de ano de fabricação de out a dez/2013 trazem também
a tabela `Layout F_ImportErrors`, em que o Access registrou as células que não
importou. Os testes trocam o `mdbtools` por respostas fixas, no formato que
ele devolve.
"""

import subprocess
from zipfile import ZipFile

import pytest

from pipelines.datasets.br_senatran_estatisticas import utils
from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)

LAYOUT = senatran_constants.LAYOUTS.value["municipio_restricao"]
CSV = (
    "Identificação,Campo1,Campo2,Campo3,Campo4\n"
    '1,"UF","MUNICIPIO","RESTRICAO","Qtde. Veiculos"\n'
    '2,"SANTA CATARINA","CATANDUVAS","Sem Restrição","7148.0"\n'
    '3,"SAO PAULO","CATANDUVA","Restrição Administrativa","7013.0"\n'
)


def _mdbtools(tabelas: str, csv: str = CSV):
    def run(comando, **kwargs):
        saida = tabelas if comando[0] == "mdb-tables" else csv
        return subprocess.CompletedProcess(comando, 0, stdout=saida, stderr="")

    return run


def test_le_a_tabela_do_access_sem_a_identificacao(tmp_path, monkeypatch):
    banco = tmp_path / "H_Frota_por_UF_Municipio_RESTRICAO_MAI_2018.accdb"
    banco.write_bytes(b"\x00")
    monkeypatch.setattr(utils.subprocess, "run", _mdbtools("Layout H\n"))

    frame = utils.read_breakdown(banco, LAYOUT)

    assert frame.columns == [
        "nome_uf",
        "nome_denatran",
        "restricao",
        "quantidade",
    ]
    assert frame.height == 3
    assert frame.row(1) == (
        "SANTA CATARINA",
        "CATANDUVAS",
        "Sem Restrição",
        "7148.0",
    )


def test_pacote_so_com_access_devolve_o_banco(tmp_path):
    pacote = tmp_path / "h_frota_restricao_mai_2018.zip"
    with ZipFile(pacote, "w") as zip_:
        zip_.writestr("H_Frota_RESTRICAO_MAI_2018.accdb", b"\x00")
        zip_.writestr("leia-me.txt", b"x")

    extraido = utils._spreadsheet_from_archive(pacote)

    assert extraido.name == "H_Frota_RESTRICAO_MAI_2018.accdb"


def test_planilha_tem_preferencia_sobre_access(tmp_path):
    pacote = tmp_path / "frota_restricao.zip"
    with ZipFile(pacote, "w") as zip_:
        zip_.writestr("a_banco.accdb", b"\x00")
        zip_.writestr("b_planilha.xlsx", b"PK\x03\x04")

    assert utils._spreadsheet_from_archive(pacote).name == "b_planilha.xlsx"


def test_banco_com_mais_de_uma_tabela_e_erro(tmp_path, monkeypatch):
    banco = tmp_path / "frota.accdb"
    banco.write_bytes(b"\x00")
    monkeypatch.setattr(
        utils.subprocess, "run", _mdbtools("Layout H\nOutra\n")
    )

    with pytest.raises(
        utils.UnsupportedArchiveError, match="esperava uma tabela"
    ):
        utils.read_breakdown(banco, LAYOUT)


def test_tabela_de_erros_de_importacao_e_ignorada(tmp_path, monkeypatch):
    banco = tmp_path / "Quantidade de Veiculos Por UF Municipio e Ano.mdb"
    banco.write_bytes(b"\x00")
    dados = "Quantidade de Veiculos Por UF Municipio e Ano de Fabr_Modelo"
    exportadas = []

    def run(comando, **kwargs):
        if comando[0] == "mdb-tables":
            saida = f"Layout F_ImportErrors\n{dados}\n"
        else:
            exportadas.append(comando[2])
            saida = (
                "UF,MUNICIPIO,ANO MODELO,ANO FABRICAÇAO,QT DE VEICULOS\n"
                '"ACRE","ACRELANDIA","2010","2009","31"\n'
            )
        return subprocess.CompletedProcess(comando, 0, stdout=saida, stderr="")

    monkeypatch.setattr(utils.subprocess, "run", run)

    frame = utils.read_breakdown(
        banco,
        senatran_constants.LAYOUTS.value["municipio_ano_fabricacao_modelo"],
    )

    assert exportadas == [dados]
    assert frame.row(0) == ("ACRE", "ACRELANDIA", "2010", "2009", "31")


def test_celula_vazia_vira_nulo(tmp_path, monkeypatch):
    banco = tmp_path / "Quantidade de Veiculos Por UF Municipio e Ano.mdb"
    banco.write_bytes(b"\x00")
    csv = (
        "UF,MUNICIPIO,ANO MODELO,ANO FABRICAÇAO,QT DE VEICULOS\n"
        '"ACRE","ACRELANDIA",,,"2"\n'
    )
    monkeypatch.setattr(utils.subprocess, "run", _mdbtools("Tabela\n", csv))

    frame = utils.read_breakdown(
        banco,
        senatran_constants.LAYOUTS.value["municipio_ano_fabricacao_modelo"],
    )

    assert frame.row(0) == ("ACRE", "ACRELANDIA", None, None, "2")


def test_sem_mdbtools_o_erro_diz_o_que_falta(tmp_path, monkeypatch):
    banco = tmp_path / "frota.accdb"
    banco.write_bytes(b"\x00")

    def sem_programa(comando, **kwargs):
        raise FileNotFoundError(2, "No such file or directory", comando[0])

    monkeypatch.setattr(utils.subprocess, "run", sem_programa)

    with pytest.raises(
        utils.UnsupportedArchiveError, match="mdbtools não está instalado"
    ):
        utils.read_breakdown(banco, LAYOUT)
