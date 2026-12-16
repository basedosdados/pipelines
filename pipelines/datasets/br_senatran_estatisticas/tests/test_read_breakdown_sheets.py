"""`read_breakdown` empilha só as continuações e ignora as abas vazias.

Os arquivos de 2014 trazem `Plan2`, `Plan3` e `Plan4` vazias ao lado da aba de
dados; sem o filtro, todo mês de 2014 falhava na checagem de colunas.

O recorte que passa de 999.999 linhas continua numa segunda aba (potência de
2026: `Layout E` e `Continuação_Layout E`), que tem que ser empilhada. Na
potência de ago/2024, a primeira aba tem 999.998 linhas, e a continuação só é
reconhecida pelo nome. Já os arquivos de ago/2019 trazem o mês numa aba e outro
mês em outra, e a cor de nov/2019 traz o mesmo mês duas vezes: empilhadas,
dobravam o mês.
"""

import pandas as pd
import pytest

from pipelines.datasets.br_senatran_estatisticas.constants import (
    constants as senatran_constants,
)
from pipelines.datasets.br_senatran_estatisticas.utils import read_breakdown

LAYOUT = senatran_constants.LAYOUTS.value["municipio_cor"]


def _dados() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "UF": ["GOIAS", "GOIAS"],
            "Município": ["GOIANIA", "ANAPOLIS"],
            "Cor": ["BRANCA", "PRATA"],
            "Qtd": ["10", "20"],
        }
    )


def test_ignora_abas_vazias(tmp_path):
    path = tmp_path / "frota_cor.xlsx"
    with pd.ExcelWriter(path) as writer:
        _dados().to_excel(writer, sheet_name="Plan1", index=False)
        pd.DataFrame().to_excel(writer, sheet_name="Plan2", index=False)
        pd.DataFrame().to_excel(writer, sheet_name="Plan3", index=False)

    frame = read_breakdown(path, LAYOUT)

    assert frame.height == 2
    assert frame.columns == ["nome_uf", "nome_denatran", "cor", "quantidade"]


def test_aba_com_dado_e_colunas_de_menos_continua_erro(tmp_path):
    path = tmp_path / "frota_cor.xlsx"
    with pd.ExcelWriter(path) as writer:
        _dados().iloc[:, :2].to_excel(writer, sheet_name="Plan1", index=False)

    with pytest.raises(ValueError, match="esperava >= 4 colunas"):
        read_breakdown(path, LAYOUT)


def test_arquivo_so_com_abas_vazias_e_erro(tmp_path):
    path = tmp_path / "frota_cor.xlsx"
    with pd.ExcelWriter(path) as writer:
        pd.DataFrame().to_excel(writer, sheet_name="Plan1", index=False)

    with pytest.raises(ValueError, match="Nenhuma aba com dados"):
        read_breakdown(path, LAYOUT)


def test_aba_depois_de_aba_cheia_e_empilhada(tmp_path):
    path = tmp_path / "frota_potencia.xlsx"
    with pd.ExcelWriter(path) as writer:
        _dados().to_excel(writer, sheet_name="Layout E", index=False)
        _dados().to_excel(writer, sheet_name="Planilha2", index=False)

    frame = read_breakdown(path, LAYOUT, continuation_min_rows=2)

    assert frame.height == 4


@pytest.mark.parametrize(
    "sheet_name",
    ["Continuação Layout E", "Continuação_Layout E", "CONTINUACAO"],
)
def test_aba_chamada_continuacao_e_empilhada(tmp_path, sheet_name):
    path = tmp_path / "frota_potencia.xlsx"
    with pd.ExcelWriter(path) as writer:
        _dados().to_excel(writer, sheet_name="Layout E", index=False)
        _dados().to_excel(writer, sheet_name=sheet_name, index=False)

    frame = read_breakdown(path, LAYOUT)

    assert frame.height == 4


def test_aba_depois_de_aba_incompleta_e_ignorada(tmp_path, caplog):
    path = tmp_path / "frota_cor.xlsx"
    with pd.ExcelWriter(path) as writer:
        _dados().to_excel(writer, sheet_name="Planilha1", index=False)
        _dados().to_excel(writer, sheet_name="Plan1", index=False)
        _dados().iloc[:, :2].to_excel(writer, sheet_name="Plan2", index=False)

    with caplog.at_level("WARNING", logger="pipelines"):
        frame = read_breakdown(path, LAYOUT)

    assert frame.height == 2
    assert "[Plan1]: aba ignorada" in caplog.text
    assert "[Plan2]: aba ignorada" in caplog.text


def test_aba_depois_da_continuacao_incompleta_e_ignorada(tmp_path):
    path = tmp_path / "frota_potencia.xlsx"
    with pd.ExcelWriter(path) as writer:
        _dados().to_excel(writer, sheet_name="Layout E", index=False)
        _dados().iloc[:1].to_excel(
            writer, sheet_name="Continuação_Layout E", index=False
        )
        _dados().to_excel(writer, sheet_name="Copia", index=False)

    frame = read_breakdown(path, LAYOUT, continuation_min_rows=2)

    assert frame.height == 3
