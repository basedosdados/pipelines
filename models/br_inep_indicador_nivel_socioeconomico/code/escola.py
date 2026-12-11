"""Tabela `escola`: INSE médio por escola, edições 2013, 2015, 2019, 2021 e 2023.

Todas as edições são relidas das planilhas do Inep. A de 2021 foi
republicada pelo Inep em 10/05/2023.

Notas por edição:
- 2013: planilha "2011-2013" do Inep. Escala do Inse e classificação em sete
  grupos de escolas (Muito Baixo a Muito Alto), não comparáveis com as edições
  seguintes.
- 2015: escala própria e seis grupos de escolas (Grupo 1 a Grupo 6). A coluna
  de área vem codificada 1 = Capital, 0 = Interior; recodificamos 0 -> 2 para
  seguir as demais edições (conferido contra 2019 pelo código da escola).
- 2019 em diante: escala do Saeb e classificação em oito níveis (Nível I a
  VIII), com o percentual de alunos em cada nível.

Uso:
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.escola
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.escola --upload
"""

import sys

from models.br_inep_indicador_nivel_socioeconomico.code.constants import (
    PERCENTUAIS,
    RENAME_PERCENTUAIS,
    URL_BASE,
)
from models.br_inep_indicador_nivel_socioeconomico.code.utils import (
    Fonte,
    build_table,
    upload,
)

TABLE_ID = "escola"

COLUNAS = [
    "ano",
    "sigla_uf",
    "id_municipio",
    "area",
    "rede",
    "id_escola",
    "tipo_localizacao",
    "quantidade_alunos_inse",
    "inse",
    *PERCENTUAIS,
    "classificacao",
]
CHAVE = ["ano", "id_escola"]

_RENAME_2015 = {
    "CO_ESCOLA": "id_escola",
    "CO_UF": "id_uf",
    "CO_MUNICIPIO": "id_municipio",
    "ID_AREA": "area",
    "TP_DEPENDENCIA": "rede",
    "TP_LOCALIZACAO": "tipo_localizacao",
    "QTD_ALUNOS_INSE": "quantidade_alunos_inse",
    "INSE_VALOR_ABSOLUTO": "inse",
    "INSE_CLASSIFICACAO": "classificacao",
}

_RENAME_2021 = {
    "CO_UF": "id_uf",
    "CO_MUNICIPIO": "id_municipio",
    "ID_ESCOLA": "id_escola",
    "TP_TIPO_REDE": "rede",
    "TP_LOCALIZACAO": "tipo_localizacao",
    "TP_CAPITAL": "area",
    "QTD_ALUNOS_INSE": "quantidade_alunos_inse",
    "MEDIA_INSE": "inse",
    "INSE_CLASSIFICACAO": "classificacao",
    **RENAME_PERCENTUAIS,
}

FONTES = {
    2013: Fonte(
        url=f"{URL_BASE}/2011_2013/nivel_socioeconomico/Indicador_INSE_por_Escola.zip",
        membro="Indicador_INSE_por_Escola.xlsx",
        rename={
            "COD_ESCOLA": "id_escola",
            "COD_ESTADO": "id_uf",
            "COD_MUNICIPIO": "id_municipio",
            "ID_AREA": "area",
            "ID_REDE": "rede",
            "ID_LOCALIZACAO": "tipo_localizacao",
            "QTD_ALUNOS_INSE": "quantidade_alunos_inse",
            "INSE - VALOR ABSOLUTO": "inse",
            "INSE - CLASSIFICAÇÃO": "classificacao",
        },
    ),
    2015: Fonte(
        url=f"{URL_BASE}/2015/nivel_socioeconomico/Indicador_Inse_2015.zip",
        membro="INSE_2015.xlsx",
        rename=_RENAME_2015,
        recode={"area": {"0": "2"}},
    ),
    2019: Fonte(
        url=f"{URL_BASE}/2019/nivel_socioeconomico/INSE_2019_ESCOLAS.xlsx",
        rename={**_RENAME_2015, **RENAME_PERCENTUAIS},
    ),
    2021: Fonte(
        url=f"{URL_BASE}/2021/nivel_socioeconomico/INSE_2021_escolas.xlsx",
        rename=_RENAME_2021,
    ),
    2023: Fonte(
        url=f"{URL_BASE}/2023/nivel_socioeconomico/INSE_2023_escolas.xlsx",
        rename=_RENAME_2021,
    ),
}


def main() -> None:
    build_table(TABLE_ID, FONTES, COLUNAS, CHAVE)
    if "--upload" in sys.argv:
        upload(TABLE_ID)


if __name__ == "__main__":
    main()
