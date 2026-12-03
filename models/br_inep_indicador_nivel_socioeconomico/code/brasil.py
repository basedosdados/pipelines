"""Tabela `brasil`: INSE nacional por estrato, edições 2021 e 2023.

O Inep só publica o recorte Brasil a partir de 2021. Cada linha é um estrato
(área x rede x localização), com totais codificados como 0 (ver `dicionario`).

Uso:
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.brasil
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.brasil --upload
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

TABLE_ID = "brasil"

COLUNAS = [
    "ano",
    "area",
    "rede",
    "tipo_localizacao",
    "quantidade_alunos_inse",
    "inse",
    *PERCENTUAIS,
]
CHAVE = ["ano", "area", "rede", "tipo_localizacao"]

_RENAME = {
    "TP_CAPITAL": "area",
    "TP_TIPO_REDE": "rede",
    "TP_LOCALIZACAO": "tipo_localizacao",
    "QTD_ALUNOS_INSE": "quantidade_alunos_inse",
    "MEDIA_INSE": "inse",
    **RENAME_PERCENTUAIS,
}

FONTES = {
    # O nome do arquivo de 2021 tem dois sublinhados no próprio site do Inep.
    2021: Fonte(
        url=f"{URL_BASE}/2021/nivel_socioeconomico/INSE_2021__brasil.xlsx",
        rename=_RENAME,
    ),
    2023: Fonte(
        url=f"{URL_BASE}/2023/nivel_socioeconomico/INSE_2023_brasil.xlsx",
        rename=_RENAME,
    ),
}


def main() -> None:
    build_table(TABLE_ID, FONTES, COLUNAS, CHAVE)
    if "--upload" in sys.argv:
        upload(TABLE_ID)


if __name__ == "__main__":
    main()
