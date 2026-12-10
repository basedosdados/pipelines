"""Tabela `uf`: INSE por UF e estrato, edições 2019, 2021 e 2023.

Cada linha é um estrato da UF (área x rede x localização), com totais
codificados como 0 (ver `dicionario`). Estratos sem alunos vêm com média 0 e
viram nulo (ver `utils.clean`).

Uso:
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.uf
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.uf --upload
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

TABLE_ID = "uf"

COLUNAS = [
    "ano",
    "sigla_uf",
    "area",
    "rede",
    "tipo_localizacao",
    "quantidade_alunos_inse",
    "inse",
    *PERCENTUAIS,
]
CHAVE = ["ano", "sigla_uf", "area", "rede", "tipo_localizacao"]

_RENAME = {
    "CO_UF": "id_uf",
    "TP_CAPITAL": "area",
    "TP_TIPO_REDE": "rede",
    "TP_LOCALIZACAO": "tipo_localizacao",
    "QTD_ALUNOS_INSE": "quantidade_alunos_inse",
    "MEDIA_INSE": "inse",
    **RENAME_PERCENTUAIS,
}

FONTES = {
    2019: Fonte(
        url=f"{URL_BASE}/2019/nivel_socioeconomico/INSE_2019_ESTADOS.xlsx",
        rename=_RENAME,
    ),
    2021: Fonte(
        url=f"{URL_BASE}/2021/nivel_socioeconomico/INSE_2021_estados.xlsx",
        rename=_RENAME,
    ),
    2023: Fonte(
        url=f"{URL_BASE}/2023/nivel_socioeconomico/INSE_2023_estados.xlsx",
        rename=_RENAME,
    ),
}


def main() -> None:
    build_table(TABLE_ID, FONTES, COLUNAS, CHAVE)
    if "--upload" in sys.argv:
        upload(TABLE_ID)


if __name__ == "__main__":
    main()
