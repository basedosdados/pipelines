"""Tabela `municipio`: INSE por município e estrato, edições 2019, 2021 e 2023.

Cada linha é um estrato do município (rede x localização). O Inep só calcula o
Inse para estratos com pelo menos 10 alunos e 50% de participação.

Notas:
- As planilhas de 2021 e 2023 trazem `TP_CAPITAL`, que não entra na tabela: é
  um atributo do município (constante para cada `CO_MUNICIPIO`), não um
  estrato, e não está na arquitetura.
- 2021 foi republicada pelo Inep em 10/05/2023. Os estratos sem alunos vêm com
  média 0, que viramos nulo (ver `utils.clean`).
- A planilha de 2023 repete 54.165 linhas por inteiro; as cópias são
  descartadas.

Uso:
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.municipio
    uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.municipio --upload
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

TABLE_ID = "municipio"

COLUNAS = [
    "ano",
    "sigla_uf",
    "id_municipio",
    "rede",
    "tipo_localizacao",
    "quantidade_alunos_inse",
    "inse",
    *PERCENTUAIS,
]
CHAVE = ["ano", "id_municipio", "rede", "tipo_localizacao"]

_RENAME = {
    "CO_UF": "id_uf",
    "CO_MUNICIPIO": "id_municipio",
    "TP_TIPO_REDE": "rede",
    "TP_LOCALIZACAO": "tipo_localizacao",
    "QTD_ALUNOS_INSE": "quantidade_alunos_inse",
    "MEDIA_INSE": "inse",
    **RENAME_PERCENTUAIS,
}

FONTES = {
    2019: Fonte(
        url=f"{URL_BASE}/2019/nivel_socioeconomico/INSE_2019_MUNICIPIOS.xlsx",
        rename=_RENAME,
    ),
    2021: Fonte(
        url=f"{URL_BASE}/2021/nivel_socioeconomico/INSE_2021_municipios.xlsx",
        rename=_RENAME,
    ),
    2023: Fonte(
        url=f"{URL_BASE}/2023/nivel_socioeconomico/INSE_2023_municipios.xlsx",
        rename=_RENAME,
    ),
}


def main() -> None:
    build_table(TABLE_ID, FONTES, COLUNAS, CHAVE)
    if "--upload" in sys.argv:
        upload(TABLE_ID)


if __name__ == "__main__":
    main()
