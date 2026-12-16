"""
Constantes do dataset br_me_trabalho_domestico (RAIS eSocial Doméstica).

As constantes de FTP e de chunk compartilhadas com a RAIS ficam em
`pipelines.utils.download_rais.constants`.
"""

from enum import Enum
from pathlib import Path


class constants(Enum):
    """Constantes do dataset br_me_trabalho_domestico."""

    # Diretório sem subpasta por ano: um `RAIS_DOM_PUB_<ano>.7z` por ano.
    REMOTE_DIR = "/pdet/microdados/TRABALHO_DOMESTICO"
    DATASET_DIR = Path("/tmp/br_me_trabalho_domestico")
    START_YEAR = 2015
    SEP = ";"

    # Cabeçalho original -> nome na Base dos Dados.
    RENAME = {
        "muntrab": "id_municipio",
        "cdsexo": "sexo",
        "cdracacor": "raca_cor",
        "cdgrauinstr": "grau_instrucao",
        "cdmotivodeslig": "motivo_desligamento",
        "qtdhrsem": "quantidade_horas_semanais",
        "tpjornada": "tipo_jornada",
        "cdcbo": "cbo_2002",
        "sexoemp": "sexo_empregador",
        "munemp": "id_municipio_empregador",
        "vlremdez": "valor_remuneracao_dezembro",
        "DtAdm": "data_admissao",
        "DtDes": "data_desligamento",
        "indvinculoativo3112": "indicador_vinculo_ativo_3112",
        "ano": "ano",
        "idadetrab": "idade",
        "idadeemp": "idade_empregador",
        "vlremmed": "valor_remuneracao_media",
    }

    VARS = [
        "ano",
        "id_municipio",
        "sexo",
        "raca_cor",
        "idade",
        "grau_instrucao",
        "cbo_2002",
        "quantidade_horas_semanais",
        "tipo_jornada",
        "data_admissao",
        "data_desligamento",
        "motivo_desligamento",
        "indicador_vinculo_ativo_3112",
        "valor_remuneracao_dezembro",
        "valor_remuneracao_media",
        "sexo_empregador",
        "idade_empregador",
        "id_municipio_empregador",
    ]

    MONETARY_VARS = [
        "valor_remuneracao_dezembro",
        "valor_remuneracao_media",
    ]
    DATE_VARS = ["data_admissao", "data_desligamento"]
