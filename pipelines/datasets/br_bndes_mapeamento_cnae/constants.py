"""
Constantes de br_bndes_mapeamento_cnae.

O contexto da fonte e as decisões de modelagem estão no README do conjunto.
"""

from enum import Enum

DATASET_ID = "br_bndes_mapeamento_cnae"

MAPEAMENTO_BNDES_CNAE_TABLE_ID = "mapeamento_bndes_cnae"


class constants(Enum):
    """Constantes de br_bndes_mapeamento_cnae."""

    RESOURCE_SHOW_URL = (
        "https://dadosabertos.bndes.gov.br/api/3/action/resource_show"
    )
    CKAN_RESOURCE_ID = "94ca01fe-7554-49a2-9200-e9625a304b88"

    PATH = "/tmp/br_bndes_mapeamento_cnae/"

    SEPARATOR = ";"
    ENCODING = "cp1252"

    RENAME = {
        "setor_cnae_classificacao_bndes": "setor_cnae",
        "subsetor_cnae_agrupado_classificacao_bndes": "subsetor_cnae_agrupado",
        "codigo_cnae_ibge": "codigo_cnae",
        "produto_bndes": "regra_produto",
    }

    REMAINDER_MARKER = "(restante)"

    CATEGORICAL_COLUMNS = [
        "regra_produto",
        "setor_cnae",
        "subsetor_cnae_agrupado",
        "setor_bndes",
        "subsetor_bndes",
    ]

    ACCENTS = {
        "eletrico": "elétrico",
        "eletronico": "eletrônico",
    }

    COLUMNS = [
        "cnae_2_secao",
        "cnae_2_divisao",
        "cnae_2_grupo",
        "cnae_2_classe",
        "cnae_2_subclasse",
        "regra_produto",
        "setor_cnae",
        "subsetor_cnae_agrupado",
        "setor_bndes",
        "subsetor_bndes",
    ]
