"""
Constantes compartilhadas pelos conjuntos do BNDES.
"""

from enum import Enum


class constants(Enum):
    """Constantes compartilhadas pelos conjuntos do BNDES."""

    RESOURCE_SHOW_URL = (
        "https://dadosabertos.bndes.gov.br/api/3/action/resource_show"
    )

    SEPARATOR = ";"
    ENCODING = "cp1252"

    MAPEAMENTO_BNDES_CNAE_CKAN_RESOURCE_ID = (
        "94ca01fe-7554-49a2-9200-e9625a304b88"
    )

    MAPEAMENTO_BNDES_CNAE_RENAME = {
        "setor_cnae_classificacao_bndes": "setor_cnae",
        "subsetor_cnae_agrupado_classificacao_bndes": "subsetor_cnae_agrupado",
        "codigo_cnae_ibge": "codigo_cnae",
        "produto_bndes": "regra_produto",
    }

    MAPEAMENTO_BNDES_CNAE_REMAINDER_MARKER = "(restante)"

    MAPEAMENTO_BNDES_CNAE_CATEGORICAL_COLUMNS = [
        "regra_produto",
        "setor_cnae",
        "subsetor_cnae_agrupado",
        "setor_bndes",
        "subsetor_bndes",
    ]

    MAPEAMENTO_BNDES_CNAE_ACCENTS = {
        "eletrico": "elétrico",
        "eletronico": "eletrônico",
    }
