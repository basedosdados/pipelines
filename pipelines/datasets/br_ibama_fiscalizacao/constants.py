"""
Constant values for br_ibama_fiscalizacao.
"""

from pathlib import Path

DATASET_ID = "br_ibama_fiscalizacao"
AUTO_INFRACAO_TABLE_ID = "auto_infracao"
AREA_EMBARGADA_TABLE_ID = "area_embargada"

# tabelas com pipeline; o dicionario é derivado delas no dbt
DATA_TABLES = [AUTO_INFRACAO_TABLE_ID, AREA_EMBARGADA_TABLE_ID]

BLOB_BASE = (
    "https://stibamadadosabertosprd.blob.core.windows.net/dados-abertos/dados"
)

# arquivo da fonte -> (caminho no blob, nome local); zips são extraídos numa
# pasta com o nome do arquivo. o CKAN aponta o termo de embargo para
# TERMOS/TERMO_EMBARGO/, que dá 404
SOURCE_FILES = {
    "auto_infracao": (
        "SIFISC/auto_infracao/auto_infracao/auto_infracao_csv.zip",
        "ai.zip",
    ),
    "termo_de_embargo": (
        "TERMOS_DE_EMBARGO/TERMO_EMBARGO/termo_de_embargo.csv",
        "termo_de_embargo.csv",
    ),
    "multas_bens_tutelados": (
        "MULTAS_AMBIENTAIS_DISTRIBUIDAS_POR_BENS_TUTELADOS"
        "/multas_ambientais_distribuidas_por_bens_tutelados_csv.zip",
        "mt.zip",
    ),
}

# arquivos lidos por tabela
TABLE_SOURCES = {
    AUTO_INFRACAO_TABLE_ID: ["auto_infracao", "multas_bens_tutelados"],
    AREA_EMBARGADA_TABLE_ID: ["termo_de_embargo"],
}

# pastas locais do extract_and_load
PATH_INPUT = Path("/tmp/br_ibama_fiscalizacao/input")
PATH_OUTPUT = Path("/tmp/br_ibama_fiscalizacao/output")
