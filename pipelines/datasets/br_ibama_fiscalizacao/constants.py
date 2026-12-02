"""Constants for the br_ibama_fiscalizacao recurring pipeline (Prefect 3).

Ibama publishes its enforcement records on the open-data portal as full-history
files regenerated every day: the autos de infração (SIFISC, one CSV per year in a
zip), the termos de embargo (one CSV) and the SICAFI fine series that supplies
the debt status of each auto. Every run downloads all three and overwrites the
staging tables (``dump_mode="overwrite"``).

The cleaning transform lives in ``utils.py``; the one-shot onboarding scripts in
``models/br_ibama_fiscalizacao/code/`` import it from there.
"""

from enum import Enum


class constants(Enum):
    """Constants for the br_ibama_fiscalizacao pipeline.

    Lowercase class name follows the repo-wide convention for dataset constant
    enums.
    """

    DATASET_ID = "br_ibama_fiscalizacao"

    BLOB_BASE = "https://stibamadadosabertosprd.blob.core.windows.net/dados-abertos/dados"

    # Source file -> (path under BLOB_BASE, local name under input/). The zips
    # are extracted into a directory named after the local name's stem.
    # The CKAN record for the embargo file points at TERMOS/TERMO_EMBARGO/, which
    # 404s. The live path is TERMOS_DE_EMBARGO/TERMO_EMBARGO/.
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

    # Tables built from staging. `dicionario` is a dbt model derived from these
    # two, so it has no staging table and is never uploaded.
    DATA_TABLES = ["auto_infracao", "area_embargada"]

    # Every dbt model, in build order: the dictionary reads both fact models.
    ALL_TABLES = ["auto_infracao", "area_embargada", "dicionario"]
