from pathlib import Path

DATASET_ID = "br_cgu_emendas_parlamentares"

MICRODADOS_TABLE_ID = "microdados"

URL = "https://portaldatransparencia.gov.br/download-de-dados/emendas-parlamentares/UNICO"

# Diretórios de trabalho do pod
INPUT_DIR = Path("/tmp/input/")
OUTPUT_DIR = Path("/tmp/output/")

# Arquivos: o .zip baixado, o CSV que ele traz e o CSV que vai para a staging
SOURCE_ZIP = "emendas_parlamentares.zip"
SOURCE_CSV = "EmendasParlamentares.csv"
OUTPUT_CSV = "microdados.csv"

# Projeto da staging lida pelo `upload_to_gcs` (o upload sempre vai para dev)
STAGING_PROJECT = "basedosdados-dev"
# Projeto da tabela de prod usada para detectar dado novo
PROD_PROJECT = "basedosdados"

VALUES_FLOAT = [
    "Valor Empenhado",
    "Valor Liquidado",
    "Valor Pago",
    "Valor Restos A Pagar Inscritos",
    "Valor Restos A Pagar Cancelados",
    "Valor Restos A Pagar Pagos",
]

QUERY = """SELECT
    (SELECT count(*) as total FROM `basedosdados.br_cgu_emendas_parlamentares.microdados`) AS total,
    (SELECT TIMESTAMP_MILLIS(creation_time) as last_modified_time
    FROM `basedosdados.br_cgu_emendas_parlamentares.__TABLES_SUMMARY__`
    WHERE table_id = 'microdados') AS last_modified_time;
    """
