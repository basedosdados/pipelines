from pathlib import Path

DATASET_ID = "br_cgu_emendas_parlamentares"

MICRODADOS_TABLE_ID = "microdados"

URL = "https://portaldatransparencia.gov.br/download-de-dados/emendas-parlamentares/UNICO"

# Diretórios de trabalho do pod
INPUT_DIR = Path("/tmp/input/")
OUTPUT_DIR = Path("/tmp/output/")

# CSV que vem dentro do .zip da fonte
SOURCE_CSV = "EmendasParlamentares.csv"

VALUES_FLOAT = [
    "Valor Empenhado",
    "Valor Liquidado",
    "Valor Pago",
    "Valor Restos A Pagar Inscritos",
    "Valor Restos A Pagar Cancelados",
    "Valor Restos A Pagar Pagos",
]
