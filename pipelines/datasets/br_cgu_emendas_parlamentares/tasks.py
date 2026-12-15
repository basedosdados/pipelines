"""
Tasks for br_cgu_emendas_parlamentares.

`get_latest_update` lê a data de publicação do .zip no cabeçalho
`Last-Modified`, com um `HEAD`, e o check a compara com a última atualização
da tabela. `extract_load_data` baixa o .zip, que traz a base inteira, e gera o
`microdados.csv`.
"""

from pipelines.datasets.br_cgu_emendas_parlamentares.constants import (
    INPUT_DIR,
    OUTPUT_DIR,
)
from pipelines.datasets.br_cgu_emendas_parlamentares.utils import (
    build_microdados_csv,
    download_unzip_file,
    get_last_modified_time,
    get_staging_columns,
)
from pipelines.utils.stage_dispatch import ExtractAndLoad, SourceInspection


def get_latest_update() -> SourceInspection:
    """Descobre a data de publicação do arquivo da fonte.

    Returns:
        `SourceInspection` com a data lida por `get_last_modified_time` e
        `compare_against="table_update"`: a data de publicação é comparada
        com `Table.Update.latest`.
    """
    return SourceInspection(
        reference_date=get_last_modified_time(),
        compare_against="table_update",
    )


def extract_load_data(download_params: dict) -> ExtractAndLoad:
    """Baixa a fonte e gera o `microdados.csv`.

    Args:
        download_params: `{"reference_date": "<...>"}` — não usado: a fonte
            não é parametrizável por data, o download é sempre do mesmo
            endpoint único, e o CSV extraído já traz a base inteira.

    Returns:
        `ExtractAndLoad` com o diretório de `microdados.csv`.
    """
    download_unzip_file(INPUT_DIR)
    output_dir = build_microdados_csv(
        input_dir=INPUT_DIR,
        output_dir=OUTPUT_DIR,
        staging_columns=get_staging_columns(),
    )

    return ExtractAndLoad(
        data_path=str(output_dir),
        dump_mode="append",
    )
