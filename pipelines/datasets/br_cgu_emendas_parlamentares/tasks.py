"""
Tasks for br_cgu_emendas_parlamentares.

A fonte (Portal da Transparência) não expõe nenhuma data de última
atualização — o único sinal real de dado novo é comparar o número de linhas
do CSV baixado com o da tabela `microdados` já materializada em prod. Por
isso `get_latest_update` precisa baixar o .zip inteiro só pra descobrir se
há novidade (a variante "check_and_download" que trataria esse caso à parte
foi cancelada — decisão: todo dataset usa check_update -> extract_and_load,
mesmo quando o check precisa baixar dado pra descobrir a data).
`extract_load_data` baixa a fonte de novo, de forma independente — custo
duplicado aceito.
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
    """Descobre se há dado novo baixando a fonte inteira (ver banner do módulo).

    Returns:
        `SourceInspection` com a data resolvida por `get_last_modified_time`.
        `compare_against="table_update"`: o sinal não é uma competência (a
        fonte não tem coluna de data), e sim um timestamp de quando a
        mudança foi detectada — compatível com `Table.Update.latest`, não
        com `Coverage.DateTimeRange` (que é `ano_emenda`, granularidade
        anual).
    """
    reference_date = get_last_modified_time(INPUT_DIR)
    return SourceInspection(
        reference_date=reference_date,
        compare_against="table_update",
    )


def extract_load_data(download_params: dict) -> ExtractAndLoad:
    """Baixa a fonte de novo (independente do check) e gera o `microdados.csv`.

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
