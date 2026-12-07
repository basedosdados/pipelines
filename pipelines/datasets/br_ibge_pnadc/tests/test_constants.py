"""Testes das constantes de leitura do arquivo de largura fixa da PNAD Contínua."""

from pipelines.datasets.br_ibge_pnadc.constants import constants


def test_columns_widths_match_columns_names() -> None:
    """Cada largura de `COLUMNS_WIDTHS` tem um nome em `COLUMNS_NAMES`."""
    assert len(constants.COLUMNS_WIDTHS.value) == len(
        constants.COLUMNS_NAMES.value
    )
