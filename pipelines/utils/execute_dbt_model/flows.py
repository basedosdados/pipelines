"""
Flow `run_dbt_model_flow` — Prefect 3.

Roda um modelo dbt (run e/ou test) com os dados que já estão no staging do
`target`. Não copia nada de dev pra prod: quem leva dados novos pra prod é o
`build_and_promote` (`pipelines/utils/build_and_promote/flows.py`), sempre
depois do `dbt run/test` em dev.

Uso típico: refletir em prod uma mudança de modelo (SQL, teste, descrição) já
mergeada na `main`. Com `target="prod"` e `run`, o `run_dbt` exporta o CSV de
download da tabela, e o flow registra a materialização no backend (cobertura,
`Update` da tabela e Row Access Policies, quando a tabela é BD Pro) logo depois
do `run` e antes do `test`, pra que o metadado acompanhe o datalake mesmo se o
teste, o dbt ou a exportação do CSV falhar.
"""

from __future__ import annotations

from typing import Any

from pipelines.utils.flow import flow
from pipelines.utils.metadata.tasks import (
    register_table_materialization_task,
)
from pipelines.utils.tasks import run_dbt


@flow(
    name="Executa modelo dbt",
    flow_run_name="DBT Model run/test: {dataset_id}.{table_id}",
    log_prints=True,
)
def run_dbt_model_flow(
    dataset_id: str,
    table_id: str | None = None,
    dbt_command: str = "run",
    flags: str | None = None,
    target: str = "dev",
    dbt_vars: dict[str, Any] | str | None = None,
) -> None:
    """Roda um modelo dbt e, em prod, atualiza o CSV e o metadado.

    Args:
        dataset_id: ID do dataset no BigQuery.
        table_id: ID da tabela. `None` roda todos os modelos do dataset; nesse
            caso não há exportação de CSV nem registro de metadado, que são
            por tabela.
        dbt_command: `run`, `test`, `run/test` ou `run and test`.
        flags: argumentos extras pro `dbt run` (ex. `--full-refresh`).
        target: `dev` ou `prod`. Em `prod`, o dbt lê o staging de
            `basedosdados-staging`.
        dbt_vars: variáveis do dbt (`--vars`), como dict ou JSON.
    """
    commands: list[str] = []
    if "run" in dbt_command:
        commands.append("run")
    if "test" in dbt_command:
        commands.append("test")
    if not commands:
        raise ValueError(f"dbt_command inválido: {dbt_command}")

    for command in commands:
        # Em prod, com `run` e `table_id`, o `run_dbt` também exporta o CSV
        # de download da tabela (`download_data_to_gcs`).
        try:
            run_dbt(
                dataset_id=dataset_id,
                table_id=table_id,
                dbt_command=command,
                target=target,
                flags=flags if command == "run" else None,
                _vars=dbt_vars,
            )
        finally:
            # O registro vem logo depois do `run`, antes do `test`, e roda
            # mesmo se o `run_dbt` falhar: numa falha da exportação do CSV, a
            # tabela de prod já mudou. A exceção continua subindo, e o flow
            # termina em `Failed` — ver `build_and_promote`.
            if command == "run" and target == "prod" and table_id is not None:
                register_table_materialization_task(
                    dataset_id=dataset_id,
                    table_id=table_id,
                    env="prod",
                    bq_project="basedosdados",
                    prefect_mode="prod",
                )


run_dbt_model_flow.deploy_schedules = []  # utilitário, disparo manual
