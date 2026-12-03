"""
DBT-related flow (Prefect 3).
"""

from __future__ import annotations

from typing import Any

from prefect import task

from pipelines.utils.flow import flow
from pipelines.utils.tasks import (
    run_dbt,
)


@task
def download_data_to_gcs_task(dataset_id: str, table_id: str) -> None:
    # Lazy import to avoid Prefect 0 collateral during deploy-time imports
    from pipelines.utils.tasks import download_data_to_gcs

    fn = getattr(download_data_to_gcs, "fn", download_data_to_gcs)
    fn(dataset_id=dataset_id, table_id=table_id)


@flow(
    name="BD template: Executa DBT model",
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
    download_csv_file: bool = True,
) -> None:
    dbt_done = run_dbt.submit(
        dataset_id=dataset_id,
        table_id=table_id,
        dbt_command=dbt_command,
        target=target,
        flags=flags,
        _vars=dbt_vars,
    )

    if download_csv_file and table_id is not None:
        # pyrefly: ignore [no-matching-overload]
        download_data_to_gcs_task.submit(
            dataset_id=dataset_id,
            table_id=table_id,
            wait_for=[dbt_done],
        ).result()
    else:
        dbt_done.result()


run_dbt_model_flow.deploy_schedules = []
