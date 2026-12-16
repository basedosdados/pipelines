"""Flows genéricos de metadado.

`update_temporal_coverage`: utilitário standalone, disparo manual.
O `build_and_promote` fica em `pipelines/utils/build_and_promote/flows.py`.
"""

# Reexport de compatibilidade: deployments registrados antes da mudança de
# pasta têm entrypoint `pipelines/utils/metadata/flows.py:build_and_promote`
# e leem o código da branch em runtime. Sem isto, eles quebram entre o merge
# e o redeploy. `deploy_flows.py` não registra o flow a partir deste arquivo
# (só flows definidos no próprio arquivo). Remover depois que os
# deployments `build_and_promote` e `dev-build_and_promote` apontarem pro
# caminho novo.
from pipelines.utils.build_and_promote.flows import (  # noqa: F401
    build_and_promote,
)
from pipelines.utils.flow import flow
from pipelines.utils.metadata.coverage import CoverageSpec
from pipelines.utils.metadata.tasks import (
    register_table_materialization_task,
)


@flow(
    name="update_temporal_coverage",
    log_prints=True,
)
def update_temporal_coverage(
    dataset_id: str,
    table_id: str,
    coverage: CoverageSpec | None = None,
    env: str = "prod",
    bq_project: str = "basedosdados",
    prefect_mode: str = "prod",
) -> None:
    """Atualiza a cobertura temporal e demais metadados de materialização
    de uma tabela, delegando pra `register_table_materialization_task`.

    Args:
        dataset_id: ID do dataset no backend/BigQuery.
        table_id: ID da tabela no backend/BigQuery.
        coverage: `CoverageSpec` já validado, se disponível — útil pra
            disparo manual sobrescrevendo o que está no backend. Quando
            `None` (padrão), busca do próprio backend (`coverageSpec`,
            ver `pipelines.utils.metadata.coverage`).
        env: backend de destino.
        bq_project: projeto BigQuery onde a tabela vive.
        prefect_mode: resolve o projeto de billing (`MODE_PROJECT`).
    """
    register_table_materialization_task(
        dataset_id=dataset_id,
        table_id=table_id,
        coverage=coverage,
        env=env,
        bq_project=bq_project,
        prefect_mode=prefect_mode,
    )


update_temporal_coverage.deploy_schedules = []
