"""Flows genéricos de materialização e metadado.

`update_temporal_coverage`: utilitário standalone, disparo manual.
`build_and_promote`: deployment único, compartilhado por todos os
datasets/tabelas que o disparam.
"""

from pipelines.utils.flow import flow
from pipelines.utils.materialize_prod.flows import transfer_files_to_prod_flow
from pipelines.utils.metadata.constants import BUILD_AND_PROMOTE_JOB_VARIABLES
from pipelines.utils.metadata.coverage import CoverageSpec
from pipelines.utils.metadata.tasks import (
    register_table_materialization_task,
)
from pipelines.utils.tasks import rename_flow_run_dataset_table, run_dbt
from pipelines.utils.utils import log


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


@flow(name="build_and_promote", log_prints=True)
def build_and_promote(
    dataset_id: str,
    table_id: str,
    env: str = "prod",
    bq_project: str = "basedosdados",
    prefect_mode: str = "prod",
    promote_to_prod: bool = True,
    partition_folders: list[str] | None = None,
    download_billing_project: str = "basedosdados",
    update_metadata: bool = False,
    flags: str | None = None,
) -> None:
    """Materializa, testa e promove uma tabela pra prod, registrando a
    materialização ao final.

    Args:
        dataset_id: ID do dataset no backend/BigQuery.
        table_id: ID da tabela no backend/BigQuery.
        env: backend de destino.
        bq_project: projeto BigQuery onde a tabela vive.
        prefect_mode: resolve o projeto de billing (`MODE_PROJECT`),
            repassado até `register_table_materialization_task`.
        promote_to_prod: se `True`, roda `transfer_files_to_prod_flow`
            (promoção real pra prod). Quem despacha este flow
            (`dispatch_build_and_promote`) já decide esse valor sozinho, a
            partir de onde ele mesmo está rodando — não é algo que o
            dataset configura.
        partition_folders: pastas de partição estilo Hive (ex.
            `ano=2026/mes=08`) atualizadas nesta execução — repassadas pra
            `transfer_files_to_prod_flow`, pra promover só a fatia nova,
            não o staging inteiro. `None` (default) pra tabela sem
            partição.
        download_billing_project: projeto cobrado pelo download
            requester-pays do staging de dev, dentro de
            `transfer_files_to_prod_flow`.
        update_metadata: só tem efeito quando `promote_to_prod` é
            `False` — nesse caso, `transfer_files_to_prod_flow` nunca
            roda, e é ele quem normalmente atualiza o metadado. `True`
            registra a materialização mesmo assim, direto a partir do que
            foi materializado em dev. Quando `promote_to_prod` é `True`, o
            metadado sempre atualiza (via `transfer_files_to_prod_flow`)
            e este parâmetro é ignorado. **Cuidado em invocação manual**:
            `register_table_materialization_task` lê a tabela em
            `bq_project` — se `bq_project`/`prefect_mode` não forem
            também passados como `"basedosdados-dev"`/`"dev"` (o dispatch
            automático nunca passa `update_metadata=True`, só invocação
            manual chega nessa combinação), o registro tenta ler de prod,
            onde a materialização em dev não existe.
        flags: argumentos extras pro `dbt run` de dev (ex.
            `"--full-refresh"`, pra reconstruir um modelo incremental do
            zero — necessário depois de uma mudança de schema/lógica que
            o `merge` incremental não reflete sozinho, ex. troca de chave
            única, coluna nova que precisa de backfill). Aberto (não só
            `full_refresh: bool`) pra cobrir qualquer flag de `dbt run`
            numa invocação manual, não só esse caso — ver
            `pipelines.utils.tasks.run_dbt` pro porquê de só valer pro
            `run`, nunca pro `test` (`dbt test` não aceita a maioria das
            flags de `run`, incluindo `--full-refresh`). Repassado também
            pra `transfer_files_to_prod_flow`, pra prod rodar com a mesma
            estratégia que acabou de rodar em dev — promover sem isso
            deixaria prod com o modelo incremental antigo, mesmo com dev
            já reconstruído do zero. `table-approve`
            (`.github/workflows/scripts/prefect_run_dbt.py`) sempre passa
            `"--full-refresh"` aqui — o dev→prod dele já copia a tabela
            inteira (`partition_folders=None`), então faz sentido o dbt
            também reconstruir do zero, não só a cópia de arquivo.
    """
    rename_flow_run_dataset_table(
        prefix="Build and Promote: ",
        dataset_id=dataset_id,
        table_id=table_id,
    )

    log(
        f"[build_and_promote] materializando {dataset_id}.{table_id} "
        f"(promote_to_prod={promote_to_prod}, flags={flags!r})"
    )

    run_dbt(
        dataset_id=dataset_id,
        table_id=table_id,
        dbt_command="run/test",
        target="dev",
        flags=flags,
    )

    if promote_to_prod:
        # coverage não é passada: `transfer_files_to_prod_flow` busca do
        # backend sozinha (`dataset_id`/`table_id` já bastam) — ver
        # `pipelines.utils.metadata.coverage`.
        transfer_files_to_prod_flow(
            dataset_id=dataset_id,
            table_id=table_id,
            folders=partition_folders,
            source_bucket="basedosdados-dev",
            download_billing_project=download_billing_project,
            materialize_after_dump=True,
            dbt_command="run/test",
            env=env,
            bq_project=bq_project,
            prefect_mode=prefect_mode,
            flags=flags,
        )
    elif update_metadata:
        register_table_materialization_task(
            dataset_id=dataset_id,
            table_id=table_id,
            env=env,
            bq_project=bq_project,
            prefect_mode=prefect_mode,
        )


build_and_promote.job_variables = BUILD_AND_PROMOTE_JOB_VARIABLES
