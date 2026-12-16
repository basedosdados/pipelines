"""Flow `build_and_promote` — Prefect 3.

Deployment único, compartilhado por todos os datasets/tabelas que o
disparam (via `dispatch_build_and_promote`, em
`pipelines/utils/stage_dispatch.py`): materializa e testa em dev e, se
permitido, promove pra prod: copia o staging pra prod
(`copy_staging_to_prod` + `sync_prod_staging_table`, em `tasks.py`), roda o
dbt em prod e registra a materialização.

É o único caminho que leva dados do staging de dev pra prod, e só depois do
`dbt run/test` em dev. Pra rodar de novo um modelo com os dados que já estão
em prod, use `run_dbt_model_flow` (`pipelines/utils/execute_dbt_model/`).
"""

from pipelines.utils.build_and_promote.tasks import (
    copy_staging_to_prod,
    sync_prod_staging_table,
)
from pipelines.utils.flow import flow
from pipelines.utils.metadata.constants import BUILD_AND_PROMOTE_JOB_VARIABLES
from pipelines.utils.metadata.tasks import (
    register_table_materialization_task,
)
from pipelines.utils.tasks import rename_flow_run_dataset_table, run_dbt
from pipelines.utils.utils import log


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
        promote_to_prod: se `True`, promove pra prod: copia o staging
            (`copy_staging_to_prod`), roda `dbt run` em prod, registra a
            materialização e roda `dbt test` em prod. Quem despacha este flow
            (`dispatch_build_and_promote`) já decide esse valor sozinho, a
            partir de onde ele mesmo está rodando — não é algo que o
            dataset configura.
        partition_folders: pastas de partição estilo Hive (ex.
            `ano=2026/mes=08`) atualizadas nesta execução — repassadas pra
            `copy_staging_to_prod`, pra copiar só a fatia nova,
            não o staging inteiro. `None` (default) pra tabela sem
            partição.
        download_billing_project: projeto cobrado pelo download
            requester-pays do staging de dev, dentro de
            `copy_staging_to_prod`.
        update_metadata: só tem efeito quando `promote_to_prod` é
            `False` — nesse caso não há promoção, e é ela que normalmente
            registra a materialização. `True` registra mesmo assim, direto
            a partir do que foi materializado em dev. Quando
            `promote_to_prod` é `True`, o metadado sempre atualiza e este
            parâmetro é ignorado. **Cuidado em invocação manual**:
            `register_table_materialization_task` lê a tabela em
            `bq_project` — se `bq_project`/`prefect_mode` não forem
            também passados como `"basedosdados-dev"`/`"dev"` (o dispatch
            automático nunca passa `update_metadata=True`, só invocação
            manual chega nessa combinação), o registro tenta ler de prod,
            onde a materialização em dev não existe.
        flags: argumentos extras pro `dbt run` (ex. `"--full-refresh"`) —
            só vale pro `run`, nunca pro `test` (ver `run_dbt`). Vale
            também pro `dbt run` de prod, pra prod seguir a mesma
            estratégia de dev.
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
        sample_path = copy_staging_to_prod(
            dataset_id=dataset_id,
            table_id=table_id,
            folders=partition_folders,
            source_bucket="basedosdados-dev",
            billing_project=download_billing_project,
        )
        # Sem partition_folders: promoção completa (backup + recriação da
        # tabela de staging de prod). Com partition_folders: promoção parcial
        # (só sincroniza colunas novas ao schema existente).
        sync_prod_staging_table(
            dataset_id=dataset_id,
            table_id=table_id,
            sample_path=sample_path,
            bucket_name="basedosdados",
            recreate=partition_folders is None,
        )

        # Chamadas diretas (síncronas e bloqueantes): garantem a ordem
        # cópia → dbt run → registro → dbt test e propagam falhas para o
        # flow run. Usar .submit() aqui faria o flow retornar antes das
        # tasks terminarem e o task runner cancelaria as pendentes.
        #
        # O registro vem logo depois do `run`, antes do `test`: depois do
        # `run`, a tabela de prod já mudou, e o metadado (cobertura, Update,
        # regras do BD Pro) precisa acompanhar o datalake mesmo se o teste
        # falhar.
        #
        # O `finally` cobre a falha do próprio `run_dbt`: ele também exporta
        # o CSV de download, e uma falha nessa exportação acontece com a
        # tabela já recriada, sem as regras do BD Pro. Se foi o dbt que
        # falhou, o registro lê o estado real da tabela no BigQuery e só
        # regrava o que já valia. A exceção do `run_dbt` continua subindo:
        # o flow termina em `Failed`, e o backend avisa e pausa a pipeline.
        try:
            run_dbt(
                dataset_id=dataset_id,
                table_id=table_id,
                dbt_command="run",
                target="prod",
                flags=flags,
            )
        finally:
            # coverage não é passada: a task busca do backend sozinha
            # (`dataset_id`/`table_id` já bastam) — ver
            # `pipelines.utils.metadata.coverage`.
            register_table_materialization_task(
                dataset_id=dataset_id,
                table_id=table_id,
                env=env,
                bq_project=bq_project,
                prefect_mode=prefect_mode,
            )
        run_dbt(
            dataset_id=dataset_id,
            table_id=table_id,
            dbt_command="test",
            target="prod",
        )
    elif update_metadata:
        register_table_materialization_task(
            dataset_id=dataset_id,
            table_id=table_id,
            env=env,
            bq_project=bq_project,
            prefect_mode=prefect_mode,
        )


# Em dev, a cadeia de dispatch inline (stage_dispatch.py) busca sempre
# `build_and_promote/dev-build_and_promote` — esse deployment precisa
# existir no pool basedosdados-dev. A CI só deploya os arquivos alterados
# em cada PR, nunca este arquivo sozinho; mantenha-o registrado rodando
# `deploy_flows.py --files pipelines/utils/build_and_promote/flows.py` sempre
# que `build_and_promote` mudar.
build_and_promote.job_variables = BUILD_AND_PROMOTE_JOB_VARIABLES
