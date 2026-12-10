"""
Flow de transferência do staging do bucket basedosdados-dev para basedosdados
(produção) — Prefect 3.

Só copia os arquivos e sincroniza a tabela de staging de prod. Quem
materializa (dbt) e registra a materialização é o `build_and_promote`
(`pipelines/utils/build_and_promote/flows.py`), que chama este flow como
subflow.
"""

from __future__ import annotations

from pipelines.utils.flow import flow
from pipelines.utils.materialize_prod.tasks import (
    copy_staging_to_prod,
    sync_prod_staging_table,
)
from pipelines.utils.tasks import rename_flow_run_dataset_table


@flow(
    name="BD Utils: Transfere arquivos do bucket basedosdados-dev para basedosdados",
    log_prints=True,
)
def transfer_files_to_prod_flow(
    dataset_id: str = "br_cgu_beneficios_cidadao",
    table_id: str = "novo_bolsa_familia",
    folders: list[str] | None = None,
    source_bucket: str = "basedosdados-dev",
    download_billing_project: str = "basedosdados",
) -> None:
    """Copia o staging de dev pro staging de prod (cópia server-side, sem
    baixar/subir pelo worker) e sincroniza a tabela de staging de prod.

    Não roda dbt nem registra metadado: isso fica no `build_and_promote`,
    que chama este flow como subflow depois do `dbt run/test` em dev.

    Args:
        dataset_id: ID do dataset no backend/BigQuery.
        table_id: ID da tabela no backend/BigQuery.
        folders: pastas de partição estilo Hive a promover (ex.
            `["ano=2026/mes=09"]`). `None` promove a tabela inteira —
            inclui backup do staging de prod atual e recriação completa da
            definição da tabela, igual ao comportamento atual do
            `table-approve` (que nunca usa `folders` parcial). Com
            `folders`, só os blobs indicados são copiados e só colunas
            novas são sincronizadas ao schema.
        source_bucket: bucket de origem (requester-pays).
        download_billing_project: projeto cobrado pelo acesso
            requester-pays ao `source_bucket`.
    """
    rename_flow_run_dataset_table(
        prefix="Transferência Prod: ",
        dataset_id=dataset_id,
        table_id=table_id,
    )

    sample_path = copy_staging_to_prod(
        dataset_id=dataset_id,
        table_id=table_id,
        folders=folders,
        source_bucket=source_bucket,
        billing_project=download_billing_project,
    )

    # Sem folders: promoção completa (backup + recriação da tabela, igual
    # ao table-approve atual). Com folders: promoção parcial (só sincroniza
    # colunas novas ao schema existente).
    sync_prod_staging_table(
        dataset_id=dataset_id,
        table_id=table_id,
        sample_path=sample_path,
        bucket_name="basedosdados",
        recreate=folders is None,
    )


transfer_files_to_prod_flow.deploy_schedules = []  # utilitário, disparo manual
