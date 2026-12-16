"""
Tasks compartilhadas pelos datasets que baixam microdados do FTP do PDET/MTE.
"""

from pathlib import Path

from prefect import task

from pipelines.utils.metadata.tasks import register_table_materialization_task
from pipelines.utils.tasks import run_dbt, upload_to_gcs


@task
def build_table_paths(
    table_id: str,
    parent_dir: str | Path,
) -> tuple[Path, Path]:
    """Cria os diretórios `input` e `output` da tabela.

    Args:
        table_id: ID da tabela.
        parent_dir: Diretório raiz do dataset.

    Returns:
        Tupla `(input_dir, output_dir)`.
    """
    parent_dir = Path(parent_dir)
    parent_dir.mkdir(parents=True, exist_ok=True)

    table_dir = parent_dir / table_id
    table_dir.mkdir(exist_ok=True)
    input_dir = table_dir / "input"
    output_dir = table_dir / "output"
    input_dir.mkdir(exist_ok=True)
    output_dir.mkdir(exist_ok=True)

    return input_dir, output_dir


def load_and_materialize(
    dataset_id: str,
    table_id: str,
    output_dir: Path,
    materialize_after_dump: bool,
    update_metadata: bool,
    target: str,
) -> None:
    """Sobe as partições para dev, roda o dbt e, se pedido, materializa em prod.

    Args:
        dataset_id: ID do dataset.
        table_id: ID da tabela.
        output_dir: Diretório com as partições geradas.
        materialize_after_dump: Se False, para após validar em dev.
        update_metadata: Se True, registra a materialização no backend.
        target: Target do dbt para a materialização em prod.
    """
    upload_to_gcs(
        data_path=output_dir,
        dataset_id=dataset_id,
        table_id=table_id,
        bucket_name="basedosdados-dev",
        dump_mode="append",
    )

    run_dbt(
        dataset_id=dataset_id,
        table_id=table_id,
        dbt_command="run/test",
        target="dev",
    )

    if not materialize_after_dump:
        return

    upload_to_gcs(
        data_path=output_dir,
        dataset_id=dataset_id,
        table_id=table_id,
        bucket_name="basedosdados",
        dump_mode="append",
    )

    run_dbt(
        dataset_id=dataset_id,
        table_id=table_id,
        dbt_command="run/test",
        target=target,
    )

    if update_metadata:
        register_table_materialization_task(
            dataset_id=dataset_id,
            table_id=table_id,
            env="prod",
            bq_project="basedosdados",
        )
