from pipelines.datasets.br_me_trabalho_domestico.tasks import (
    _run_trabalho_domestico,
)
from pipelines.utils.flow import flow


@flow(
    name="br_me_trabalho_domestico__microdados",
    log_prints=True,
)
def br_me_trabalho_domestico__microdados(
    dataset_id: str = "br_me_trabalho_domestico",
    table_id: str = "microdados",
    years: list[int] = [2025],  # noqa: B006
    materialize_after_dump: bool = False,
    update_metadata: bool = True,
    target: str = "prod",
) -> None:
    _run_trabalho_domestico(
        dataset_id=dataset_id,
        table_id=table_id,
        years=years,
        materialize_after_dump=materialize_after_dump,
        update_metadata=update_metadata,
        target=target,
    )


br_me_trabalho_domestico__microdados.deploy_schedules = []
