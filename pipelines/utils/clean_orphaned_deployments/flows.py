"""
Flow de limpeza de deployments órfãos no Prefect 3 — ver issue #2155.
"""

from __future__ import annotations

from prefect import task
from prefect.schedules import Cron

from pipelines.utils.clean_orphaned_deployments.tasks import (
    clean_orphaned_deployments,
)
from pipelines.utils.flow import flow


@task(name="Limpa deployments órfãos de um pool", log_prints=True)
def clean_pool_task(pool_name: str) -> None:
    clean_orphaned_deployments(pool_name)


@flow(
    name="BD Utils: Limpa deployments órfãos no Prefect",
    log_prints=True,
)
def clean_orphaned_deployments_flow() -> None:
    """Detecta e deleta deployments órfãos em `basedosdados`/`basedosdados-dev`.

    Roda semanalmente (ver `deploy_schedules` abaixo) em vez de a cada
    deploy — rodar a cada PR em `basedosdados-dev` deletaria o deployment
    de outro PR ainda em revisão, já que o checkout de cada CI run só
    enxerga o próprio branch, não o repositório inteiro. Rodando como flow
    agendado, a comparação sempre usa o código de `main` (o que está
    deployado neste próprio flow), nunca o de um branch de PR — o risco
    residual (um PR aberto há mais de uma semana sem redeploy pode ter seu
    deployment de dev apagado) foi aceito como aceitável dada a baixa
    frequência.

    As duas pools rodam em paralelo (`.submit()`) e uma falha em uma não
    impede a tentativa na outra — só faz o flow terminar como `Failed`.
    """
    prod = clean_pool_task.submit(pool_name="basedosdados")
    dev = clean_pool_task.submit(pool_name="basedosdados-dev")
    prod.result()
    dev.result()


clean_orphaned_deployments_flow.deploy_schedules = [
    Cron("0 6 * * 6", timezone="America/Sao_Paulo")
]
