"""
Flow de limpeza de deployments órfãos no Prefect 3 — ver issue #2155.
"""

from __future__ import annotations

from prefect.schedules import Cron

from pipelines.utils.clean_orphaned_deployments.tasks import (
    clean_orphaned_deployments_task,
)
from pipelines.utils.flow import flow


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
    agendado a partir do deployment de prod, a comparação sempre usa o
    código de `main` (o que está deployado nesse deployment) — o risco
    residual (um PR aberto há mais de uma semana sem redeploy pode ter seu
    deployment de dev apagado) foi aceito como aceitável dada a baixa
    frequência.

    `clean_orphaned_deployments_task`
    (`pipelines.utils.clean_orphaned_deployments.tasks`) se recusa a fazer
    qualquer coisa destrutiva fora do deployment de prod (ver docstring de
    lá).
    """
    clean_orphaned_deployments_task()


clean_orphaned_deployments_flow.deploy_schedules = [
    Cron("0 6 * * 6", timezone="America/Sao_Paulo")
]
clean_orphaned_deployments_flow.deploy_tags = ["utils"]
