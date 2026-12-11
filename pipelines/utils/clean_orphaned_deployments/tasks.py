"""
Detecta e deleta deployments órfãos no Prefect 3.

Um deployment fica órfão quando o dataset/flow correspondente é
renomeado/removido no código: o registro antigo continua no Prefect,
agendado, apontando pra código que não existe mais, e falha toda vez que
roda (issue #2155).

Define "esperado" a partir do código atual (repo inteiro) — é o que
`expected_deployment_pairs()` varre. Compara contra os deployments reais no
Prefect (tag `automated-deploy`, no pool informado) e deleta os que
sobrarem — a menos que a varredura do código tenha tido alguma falha de
import fora da allowlist conhecida, caso em que aborta a deleção por
segurança (ver `collect_orphaned_deployments()`).
"""

import sys
from dataclasses import dataclass
from uuid import UUID

from prefect import task
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import (
    DeploymentFilter,
    DeploymentFilterTags,
    WorkPoolFilter,
    WorkPoolFilterName,
)
from prefect.runtime import flow_run

from pipelines.utils.flow_discovery import (
    all_python_files,
    load_flows_from_file,
)
from pipelines.utils.metadata.client import MetadataClient

# Falhas de import esperadas (template do cookiecutter, módulo preso em
# API do Prefect 0.x) -- testes já são excluídos em all_python_files().
# Qualquer falha fora daqui aborta a deleção (ver collect_orphaned_deployments()).
_EXPECTED_IMPORT_FAILURES = frozenset(
    {
        "pipelines/datasets/test_pipeline/tasks.py",
        "pipelines/utils/metadata/utils_async.py",
        "pipelines/{{cookiecutter.pipeline_name}}/flows.py",
    }
)


@dataclass(frozen=True)
class OrphanedDeployment:
    """Um deployment no Prefect sem flow correspondente no código atual."""

    name: str
    id: UUID


def expected_deployment_pairs(
    is_dev: bool,
) -> tuple[set[tuple[str, str]], set[str]]:
    """Pares (entrypoint, nome de deployment) que o código atual deveria gerar.

    Usado por `detect_orphaned_deployments()` pra comparar com o que existe
    de fato no Prefect. Compara por `(entrypoint, nome)`, não só por nome:
    dois datasets diferentes podem definir uma função com o mesmo nome (ex.
    `check_update` em `br_bcb_taxa_selic` e `br_ibge_pnadc`) — como o nome do
    deployment vem do nome da variável Python (`deploy_flow()`, em
    `deploy_flows.py`), os dois gerariam o mesmo nome de deployment, e
    comparar só por nome faria o órfão de um "se esconder atrás" do outro.
    `entrypoint` (`<file_path>:<nome_da_função>`) é único por construção.

    Args:
        is_dev: Se `True`, cada nome de deployment ganha o prefixo `dev-`
            (mesma regra de `deploy_flow()` em `deploy_flows.py`).

    Returns:
        Tupla `(pares esperados, arquivos com falha de import fora de
        `_EXPECTED_IMPORT_FAILURES`)` — o segundo item é o sinal que
        `collect_orphaned_deployments()` usa pra saber se pode confiar
        nesta varredura.
    """
    pairs: set[tuple[str, str]] = set()
    import_failures: set[str] = set()
    for file_path in all_python_files():
        for flow_name in load_flows_from_file(
            file_path, import_failures=import_failures
        ):
            deployment_name = f"dev-{flow_name}" if is_dev else flow_name
            pairs.add((f"{file_path}:{flow_name}", deployment_name))
    unexpected_failures = import_failures - _EXPECTED_IMPORT_FAILURES
    return pairs, unexpected_failures


def detect_orphaned_deployments(
    pool_name: str,
) -> tuple[list[OrphanedDeployment], set[str], set[tuple[str, str]]]:
    """Deployments no Prefect sem flow correspondente no código atual.

    Args:
        pool_name: Work Pool a inspecionar (`basedosdados` ou
            `basedosdados-dev`).

    Returns:
        Tupla `(órfãos, arquivos com falha de import inesperada, pares
        esperados)` — o terceiro item é repassado a
        `confirm_still_orphaned()`, que o usa pra conferir de novo, logo
        antes da deleção, que o deployment ainda está órfão.

    Raises:
        Exception: se a consulta ao Prefect falhar — propaga em vez de
            devolver um resultado "vazio", que seria indistinguível de
            "rodou certinho, nenhum órfão encontrado" (deixa a run do flow
            falhar e ser visível normalmente, em vez de mascarar o erro).
    """
    is_dev = "dev" in pool_name
    # API rejeita limit > 200 e read_deployments() não pagina sozinho --
    # sem isso, pools com mais de 200 deployments (prod tem ~1656) perdem
    # órfãos reais. Paginação paralela foi tentada e descartada (sem ganho).
    page_size = 200
    with get_client(sync_client=True) as client:
        deployments = []
        offset = 0
        while True:
            page = client.read_deployments(
                deployment_filter=DeploymentFilter(
                    tags=DeploymentFilterTags(all_=["automated-deploy"])
                ),
                work_pool_filter=WorkPoolFilter(
                    name=WorkPoolFilterName(any_=[pool_name])
                ),
                limit=page_size,
                offset=offset,
            )
            deployments.extend(page)
            if len(page) < page_size:
                break
            offset += len(page)

    expected_pairs, unexpected_failures = expected_deployment_pairs(is_dev)
    orphaned = sorted(
        (
            OrphanedDeployment(name=d.name, id=d.id)
            for d in deployments
            if (d.entrypoint, d.name) not in expected_pairs
        ),
        key=lambda o: o.name,
    )
    return orphaned, unexpected_failures, expected_pairs


def report_orphaned_deployments(orphaned: list[OrphanedDeployment]) -> None:
    """Imprime o relatório de órfãos encontrados.

    Args:
        orphaned: Devolvido por `detect_orphaned_deployments()`.
    """
    if not orphaned:
        print("\nNenhum deployment órfão encontrado.")
        return

    print(
        f"\n⚠ {len(orphaned)} deployment(s) órfão(s) encontrado(s) "
        "(existem no Prefect, mas não correspondem a nenhum flow do "
        "código atual):"
    )
    for dep in orphaned:
        print(f"  - {dep.name}")


def confirm_still_orphaned(
    orphaned: list[OrphanedDeployment],
    expected_pairs: set[tuple[str, str]],
) -> list[OrphanedDeployment]:
    """Relê cada órfão detectado e descarta os que um deploy concorrente já
    corrigiu -- a detecção e a confirmação não são atômicas, então um push
    em `main` bem na janela da run semanal (movendo um flow pra um
    entrypoint novo sem mudar nome/ID do deployment) pode "consertar" um
    órfão entre as duas.

    Args:
        orphaned: Devolvido por `detect_orphaned_deployments()`.
        expected_pairs: Idem.

    Returns:
        Subconjunto de `orphaned` que ainda está órfão de fato.
    """
    confirmed = []
    with get_client(sync_client=True) as client:
        for dep in orphaned:
            try:
                current = client.read_deployment(dep.id)
            except Exception as e:
                print(f"  ✗ Falha ao reler {dep.name}: {e}", file=sys.stderr)
                continue
            if (current.entrypoint, current.name) in expected_pairs:
                print(
                    f"  ⏭ {dep.name} não está mais órfão (atualizado "
                    "por um deploy concorrente) — pulando"
                )
                continue
            confirmed.append(dep)
    return confirmed


@task(
    name="Pega os deployments órfãos a excluir de um pool",
    tags=["clean-orphaned-deployments"],
    log_prints=True,
)
def collect_orphaned_deployments(pool_name: str) -> list[OrphanedDeployment]:
    """Detecta, reporta e confirma os órfãos de um pool -- não deleta nada.

    Primeiro passo de `clean_orphaned_deployments()`, uma vez por pool (em
    paralelo). Aborta (devolve lista vazia) se a varredura do código teve
    alguma falha de import fora da allowlist conhecida (ver
    `_EXPECTED_IMPORT_FAILURES`) -- nesse caso um flow real pode ter
    sumido da lista esperada por um bug de ambiente, não por ter sido
    removido de verdade, e a deleção pegaria um deployment legítimo.

    Args:
        pool_name: Work Pool a checar (`basedosdados` ou `basedosdados-dev`).

    Returns:
        Órfãos confirmados (ver `confirm_still_orphaned()`), ainda não
        deletados do Prefect.
    """
    print(f"\nChecando deployments órfãos em {pool_name}...")
    orphaned, unexpected_failures, expected_pairs = (
        detect_orphaned_deployments(pool_name)
    )
    report_orphaned_deployments(orphaned)

    if unexpected_failures:
        print(
            "\n⚠ Abortando deleção de órfãos: houve falha de import fora "
            "da allowlist conhecida nesta varredura — um flow real pode "
            "ter sumido da lista esperada por engano, não por ter sido "
            "removido de verdade:",
            file=sys.stderr,
        )
        for f in sorted(unexpected_failures):
            print(f"  - {f}", file=sys.stderr)
        return []

    if not orphaned:
        return []

    return confirm_still_orphaned(orphaned, expected_pairs)


@task(
    name="Limpa DisabledFlowSchedule no backend",
    tags=["clean-orphaned-deployments"],
    log_prints=True,
)
def clean_backend_dangling_schedules(flow_names: list[str]) -> None:
    """Limpa no backend de prod o `DisabledFlowSchedule` de cada órfão
    confirmado do pool `basedosdados` (issue #2155) -- sem isso, essas
    linhas nunca são removidas sozinhas (ver `SyncDeploymentsView` no
    backend).

    Segundo passo de `clean_orphaned_deployments()`, chamado **antes** de
    deletar os deployments do Prefect (terceiro passo), não depois: se a
    mutation falhar, nada foi feito ainda no Prefect, e a run semanal
    seguinte detecta e tenta tudo de novo do zero. Fazendo na ordem
    inversa (Prefect primeiro), uma falha na mutation deixaria o
    deployment já deletado do Prefect pra sempre sem uma forma de
    re-detectar e retentar a limpeza do backend depois -- ele já não
    existe mais no Prefect pra aparecer como "acabado de deletar" de novo.

    Args:
        flow_names: Devolvido por `collect_orphaned_deployments("basedosdados")`
            -- nomes confirmados órfãos, ainda não deletados do Prefect
            neste ponto.
    """
    if not flow_names:
        return
    removed = MetadataClient(env="prod").clean_dangling_flow_schedules(
        flow_names
    )
    print(
        f"Backend: {removed} DisabledFlowSchedule removido(s) "
        f"correspondente(s) a {len(flow_names)} órfão(s) confirmado(s)."
    )


@task(
    name="Deleta os deployments órfãos confirmados de um pool",
    tags=["clean-orphaned-deployments"],
    log_prints=True,
)
def delete_confirmed_orphans(confirmed: list[OrphanedDeployment]) -> list[str]:
    """Deleta no Prefect os órfãos já confirmados por `collect_orphaned_deployments()`.

    Terceiro e último passo de `clean_orphaned_deployments()`, uma vez por
    pool (em paralelo) -- pro pool de prod, roda só depois de
    `clean_backend_dangling_schedules()` ter tido sucesso.

    Args:
        confirmed: Devolvido por `collect_orphaned_deployments()`.

    Returns:
        Nomes efetivamente deletados (exclui os que falharam).
    """
    if not confirmed:
        return []

    deleted_names = []
    print(f"\nDeletando {len(confirmed)} deployment(s) órfão(s)...")
    with get_client(sync_client=True) as client:
        for dep in confirmed:
            try:
                client.delete_deployment(dep.id)
                print(f"  ✓ {dep.name} deletado")
                deleted_names.append(dep.name)
            except Exception as e:
                print(f"  ✗ Falha ao deletar {dep.name}: {e}", file=sys.stderr)
    return deleted_names


@task(
    name="Limpa deployments órfãos no Prefect e no backend",
    tags=["clean-orphaned-deployments"],
    log_prints=True,
)
def clean_orphaned_deployments() -> None:
    """Task usada pelo flow agendado (`clean_orphaned_deployments.flows`).

    Só roda quando a run parte do deployment de prod (tag `env:prod`) --
    este flow também é deployado em `basedosdados-dev`, com `GitRepository`
    apontando pro branch de um PR, e um disparo manual dali limparia PROD
    com código desatualizado sem essa guarda.

    Três passos, nessa ordem:
    1. `collect_orphaned_deployments`: pega os órfãos confirmados de cada
       pool (`basedosdados`/`basedosdados-dev` em paralelo, via `.submit()`).
    2. `clean_backend_dangling_schedules`: limpa no backend de prod os
       nomes confirmados do pool `basedosdados` -- só esse pool, o
       `basedosdados-dev` escreveria no backend de staging, fora de
       escopo por ora. Roda antes do passo 3 (ver docstring de lá).
    3. `delete_confirmed_orphans`: deleta de fato cada pool do Prefect, de
       novo em paralelo.
    """
    if "env:prod" not in flow_run.tags:
        print(
            "Abortando: só limpa deployments quando executado a partir do "
            "próprio deployment de prod (código de main) — tags da run "
            f"atual: {flow_run.tags}"
        )
        return

    prod_future = collect_orphaned_deployments.submit(pool_name="basedosdados")
    dev_future = collect_orphaned_deployments.submit(
        pool_name="basedosdados-dev"
    )
    prod_confirmed = prod_future.result()
    dev_confirmed = dev_future.result()

    if prod_confirmed:
        clean_backend_dangling_schedules(
            flow_names=[dep.name for dep in prod_confirmed]
        )

    prod_deleted = delete_confirmed_orphans.submit(confirmed=prod_confirmed)
    dev_deleted = delete_confirmed_orphans.submit(confirmed=dev_confirmed)
    prod_deleted.result()
    dev_deleted.result()
