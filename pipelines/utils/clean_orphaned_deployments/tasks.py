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
segurança (ver `delete_orphaned_deployments()`).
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
# Qualquer falha fora daqui aborta a deleção (ver delete_orphaned_deployments()).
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
        `delete_orphaned_deployments()` usa pra saber se pode confiar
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
        `delete_orphaned_deployments()`, que o usa pra conferir de novo,
        logo antes de cada deleção, que o deployment ainda está órfão (ver
        docstring de lá).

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


def delete_orphaned_deployments(
    orphaned: list[OrphanedDeployment],
    unexpected_failures: set[str],
    expected_pairs: set[tuple[str, str]],
) -> list[str]:
    """Deleta no Prefect os deployments órfãos detectados.

    Aborta (não deleta nada) se `unexpected_failures` não estiver vazio —
    nesse caso um flow real pode ter sumido da lista esperada por um bug
    de ambiente (não por ter sido removido de verdade), e a deleção
    pegaria um deployment legítimo. Não é uma rede de segurança contra
    todo falso positivo possível (ver limitações em
    `expected_deployment_pairs()`/`detect_orphaned_deployments()`), só
    contra esse caso específico e já observado na prática.

    Args:
        orphaned: Devolvido por `detect_orphaned_deployments()`.
        unexpected_failures: Idem.
        expected_pairs: Idem — usado pra reconferir cada deployment, logo
            antes de deletar, contra um deploy concorrente que tenha
            "consertado" aquele mesmo ID entre a detecção e a deleção (ex.
            um push em `main`, bem na janela da run semanal, movendo um
            flow pra um entrypoint novo sem mudar nome/ID do deployment).
            Estreita a janela de risco, mas não a fecha — `delete_deployment`
            só recebe o ID, então a releitura não torna a deleção
            atômica/condicional de verdade.

    Returns:
        Nomes efetivamente deletados (exclui os pulados pela releitura e
        os que falharam) — repassado a `_clean_backend_dangling_schedules()`
        pra limpar a contraparte no backend (`DisabledFlowSchedule`, issue
        #2155).
    """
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

    deleted_names = []
    print(f"\nDeletando {len(orphaned)} deployment(s) órfão(s)...")
    with get_client(sync_client=True) as client:
        for dep in orphaned:
            try:
                current = client.read_deployment(dep.id)
                if (current.entrypoint, current.name) in expected_pairs:
                    print(
                        f"  ⏭ {dep.name} não está mais órfão (atualizado "
                        "por um deploy concorrente) — pulando"
                    )
                    continue
                client.delete_deployment(dep.id)
                print(f"  ✓ {dep.name} deletado")
                deleted_names.append(dep.name)
            except Exception as e:
                print(f"  ✗ Falha ao deletar {dep.name}: {e}", file=sys.stderr)
    return deleted_names


def clean_orphaned_deployments(pool_name: str) -> list[str]:
    """Detecta, reporta e deleta os deployments órfãos de um pool no Prefect.

    Só o lado Prefect -- a limpeza correspondente no backend
    (`DisabledFlowSchedule`, issue #2155) é responsabilidade do chamador
    (`clean_orphaned_deployments_task`), que faz isso depois que os dois
    pools terminam, não aqui.

    Args:
        pool_name: Work Pool a limpar (`basedosdados` ou `basedosdados-dev`).

    Returns:
        Nomes efetivamente deletados (ver `delete_orphaned_deployments()`).
    """
    print(f"\nChecando deployments órfãos em {pool_name}...")
    orphaned, unexpected_failures, expected_pairs = (
        detect_orphaned_deployments(pool_name)
    )
    report_orphaned_deployments(orphaned)
    return delete_orphaned_deployments(
        orphaned, unexpected_failures, expected_pairs
    )


@task(
    name="Limpa deployments órfãos de um pool",
    tags=["clean-orphaned-deployments"],
    log_prints=True,
)
def clean_pool_task(pool_name: str) -> list[str]:
    """Task usada por `clean_orphaned_deployments_task()`, uma por pool.

    Sem guarda própria -- quem decide se é seguro rodar (tag `env:prod`) é
    `clean_orphaned_deployments_task()`, uma vez só pros dois pools.

    Args:
        pool_name: Work Pool a limpar (`basedosdados` ou `basedosdados-dev`).

    Returns:
        Nomes efetivamente deletados (ver `delete_orphaned_deployments()`).
    """
    return clean_orphaned_deployments(pool_name)


@task(
    name="Limpa deployments órfãos no Prefect e no backend",
    tags=["clean-orphaned-deployments"],
    log_prints=True,
)
def clean_orphaned_deployments_task() -> None:
    """Task usada pelo flow agendado (`clean_orphaned_deployments.flows`).

    Só roda quando a run parte do deployment de prod (tag `env:prod`) --
    este flow também é deployado em `basedosdados-dev`, com `GitRepository`
    apontando pro branch de um PR, e um disparo manual dali limparia PROD
    com código desatualizado sem essa guarda. Checada uma vez só aqui, não
    em cada `clean_pool_task`.

    Os dois pools rodam em paralelo (`.submit()`); a limpeza do backend só
    é feita pro pool `basedosdados` (prod) -- o pool `basedosdados-dev`
    escreveria no backend de staging, fora de escopo por ora.
    """
    if "env:prod" not in flow_run.tags:
        print(
            "Abortando: só limpa deployments quando executado a partir do "
            "próprio deployment de prod (código de main) — tags da run "
            f"atual: {flow_run.tags}"
        )
        return

    prod = clean_pool_task.submit(pool_name="basedosdados")
    dev = clean_pool_task.submit(pool_name="basedosdados-dev")

    _clean_backend_dangling_schedules(prod.result())
    dev.result()


def _clean_backend_dangling_schedules(deleted_names: list[str]) -> None:
    """Limpa no backend de prod o `DisabledFlowSchedule` de cada deployment
    deletado do pool `basedosdados` (issue #2155) -- sem isso, essas linhas
    nunca são removidas sozinhas (ver `SyncDeploymentsView` no backend).

    Args:
        deleted_names: Devolvido por `clean_pool_task(pool_name="basedosdados")`.
    """
    if not deleted_names:
        return
    removed = MetadataClient(env="prod").clean_dangling_flow_schedules(
        deleted_names
    )
    print(
        f"Backend: {removed} DisabledFlowSchedule removido(s) "
        f"correspondente(s) a {len(deleted_names)} deployment(s) deletado(s)."
    )
