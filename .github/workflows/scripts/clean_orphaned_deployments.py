"""
Detecta e deleta deployments órfãos no Prefect 3.

Um deployment fica órfão quando o dataset/flow correspondente é
renomeado/removido no código: o registro antigo continua no Prefect,
agendado, apontando pra código que não existe mais, e falha toda vez que
roda (issue #2155).

Roda como um step próprio no workflow, entre "Deploy flows to ..." e
"Sync deployments with backend" — depois que os flows desta run já foram
registrados, pra não considerar órfão um flow novo que ainda não tinha
deployment.

Uso:
  uv run .github/workflows/scripts/clean_orphaned_deployments.py --pool basedosdados-dev
  uv run .github/workflows/scripts/clean_orphaned_deployments.py --pool basedosdados

Define "esperado" a partir do código atual (repo inteiro, não só os
arquivos desta run) — é o que `expected_deployment_names()` varre. Compara
contra os deployments reais no Prefect (tag `automated-deploy`, no pool
informado) e deleta os que sobrarem — a menos que a varredura do código
tenha tido alguma falha de import fora da allowlist conhecida, caso em que
aborta a deleção por segurança (ver `delete_orphaned_deployments()`).
"""

import argparse
import os
import sys
from dataclasses import dataclass
from uuid import UUID

# pyrefly: ignore [missing-import]
# Resolve em runtime: `uv run .github/workflows/scripts/clean_orphaned_deployments.py`
# roda o arquivo direto, e o próprio Python adiciona o diretório do script
# a sys.path[0] — pyrefly não simula isso (resolve só a partir da raiz do
# projeto), por isso o import "não existe" pra ele, mas existe de verdade.
from flow_discovery import all_python_files, load_flows_from_file
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import (
    DeploymentFilter,
    DeploymentFilterTags,
    WorkPoolFilter,
    WorkPoolFilterName,
)

# Arquivos cuja falha de import é esperada e não indica um flow real
# "sumido" da varredura: o template do cookiecutter (nunca é código de
# verdade) e 2 módulos que ainda dependem de uma API do Prefect 0.x não
# migrada (são utilitários/testes, não flows). Qualquer OUTRA falha de
# import, fora desta lista, é tratada como possível bug de ambiente —
# `delete_orphaned_deployments()` aborta a deleção inteira nesse caso, pra
# não arriscar deletar um deployment cujo flow só sumiu por acidente.
_EXPECTED_IMPORT_FAILURES = frozenset(
    {
        "pipelines/datasets/test_pipeline/tasks.py",
        "pipelines/utils/metadata/utils_async.py",
        "pipelines/utils/tests/test_check_if_data_is_outdated_by_size_task.py",
        "pipelines/{{cookiecutter.pipeline_name}}/flows.py",
    }
)


def expected_deployment_names(is_dev: bool) -> tuple[set[str], set[str]]:
    """Nomes de deployment que o código atual (repo inteiro) deveria gerar.

    Usado por `detect_orphaned_deployments()` pra comparar com o que existe
    de fato no Prefect.

    Args:
        is_dev: Se `True`, cada nome ganha o prefixo `dev-` (mesma regra de
            `deploy_flow()` em `deploy_flows.py`).

    Returns:
        Tupla `(nomes esperados, arquivos com falha de import fora de
        `_EXPECTED_IMPORT_FAILURES`)` — o segundo item é o sinal que
        `delete_orphaned_deployments()` usa pra saber se pode confiar
        nesta varredura.
    """
    names: set[str] = set()
    import_failures: set[str] = set()
    for file_path in all_python_files():
        for flow_name in load_flows_from_file(
            file_path, import_failures=import_failures
        ):
            names.add(f"dev-{flow_name}" if is_dev else flow_name)
    unexpected_failures = import_failures - _EXPECTED_IMPORT_FAILURES
    return names, unexpected_failures


@dataclass(frozen=True)
class OrphanedDeployment:
    """Um deployment no Prefect sem flow correspondente no código atual."""

    name: str
    id: UUID


def detect_orphaned_deployments(
    pool_name: str,
) -> tuple[list[OrphanedDeployment], set[str]]:
    """Deployments no Prefect sem flow correspondente no código atual.

    Args:
        pool_name: Work Pool a inspecionar (`basedosdados` ou
            `basedosdados-dev`).

    Returns:
        Tupla `(órfãos, arquivos com falha de import inesperada)`. Ambos
        vazios também em caso de erro ao consultar o Prefect (ver stderr)
        — uma checagem que falhou não deve ser lida como "nenhum órfão".
    """
    is_dev = "dev" in pool_name
    # A API rejeita limit > 200 ("Invalid limit: must be less than or equal
    # to 200") e read_deployments() não pagina sozinho — sem o loop abaixo,
    # com mais de 200 deployments no pool (caso real de prod, ~1656 no
    # total) a função só vê uma fatia arbitrária e deixa de reportar
    # órfãos reais que calharam de ficar fora dela. Testada paginação em
    # paralelo (asyncio.gather + /deployments/count): sem ganho real de
    # tempo (servidor parece serializar de qualquer forma) e a rota de
    # count não é tipada no SDK — não compensa a complexidade extra.
    page_size = 200
    try:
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
    except Exception as e:
        print(
            f"  ⚠ Não foi possível checar deployments órfãos: {e}",
            file=sys.stderr,
        )
        return [], set()

    expected_names, unexpected_failures = expected_deployment_names(is_dev)
    orphaned = sorted(
        (
            OrphanedDeployment(name=d.name, id=d.id)
            for d in deployments
            if d.name not in expected_names
        ),
        key=lambda o: o.name,
    )
    return orphaned, unexpected_failures


def report_orphaned_deployments(orphaned: list[OrphanedDeployment]) -> None:
    """Imprime o relatório de órfãos e, no CI, escreve no Step Summary.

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

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    with open(summary_path, "a") as f:
        f.write("\n## ⚠️ Deployments órfãos detectados\n\n")
        f.write(
            "Existem no Prefect, mas não correspondem a nenhum flow do "
            "código atual (ver issue #2155).\n\n"
        )
        for dep in orphaned:
            f.write(f"- `{dep.name}`\n")


def delete_orphaned_deployments(
    orphaned: list[OrphanedDeployment], unexpected_failures: set[str]
) -> None:
    """Deleta no Prefect os deployments órfãos detectados.

    Aborta (não deleta nada) se `unexpected_failures` não estiver vazio —
    nesse caso um flow real pode ter sumido da lista esperada por um bug
    de ambiente (não por ter sido removido de verdade), e a deleção
    pegaria um deployment legítimo. Não é uma rede de segurança contra
    todo falso positivo possível (ver limitações em
    `expected_deployment_names()`/`detect_orphaned_deployments()`), só
    contra esse caso específico e já observado na prática.

    Args:
        orphaned: Devolvido por `detect_orphaned_deployments()`.
        unexpected_failures: Idem.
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
        return

    if not orphaned:
        return

    print(f"\nDeletando {len(orphaned)} deployment(s) órfão(s)...")
    with get_client(sync_client=True) as client:
        for dep in orphaned:
            try:
                client.delete_deployment(dep.id)
                print(f"  ✓ {dep.name} deletado")
            except Exception as e:
                print(f"  ✗ Falha ao deletar {dep.name}: {e}", file=sys.stderr)


def main() -> None:
    """Ponto de entrada da CLI."""
    parser = argparse.ArgumentParser(
        description="Detecta e deleta deployments órfãos no Prefect 3"
    )
    parser.add_argument(
        "--pool",
        required=True,
        help="Work Pool a inspecionar (basedosdados ou basedosdados-dev)",
    )
    args = parser.parse_args()

    print(f"\nChecando deployments órfãos em {args.pool}...")
    orphaned, unexpected_failures = detect_orphaned_deployments(args.pool)
    report_orphaned_deployments(orphaned)
    delete_orphaned_deployments(orphaned, unexpected_failures)


if __name__ == "__main__":
    main()
