"""
Script de deploy de flows para o Prefect 3.

Uso:
  # Deploy de arquivos específicos, sem expansão (uso manual)
  uv run .github/workflows/scripts/deploy_flows.py --pool basedosdados-dev --branch feat/meu-flow --files pipelines/datasets/meu_dataset/flows.py

  # Deploy a partir de uma lista de arquivos alterados (CI, dev e prod) —
  # expande pra pasta inteira do dataset (ver expand_changed_files)
  uv run .github/workflows/scripts/deploy_flows.py --pool basedosdados-dev --branch feat/meu-flow --changed pipelines/datasets/meu_dataset/tasks.py

  # Deploy de todos os flows (recuperação manual, ex. depois de um drift)
  uv run .github/workflows/scripts/deploy_flows.py --pool basedosdados --branch main --all

  # Deploy pro servidor Prefect local (scripts/dev_local.sh up), lendo o
  # código do disco em vez de clonar do GitHub — nenhum commit/push
  # necessário. --pool/--branch são ignorados nesse modo.
  uv run .github/workflows/scripts/deploy_flows.py --local --files pipelines/datasets/meu_dataset/flows.py

Nome do deployment: em prod, é `<flow_name>` (mesmo nome de sempre — não
mude, `sync-deployments`/`set_deployment_schedule_active` no backend
dependem disso). Em dev (inclusive `--local`, cujo pool se chama
`local-dev` — contém "dev", então cai no mesmo caminho), é
`dev-<flow_name>`, um registro separado do de prod — nunca compartilham
o mesmo nome, pra um deploy de PR não "roubar" o deployment de prod
movendo-o pro pool dev.
"""

import argparse
import glob
import importlib.util
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import (
    DeploymentFilter,
    DeploymentFilterTags,
    WorkPoolFilter,
    WorkPoolFilterName,
)
from prefect.runner.storage import GitRepository

from pipelines.utils.flow import Flow

# Nome do work pool local criado por `scripts/dev_local.sh up`. Contém
# "dev" de propósito — `deploy_flow()` decide comportamento de dev
# (prefixo `dev-`, sem schedule, tag `env:dev`) checando `"dev" in
# pool_name`, e isso já cobre este pool sem precisar de lógica própria.
LOCAL_POOL_NAME = "local-dev"

REPO_URL = "https://github.com/basedosdados/pipelines.git"

# Perfil de recursos padrão pra qualquer flow com a tag "check_update"
# (issue #1867, pendência da revisão #1932) que não sobrescreva
# `job_variables` no próprio flow — ver `deploy_flow()`. Datasets cujo
# check_update foge do padrão leve (ex. `br_ibge_ipca`, que baixa dado real
# da API pra descobrir a data mais recente) devem setar
# `<flow>.job_variables = {...}` explicitamente, o que sempre tem
# prioridade sobre este default.
CHECK_UPDATE_JOB_VARIABLES = {"memory_limit": "1Gi", "memory_request": "1Gi"}


def all_python_files() -> list[str]:
    """Lista todo arquivo `.py` de `pipelines/`, exceto `__init__.py`.

    Usado por `--all` (bootstrap/disaster recovery, ver docstring do módulo).

    Returns:
        Caminhos relativos à raiz do repo de todo `.py` em `pipelines/`,
        exceto `__init__.py`.
    """
    files = []
    for root, _, filenames in os.walk("pipelines"):
        for filename in filenames:
            if filename.endswith(".py") and filename != "__init__.py":
                files.append(os.path.join(root, filename))
    return files


def expand_changed_files(changed: list[str]) -> list[str]:
    """Expande uma lista de arquivos alterados pra decidir o que deployar.

    `deploy_flow()` só registra um flow se o arquivo processado contém
    literalmente um objeto `Flow` — `tasks.py`/`constants.py` nunca
    definem `@flow`. Mas `deploy_tags`/`job_variables`/`deploy_schedules`
    de um flow costumam ser computados a partir de constantes de
    `constants.py` e atribuídos dentro do `flows.py` na hora da
    importação (ver `pipelines/datasets/br_ibge_ipca/flows.py`). Se só
    `constants.py` mudar, sem `flows.py` mudar junto, o deploy seletivo
    "não veria" a mudança e o flow ficaria com metadado desatualizado no
    Prefect — silenciosamente, sem erro. Por isso, mudança em qualquer
    arquivo de `pipelines/datasets/<dataset>/` expande pra todos os `.py`
    daquela pasta, recursivamente, não só o que mudou.

    Args:
        changed: caminhos de arquivos `.py` alterados, relativos à raiz
            do repo (ex. saída do `tj-actions/changed-files`).

    Returns:
        Lista ordenada e sem duplicatas de arquivos a passar pro deploy,
        com cada mudança em `pipelines/datasets/<dataset>/` expandida pra
        todos os `.py` daquele dataset. Um arquivo de lógica compartilhada
        (ex. `pipelines/utils/`, `pipelines/shared/`) passa por aqui sem
        expansão, mas nunca gera deploy: `load_flows_from_file()` não acha
        nenhum objeto `Flow` nele e o pula — o mesmo caminho que já existe
        pra `tasks.py`/`constants.py` de qualquer dataset. Mudar esse tipo
        de módulo não exige redeploy de quem o usa: o Prefect 3 lê o código
        do Git em runtime (GitRepository), a cada execução, não no momento
        do deploy, então a próxima run de qualquer flow já pega a versão
        nova automaticamente.
    """
    expanded: set[str] = set()

    for file_path in changed:
        normalized = file_path.replace(os.sep, "/")
        parts = normalized.split("/")
        if parts[:2] == ["pipelines", "datasets"] and len(parts) > 2:
            dataset_dir = "/".join(parts[:3])
            expanded.update(
                glob.glob(f"{dataset_dir}/**/*.py", recursive=True)
            )
        else:
            expanded.add(file_path)

    return sorted(expanded)


def load_flows_from_file(file_path: str) -> dict[str, Flow]:
    """
    Importa dinamicamente um arquivo Python e retorna os flows Prefect 3 encontrados.
    Arquivos que ainda usam Prefect 0.15.9 vão falhar na importação e serão pulados.
    """
    path = Path(file_path)

    # `__main__.py` é o ponto de entrada de `python -m <pacote>`, nunca um
    # arquivo de flows. Como o módulo é importado com o nome do arquivo, ele
    # seria carregado como `__main__`: o guard `if __name__ == "__main__"`
    # dispararia, rodando a CLI do pacote com o argv deste script (foi o que
    # derrubou o deploy de prod com `pipelines/diagnostics/__main__.py`), e
    # ainda sobrescreveria `sys.modules["__main__"]`.
    if path.name == "__main__.py":
        return {}

    module_name = path.stem

    spec = importlib.util.spec_from_file_location(module_name, file_path)
    if spec is None or spec.loader is None:
        print(f"  Pulando {file_path}: não foi possível carregar o spec.")
        return {}

    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module

    try:
        spec.loader.exec_module(module)
    except ImportError as e:
        print(
            f"  Pulando {file_path}: ImportError (provavelmente Prefect 0.x) — {e}"
        )
        return {}
    except Exception as e:
        print(f"  Pulando {file_path}: erro ao carregar — {e}")
        return {}
    except SystemExit as e:
        # `SystemExit` não herda de `Exception`: sem isto, um único arquivo
        # que chame `sys.exit()` na importação encerra o deploy inteiro.
        print(f"  Pulando {file_path}: chamou sys.exit({e.code}) ao carregar")
        return {}

    flows = {}
    for name, obj in vars(module).items():
        if isinstance(obj, Flow) and obj.fn.__code__.co_filename == str(
            path.resolve()
        ):
            flows[name] = obj

    return flows


def expected_deployment_names(is_dev: bool) -> set[str]:
    """Nomes de deployment que o código atual (repo inteiro) deveria gerar.

    Usado por `detect_orphaned_deployments()` pra comparar com o que existe
    de fato no Prefect — precisa varrer todo o repo, não só os arquivos
    desta run (`--changed`/`--files` cobrem só um subconjunto, insuficiente
    pra saber o que é de fato órfão).

    Args:
        is_dev: Se `True`, cada nome ganha o prefixo `dev-` (mesma regra de
            `deploy_flow()`).

    Returns:
        Conjunto de deployment names esperados pelo código atual.
    """
    names: set[str] = set()
    for file_path in all_python_files():
        for flow_name in load_flows_from_file(file_path):
            names.add(f"dev-{flow_name}" if is_dev else flow_name)
    return names


def detect_orphaned_deployments(pool_name: str) -> list[str]:
    """Deployments no Prefect sem flow correspondente no código atual.

    Não pausa nem deleta nada — só detecta e reporta (issue #2155). Um
    falso positivo aqui pausaria/deletaria um deployment legítimo por
    engano; a decisão de agir fica com quem lê o relatório.

    Args:
        pool_name: Work Pool a inspecionar (`basedosdados` ou
            `basedosdados-dev`).

    Returns:
        Nomes de deployment (tag `"automated-deploy"`, neste pool) que não
        correspondem a nenhum flow do código atual. Lista vazia também em
        caso de erro ao consultar o Prefect (ver stderr) — uma checagem que
        falhou não deve ser lida como "nenhum órfão".
    """
    is_dev = "dev" in pool_name
    # A API rejeita limit > 200 ("Invalid limit: must be less than or equal
    # to 200") e read_deployments() não pagina sozinho — sem o loop abaixo,
    # com mais de 200 deployments no pool (caso real de prod, ~1656 no
    # total) a função só vê uma fatia arbitrária e deixa de reportar
    # órfãos reais que calharam de ficar fora dela.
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
        return []

    existing_names = {d.name for d in deployments}
    expected_names = expected_deployment_names(is_dev)
    return sorted(existing_names - expected_names)


def report_orphaned_deployments(orphaned: list[str]) -> None:
    """Imprime o relatório de órfãos e, no CI, escreve no Step Summary.

    Args:
        orphaned: Nomes de deployment devolvidos por
            `detect_orphaned_deployments()`.
    """
    if not orphaned:
        print("\nNenhum deployment órfão encontrado.")
        return

    print(
        f"\n⚠ {len(orphaned)} deployment(s) órfão(s) encontrado(s) "
        "(existem no Prefect, mas não correspondem a nenhum flow do "
        "código atual):"
    )
    for name in orphaned:
        print(f"  - {name}")
    print(
        "\nNão pausados/deletados automaticamente (issue #2155) — revisar "
        "manualmente: se o dataset foi renomeado/removido, pausar/deletar "
        "o deployment antigo no Prefect e o DisabledFlowSchedule "
        "correspondente no backend."
    )

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    with open(summary_path, "a") as f:
        f.write("\n## ⚠️ Deployments órfãos detectados\n\n")
        f.write(
            "Existem no Prefect, mas não correspondem a nenhum flow do "
            "código atual. Não foram pausados/deletados automaticamente — "
            "revisar manualmente (ver issue #2155).\n\n"
        )
        for name in orphaned:
            f.write(f"- `{name}`\n")


def deploy_flow(
    flow: Flow,
    flow_name: str,
    file_path: str,
    pool_name: str,
    branch_name: str,
    local: bool = False,
) -> tuple[bool, str, str]:
    """Registra um flow no Prefect 3.

    Não imprime nada diretamente — devolve a mensagem pronta pra quem
    chamar imprimir. Isso é o que permite chamar essa função de várias
    threads ao mesmo tempo (`main()`, via `ThreadPoolExecutor`) sem
    linhas de saída de flows diferentes se misturando no meio.

    Args:
        flow: Objeto `Flow` do Prefect já carregado do arquivo.
        flow_name: Nome do flow.
        file_path: Caminho do arquivo onde o flow foi encontrado.
        pool_name: Work Pool de destino (`basedosdados` ou `basedosdados-dev`,
            ignorado quando `local=True` — usa sempre `LOCAL_POOL_NAME`).
        branch_name: Branch do repositório a partir da qual o Prefect vai
            ler o código do flow em runtime. Ignorado quando `local=True`.
        local: Deploya pro servidor/worker locais (`scripts/dev_local.sh`),
            lendo o código direto do disco (`source=<raiz do repo>`) em vez
            de clonar do GitHub — nenhum commit/push necessário pra testar
            uma mudança ainda não commitada.

    Returns:
        Tupla `(sucesso, mensagem, deployment_name)` — `mensagem` pronta
        pra impressão, `deployment_name` usado por quem chamar pra montar
        a lista de deployments registrados com sucesso nesta run.
    """
    entrypoint = f"{file_path}:{flow_name}"
    pool_name = LOCAL_POOL_NAME if local else pool_name
    is_dev = "dev" in pool_name

    # O Prefect identifica um deployment por `<flow>/<name>`, não pelo work
    # pool — `work_pool_name` é só um campo mutável do mesmo registro. Usar
    # o mesmo `name` em prod e dev faz o deploy de uma PR "roubar" o
    # deployment de prod, movendo-o pro pool dev e zerando o schedule (ver
    # issue de colisão de nomes). O prefixo `dev-` garante que cada ambiente
    # tenha seu próprio registro, sem nunca competir pelo mesmo pool.
    deployment_name = f"dev-{flow_name}" if is_dev else flow_name

    # flows em dev não têm schedule
    schedules = None if is_dev else flow.deploy_schedules

    extra_tags = flow.deploy_tags or []
    # `env:dev`/`env:prod` — não é só descoberta no Prefect UI: é o sinal
    # que `deployment_name()` (`stage_dispatch.py`) lê em runtime
    # (`prefect.runtime.flow_run.tags`) pra saber se precisa repetir o
    # prefixo `dev-` na hora de despachar o próximo estágio da cadeia
    # (issue #1867/#1932) — sem isso, o dispatch check_update→extract_and_load
    # e extract_and_load→build_and_promote só acha o nome certo em prod.
    # `env:local`: sinal extra, só quando `local=True` — `local-dev` já
    # cai em `env:dev` (contém "dev"), mas `stage_dispatch.py` precisa
    # distinguir "dev de verdade" de "pool local" pra decidir se despacha
    # o próximo estágio via `run_deployment()` ou chama a função direto
    # (ver `_is_local()`/`_run_flow_locally()` em `stage_dispatch.py`).
    tags = [
        "automated-deploy",
        f"env:{'dev' if is_dev else 'prod'}",
        *(["env:local"] if local else []),
        *extra_tags,
    ]

    job_variables = flow.job_variables
    if job_variables is None and "check_update" in extra_tags:
        # check_update (issue #1867/#1932) é propositalmente leve — só um
        # poll de metadado, sem baixar dado real (exceto casos que fujam
        # dessa regra, ver comentário em CHECK_UPDATE_JOB_VARIABLES). Herdar
        # o default do work pool, dimensionado pro flow monolítico antigo,
        # desperdiça recurso. Só se aplica quando o dataset não seta
        # `job_variables` no flow — setar explicitamente sempre sobrescreve.
        job_variables = CHECK_UPDATE_JOB_VARIABLES

    # Local lê do disco (raiz do repo, cwd de quem chama este script) — sem
    # isso, o worker local tentaria clonar `REPO_URL`, incluindo só o que já
    # foi commitado/pusheado, o oposto do que "testar antes de commitar"
    # precisa. `GitRepository` segue valendo pros pools reais (dev/prod).
    source = (
        str(Path.cwd())
        if local
        else GitRepository(
            url=REPO_URL,
            branch=branch_name,
        )
    )

    try:
        # pyrefly: ignore [missing-attribute]
        flow.from_source(
            source=source,
            entrypoint=entrypoint,
        ).deploy(
            name=deployment_name,
            work_pool_name=pool_name,
            tags=tags,
            schedules=schedules,
            job_variables=job_variables,
            build=False,
            paused=True,  # schedules activated by backend sync (prod) or manually (dev)
        )
        status = (
            "(sem schedule)"
            if not schedules
            else f"com schedules: {schedules}"
        )
        return (
            True,
            f"  ✓ {deployment_name} registrado {status}, tags={tags}",
            deployment_name,
        )
    except Exception as e:
        return (
            False,
            f"  ✗ Falha ao registrar {deployment_name}: {e}",
            deployment_name,
        )


def _positive_int(value: str) -> int:
    """Valida `--workers` como argparse `type=`.

    `ThreadPoolExecutor(max_workers=...)` levanta `ValueError` não tratado
    pra qualquer valor <= 0, derrubando o script antes de registrar
    qualquer flow. Rejeitar aqui, no parse, dá um erro de CLI claro em vez
    disso.

    Args:
        value: String recebida da linha de comando.

    Returns:
        O valor convertido pra `int`.

    Raises:
        argparse.ArgumentTypeError: Se `value` não for um inteiro positivo.
    """
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError(
            f"--workers precisa ser um inteiro positivo, recebeu {value!r}"
        )
    return parsed


def main() -> None:
    """Ponto de entrada da CLI.

    Lê os argumentos de linha de comando (`--pool`, `--branch`, e
    exatamente um de `--files`/`--changed`/`--all`) e deploya os flows
    selecionados. Sai com código 0 sem deployar nada se nenhum dos três
    foi especificado, ou com código 1 se algum flow falhou ao registrar.
    """
    parser = argparse.ArgumentParser(description="Deploy de flows Prefect 3")
    parser.add_argument(
        "--local",
        action="store_true",
        help=(
            "Deploya pro servidor/worker locais (scripts/dev_local.sh up), "
            "lendo o código do disco em vez de clonar do GitHub. Dispensa "
            "--pool/--branch."
        ),
    )
    parser.add_argument(
        "--pool",
        required=False,
        help="Nome do Work Pool (obrigatório sem --local)",
    )
    parser.add_argument(
        "--branch",
        required=False,
        help="Branch do repositório (obrigatório sem --local)",
    )
    parser.add_argument(
        "--files",
        nargs="*",
        help="Arquivos específicos para deploy, sem expansão (uso manual)",
    )
    parser.add_argument(
        "--changed",
        nargs="*",
        help=(
            "Arquivos alterados (ex. saída do tj-actions/changed-files) — "
            "expandido por dataset, ver expand_changed_files()"
        ),
    )
    parser.add_argument(
        "--all", action="store_true", help="Deploy de todos os flows"
    )
    parser.add_argument(
        "--workers",
        type=_positive_int,
        default=8,
        help="Quantos flows registrar em paralelo (default: 8)",
    )
    parser.add_argument(
        "--output",
        help=(
            "Caminho de um arquivo JSON onde salvar a lista de deployment "
            "names registrados com sucesso nesta run (usado pelo CI pra "
            "ativá-los no backend). Opcional."
        ),
    )
    args = parser.parse_args()

    if not args.local and (not args.pool or not args.branch):
        parser.error("--pool e --branch são obrigatórios sem --local")

    files_to_process = []

    if args.all:
        files_to_process = all_python_files()
    elif args.changed is not None:
        files_to_process = expand_changed_files(args.changed)
    elif args.files:
        files_to_process = args.files
    else:
        print("Nenhum arquivo especificado. Use --files, --changed ou --all.")
        sys.exit(0)

    if args.local:
        print(f"\nWork Pool : {LOCAL_POOL_NAME} (local)")
        print("Fonte     : disco (sem clone/branch)")
    else:
        print(f"\nWork Pool : {args.pool}")
        print(f"Branch    : {args.branch}")
    print(f"Arquivos  : {len(files_to_process)}")
    print(f"Workers   : {args.workers}\n")

    skipped = 0
    to_deploy: list[tuple[Flow, str, str]] = []

    for file_path in files_to_process:
        if not os.path.exists(file_path):
            continue

        print(f"→ {file_path}")
        flows = load_flows_from_file(file_path)

        if not flows:
            skipped += 1
            continue

        for name, flow_obj in flows.items():
            to_deploy.append((flow_obj, name, file_path))

    print(
        f"\nRegistrando {len(to_deploy)} flow(s) (até {args.workers} em paralelo)...\n"
    )

    success, failed = 0, 0
    deployed_names: list[str] = []

    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = {
            executor.submit(
                deploy_flow,
                flow_obj,
                name,
                file_path,
                args.pool,
                args.branch,
                args.local,
            ): name
            for flow_obj, name, file_path in to_deploy
        }
        for future in as_completed(futures):
            ok, message, deployment_name = future.result()
            print(message)
            if ok:
                success += 1
                deployed_names.append(deployment_name)
            else:
                failed += 1

    print(
        f"\nResultado: {success} registrados, {skipped} pulados, {failed} com erro"
    )

    if args.output:
        with open(args.output, "w") as f:
            json.dump(sorted(deployed_names), f)

    # Independe do sucesso desta run: um flow que falhou ao deployar agora
    # continua existindo no código (load_flows_from_file não depende de
    # deploy_flow ter funcionado), então não aparece como órfão por isso —
    # só quem não tem mais flow correspondente algum aparece. Não pula em
    # caso de erro de deploy: detectar órfão é independente de falha local.
    if not args.local:
        print("\nChecando deployments órfãos...")
        report_orphaned_deployments(detect_orphaned_deployments(args.pool))

    if failed > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
