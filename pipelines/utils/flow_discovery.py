"""
Descoberta de flows Prefect 3 no código do repo — usado tanto pelo script de
CI `deploy_flows.py` (deploy em si) quanto por
`pipelines.utils.clean_orphaned_deployments` (saber quais deployments o
código atual ainda justifica).
"""

import importlib.util
import os
import sys
from pathlib import Path

from pipelines.utils.flow import Flow


def all_python_files() -> list[str]:
    """Lista todo arquivo `.py` de `pipelines/`, exceto `__init__.py` e testes.

    Usado por `--all` (bootstrap/disaster recovery) e por
    `clean_orphaned_deployments` (precisa varrer o repo inteiro, não só os
    arquivos de uma run específica).

    Returns:
        Caminhos relativos à raiz do repo de todo `.py` em `pipelines/`,
        exceto `__init__.py` e arquivos de teste.
    """
    files = []
    for root, _, filenames in os.walk("pipelines"):
        # Teste nunca define um Flow — e em produção (`uv sync --no-dev`,
        # sem `pytest`) importar um teste falha de verdade, sem relação
        # nenhuma com um flow ter sumido do código. Sem este filtro, essa
        # falha "normal" (confirmada: 40 arquivos, todos por `pytest`
        # ausente) é inseparável de uma falha real, e
        # `clean_orphaned_deployments.delete_orphaned_deployments()` aborta
        # a deleção sempre — a rede de segurança vira um desligamento
        # permanente da funcionalidade.
        if "tests" in Path(root).parts:
            continue
        for filename in filenames:
            if not filename.endswith(".py") or filename == "__init__.py":
                continue
            if filename.startswith("test_") or filename == "conftest.py":
                continue
            files.append(os.path.join(root, filename))
    return files


def load_flows_from_file(
    file_path: str, import_failures: set[str] | None = None
) -> dict[str, Flow]:
    """
    Importa dinamicamente um arquivo Python e retorna os flows Prefect 3 encontrados.
    Arquivos que ainda usam Prefect 0.15.9 vão falhar na importação e serão pulados.

    Args:
        file_path: Caminho do arquivo a importar.
        import_failures: Se fornecido, recebe `file_path` quando a
            importação falhar de verdade (spec inválido, ImportError,
            Exception genérica, SystemExit) — não quando o arquivo
            simplesmente não define nenhum `Flow` (caso normal de
            `tasks.py`/`constants.py`). Usado por
            `clean_orphaned_deployments.py` (`expected_deployment_names()`)
            pra dar a `delete_orphaned_deployments()` um sinal de "essa
            varredura é confiável o bastante pra deletar algo com base
            nela".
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
        if import_failures is not None:
            import_failures.add(file_path)
        return {}

    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module

    try:
        spec.loader.exec_module(module)
    except ImportError as e:
        print(
            f"  Pulando {file_path}: ImportError (provavelmente Prefect 0.x) — {e}"
        )
        if import_failures is not None:
            import_failures.add(file_path)
        return {}
    except Exception as e:
        print(f"  Pulando {file_path}: erro ao carregar — {e}")
        if import_failures is not None:
            import_failures.add(file_path)
        return {}
    except SystemExit as e:
        # `SystemExit` não herda de `Exception`: sem isto, um único arquivo
        # que chame `sys.exit()` na importação encerra o deploy inteiro.
        print(f"  Pulando {file_path}: chamou sys.exit({e.code}) ao carregar")
        if import_failures is not None:
            import_failures.add(file_path)
        return {}

    flows = {}
    for name, obj in vars(module).items():
        if isinstance(obj, Flow) and obj.fn.__code__.co_filename == str(
            path.resolve()
        ):
            flows[name] = obj

    return flows
