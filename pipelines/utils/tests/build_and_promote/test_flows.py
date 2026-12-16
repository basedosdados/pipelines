"""
Testes da ordem `dbt run` → registro → `dbt test` em prod, em
`build_and_promote` e `run_dbt_model_flow`.

O registro da materialização roda mesmo se o `run_dbt` falhar, e a falha
continua derrubando o flow: é o `Failed` que faz o backend avisar e pausar a
pipeline. As tasks são dublês; `.fn` roda o corpo do flow sem servidor Prefect.
"""

from collections.abc import Callable
from typing import Any

import pytest

from pipelines.utils.build_and_promote import flows as promote_flows
from pipelines.utils.execute_dbt_model import flows as model_flows


class _Calls:
    """Registra a ordem das chamadas e falha nas etapas pedidas."""

    def __init__(self) -> None:
        self.steps: list[str] = []
        self.failing: set[str] = set()

    def _step(self, name: str) -> None:
        self.steps.append(name)
        if name in self.failing:
            raise RuntimeError(f"falha em {name}")

    def run_dbt(self, *, dbt_command: str, target: str, **_: Any) -> None:
        self._step(f"{dbt_command}:{target}")

    def register(self, **_: Any) -> None:
        self._step("registro")


def _promote() -> None:
    promote_flows.build_and_promote.fn(dataset_id="ds", table_id="tb")


def _run_model() -> None:
    model_flows.run_dbt_model_flow.fn(
        dataset_id="ds", table_id="tb", dbt_command="run/test", target="prod"
    )


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> _Calls:
    calls = _Calls()
    for module in (promote_flows, model_flows):
        monkeypatch.setattr(module, "run_dbt", calls.run_dbt)
        monkeypatch.setattr(
            module, "register_table_materialization_task", calls.register
        )
    for name in (
        "rename_flow_run_dataset_table",
        "copy_staging_to_prod",
        "sync_prod_staging_table",
        "log",
    ):
        monkeypatch.setattr(promote_flows, name, lambda *_, **__: None)
    return calls


def _prod_steps(calls: _Calls) -> list[str]:
    return [step for step in calls.steps if not step.endswith(":dev")]


both_flows = pytest.mark.parametrize("run_flow", [_promote, _run_model])


@both_flows
def test_registers_between_run_and_test(
    calls: _Calls, run_flow: Callable[[], None]
) -> None:
    run_flow()

    assert _prod_steps(calls) == ["run:prod", "registro", "test:prod"]


@both_flows
def test_registers_and_still_fails_when_prod_run_fails(
    calls: _Calls, run_flow: Callable[[], None]
) -> None:
    """Vale pra falha do dbt e da exportação do CSV, que roda no `run_dbt`."""
    calls.failing = {"run:prod"}

    with pytest.raises(RuntimeError, match="falha em run:prod"):
        run_flow()

    assert _prod_steps(calls) == ["run:prod", "registro"]


@both_flows
def test_keeps_run_error_when_registration_also_fails(
    calls: _Calls, run_flow: Callable[[], None]
) -> None:
    calls.failing = {"run:prod", "registro"}

    with pytest.raises(RuntimeError, match="falha em registro") as exc_info:
        run_flow()

    assert str(exc_info.value.__context__) == "falha em run:prod"


@both_flows
def test_registered_before_prod_test_fails(
    calls: _Calls, run_flow: Callable[[], None]
) -> None:
    calls.failing = {"test:prod"}

    with pytest.raises(RuntimeError, match="falha em test:prod"):
        run_flow()

    assert _prod_steps(calls) == ["run:prod", "registro", "test:prod"]


def test_dev_failure_never_reaches_prod(calls: _Calls) -> None:
    calls.failing = {"run/test:dev"}

    with pytest.raises(RuntimeError, match="falha em run/test:dev"):
        _promote()

    assert calls.steps == ["run/test:dev"]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"table_id": "tb", "target": "dev"},
        {"table_id": None, "target": "prod"},
    ],
)
def test_model_flow_skips_registration(
    calls: _Calls, kwargs: dict[str, Any]
) -> None:
    """Em dev ou no dataset inteiro não há registro, nem quando o run falha."""
    calls.failing = {f"run:{kwargs['target']}"}

    with pytest.raises(RuntimeError, match="falha em run"):
        model_flows.run_dbt_model_flow.fn(
            dataset_id="ds", dbt_command="run", **kwargs
        )

    assert "registro" not in calls.steps
