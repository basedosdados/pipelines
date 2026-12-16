"""
Tipos 1-3 — testes da camada Transport (`pipelines/utils/metadata/client.py`).

- Tipo 1 (request-contract): para cada `upsert_*`, a mutation emitida tem o FK,
  o `latest` e a `entity` corretos; a `Entity` é resolvida (injetada), não um
  literal hardcoded.
- Tipo 2 (response-handling): R19 (≤1 nó), registro ausente → None, `errors[]`
  populado → exceção.
- Tipo 3 (auth): tokenAuth executado uma única vez por instância (cache).

Tudo offline: o `RecordingBackend` substitui o `bd.Backend`.
"""

import datetime

import pytest

from pipelines.utils.metadata.client import (
    BackendMutationError,
    MetadataClient,
)
from pipelines.utils.metadata.dto import DateTimeRangeInput
from pipelines.utils.tests.metadata.conftest import (
    RecordingBackend,
    mutation_response,
    node_response,
)

UUID = "00000000-0000-4000-8000-000000000000"
DAY_ENTITY = "00000000-0000-4000-8000-0000000000d1"
MONTH_ENTITY = "00000000-0000-4000-8000-0000000000e2"
RDS = "11111111-1111-4111-8111-111111111111"
TBL_PK = "22222222-2222-4222-8222-222222222222"  # == RecordingBackend.table_pk default


def _input(call: dict) -> dict:
    return call["variables"]["input"]


# ============================================================ TIPO 1 — request
def test_upsert_poll_create_emits_full_payload(client, backend):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response(
        "allPoll", node_response("allPoll", None)
    )  # ausente → create
    backend.set_response(
        "CreateUpdatePoll", mutation_response("CreateUpdatePoll")
    )

    client.upsert_raw_source_poll(
        "br_x", "tab", latest=datetime.datetime(2026, 6, 1)
    )

    v = _input(backend.mutation_for("CreateUpdatePoll"))
    assert v["rawDataSource"] == RDS
    assert v["latest"] == "2026-06-01T00:00:00"
    assert v["frequency"] == 1
    assert v["entity"] == DAY_ENTITY  # resolvida, não 81f0c890… hardcoded
    assert "id" not in v  # create não envia id


def test_upsert_poll_update_sends_only_id_and_latest(client, backend):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response(
        "allPoll", node_response("allPoll", "poll-9")
    )  # existe → update
    backend.set_response(
        "CreateUpdatePoll", mutation_response("CreateUpdatePoll")
    )

    client.upsert_raw_source_poll(
        "br_x", "tab", latest=datetime.date(2026, 6, 1)
    )

    v = _input(backend.mutation_for("CreateUpdatePoll"))
    assert v == {
        "id": "poll-9",
        "latest": "2026-06-01T00:00:00",  # date-only normalizado p/ DateTime
    }  # não reescreve entity/frequency


def test_upsert_table_update_uses_table_fk_not_rawdatasource(client, backend):
    backend.set_response("allUpdate", node_response("allUpdate", None))
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    client.upsert_table_update("br_x", "tab", latest=datetime.date(2026, 6, 1))

    v = _input(backend.mutation_for("CreateUpdateUpdate"))
    assert v["table"] == TBL_PK
    assert "rawDataSource" not in v
    assert v["entity"] == MONTH_ENTITY


def test_upsert_raw_source_update_uses_rawdatasource_fk(client, backend):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response("allUpdate", node_response("allUpdate", None))
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    client.upsert_raw_source_update(
        "br_x", "tab", latest=datetime.date(2026, 6, 1)
    )

    v = _input(backend.mutation_for("CreateUpdateUpdate"))
    assert v["rawDataSource"] == RDS
    assert "table" not in v


def test_upsert_raw_source_update_never_regresses_latest(client, backend):
    # Tabela com dado mais antigo não pode fazer o latest da fonte voltar.
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response(
        "allUpdate",
        {
            "allUpdate": {
                "items": [{"_id": "upd-9", "latest": "2026-09-01T00:00:00"}]
            }
        },
    )
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    client.upsert_raw_source_update(
        "br_x", "tab", latest=datetime.date(2026, 8, 1)
    )

    writes = backend.calls_matching("CreateUpdateUpdate(input")
    assert not writes, "upsert_raw_source_update regrediu o latest da fonte"


def test_upsert_raw_source_update_writes_when_latest_is_greater(
    client, backend
):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response(
        "allUpdate",
        {
            "allUpdate": {
                "items": [{"_id": "upd-9", "latest": "2026-09-01T00:00:00"}]
            }
        },
    )
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    client.upsert_raw_source_update(
        "br_x", "tab", latest=datetime.date(2026, 10, 1)
    )

    v = _input(backend.mutation_for("CreateUpdateUpdate"))
    assert v["id"] == "upd-9"
    assert v["latest"] == "2026-10-01T00:00:00"


def test_upsert_raw_source_update_skips_write_when_latest_is_equal(
    client, backend
):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response(
        "allUpdate",
        {
            "allUpdate": {
                "items": [{"_id": "upd-9", "latest": "2026-09-01T00:00:00"}]
            }
        },
    )
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    client.upsert_raw_source_update(
        "br_x", "tab", latest=datetime.date(2026, 9, 1)
    )

    writes = backend.calls_matching("CreateUpdateUpdate(input")
    assert not writes, "upsert_raw_source_update regravou um latest igual"


def test_upsert_raw_source_update_preserves_datetime_precision(
    client, backend
):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response(
        "allUpdate",
        {
            "allUpdate": {
                "items": [{"_id": "upd-9", "latest": "2026-09-01T08:00:00"}]
            }
        },
    )
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    client.upsert_raw_source_update(
        "br_x", "tab", latest=datetime.datetime(2026, 9, 1, 14, 0)
    )

    v = _input(backend.mutation_for("CreateUpdateUpdate"))
    assert v["latest"] == "2026-09-01T14:00:00"


def test_upsert_raw_source_update_accepts_iso_week_datetime(client, backend):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response(
        "allUpdate",
        {
            "allUpdate": {
                "items": [{"_id": "upd-9", "latest": "2026-09-28T08:00:00"}]
            }
        },
    )
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    client.upsert_raw_source_update("br_x", "tab", latest="2026-W40T12:00:00")

    v = _input(backend.mutation_for("CreateUpdateUpdate"))
    assert v["latest"] == "2026-09-28T12:00:00"


def test_upsert_raw_source_update_rejects_missing_raw_source(client, backend):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", None)
    )

    with pytest.raises(ValueError, match="RawDataSource não encontrado"):
        client.upsert_raw_source_update(
            "br_x", "tab", latest=datetime.date(2026, 9, 1)
        )

    assert not backend.calls_matching("allUpdate(")


def test_upsert_coverage_datetime_range_passes_dto_fields(client, backend):
    backend.set_response(
        "allDatetimerange", node_response("allDatetimerange", None)
    )
    backend.set_response(
        "CreateUpdateDateTimeRange",
        mutation_response("CreateUpdateDateTimeRange"),
    )

    dto = DateTimeRangeInput(coverage=UUID, endYear=2026, endMonth=6, endDay=1)
    client.upsert_coverage_datetime_range(dto)

    v = _input(backend.mutation_for("CreateUpdateDateTimeRange"))
    assert v["coverage"] == UUID
    assert v["endYear"] == 2026 and v["endMonth"] == 6 and v["endDay"] == 1


def test_upsert_coverage_datetime_range_create_sets_interval(client, backend):
    backend.set_response(
        "allDatetimerange", node_response("allDatetimerange", None)
    )
    backend.set_response(
        "CreateUpdateDateTimeRange",
        mutation_response("CreateUpdateDateTimeRange"),
    )

    dto = DateTimeRangeInput(
        coverage=UUID, startYear=2014, startMonth=1, endYear=2026, endMonth=4
    )
    client.upsert_coverage_datetime_range(dto)

    v = _input(backend.mutation_for("CreateUpdateDateTimeRange"))
    assert v["interval"] == 1
    assert "id" not in v


def test_upsert_coverage_datetime_range_update_keeps_stored_interval(
    client, backend
):
    backend.set_response(
        "allDatetimerange", node_response("allDatetimerange", "dtr-1")
    )
    backend.set_response(
        "CreateUpdateDateTimeRange",
        mutation_response("CreateUpdateDateTimeRange"),
    )

    dto = DateTimeRangeInput(coverage=UUID, endYear=2026, endMonth=6)
    client.upsert_coverage_datetime_range(dto)

    v = _input(backend.mutation_for("CreateUpdateDateTimeRange"))
    assert v["id"] == "dtr-1"
    assert "interval" not in v


def test_write_carries_auth_header(client, backend):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response("allPoll", node_response("allPoll", "poll-9"))
    backend.set_response(
        "CreateUpdatePoll", mutation_response("CreateUpdatePoll")
    )

    client.upsert_raw_source_poll(
        "br_x", "tab", latest=datetime.date(2026, 6, 1)
    )
    assert backend.mutation_for("CreateUpdatePoll")["headers"] == {
        "Authorization": "Bearer tok-fake"
    }


# ================================================= seletor por url (multi-fonte)
API_URL = "https://api.example/data"
HIST_URL = "https://hist.example/frozen"
RDS_API = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
RDS_HIST = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"


def _two_sources() -> dict:
    """Duas fontes ligadas à mesma tabela (uma de API, um histórico congelado)."""
    return {
        "allRawdatasource": {
            "items": [
                {"_id": RDS_API, "url": API_URL},
                {"_id": RDS_HIST, "url": HIST_URL},
            ]
        }
    }


def test_raw_source_id_by_url_selects_matching_source(client, backend):
    # Tabela com 2 fontes; url seleciona exatamente a que casa (não aborta).
    backend.set_response("allRawdatasource", _two_sources())
    assert client._raw_source_id("br_x", "tab", url=HIST_URL) == RDS_HIST
    assert client._raw_source_id("br_x", "tab", url=API_URL) == RDS_API


def test_raw_source_id_by_url_raises_when_no_match(client, backend):
    backend.set_response("allRawdatasource", _two_sources())
    with pytest.raises(ValueError, match="exatamente uma fonte com url"):
        client._raw_source_id("br_x", "tab", url="https://nao.existe/aqui")


def test_raw_source_id_by_url_raises_when_multiple_match(client, backend):
    # Duas fontes com a MESMA url → ambíguo → aborta (mirror de R19).
    backend.set_response(
        "allRawdatasource",
        {
            "allRawdatasource": {
                "items": [
                    {"_id": RDS_API, "url": HIST_URL},
                    {"_id": RDS_HIST, "url": HIST_URL},
                ]
            }
        },
    )
    with pytest.raises(ValueError, match="exatamente uma fonte com url"):
        client._raw_source_id("br_x", "tab", url=HIST_URL)


def test_upsert_poll_by_url_targets_the_matching_source(client, backend):
    # A ponta a ponta: a url resolve a fonte histórica e esse id vai para a
    # mutation Poll, mesmo com 2 fontes ligadas (url=None abortaria — vide R19).
    backend.set_response("allRawdatasource", _two_sources())
    backend.set_response("allPoll", node_response("allPoll", None))  # create
    backend.set_response(
        "CreateUpdatePoll", mutation_response("CreateUpdatePoll")
    )

    client.upsert_raw_source_poll(
        "br_x", "tab", latest=datetime.date(2026, 6, 1), url=HIST_URL
    )

    v = _input(backend.mutation_for("CreateUpdatePoll"))
    assert v["rawDataSource"] == RDS_HIST  # a fonte histórica, não a de API


# ============================================================ TIPO 2 — response
def test_query_id_rejects_multiple_nodes(client, backend):  # R19
    # _raw_source_id → _query_id("allRawdatasource", ...); 2 nós devem abortar.
    backend.set_response(
        "allRawdatasource",
        {"allRawdatasource": {"items": [{"_id": "a"}, {"_id": "b"}]}},
    )
    with pytest.raises(ValueError, match="mais de um"):
        client.upsert_raw_source_poll(
            "br_x", "tab", latest=datetime.date(2026, 6, 1)
        )


def test_missing_update_returns_none(client, backend):
    backend.set_response("allUpdate", node_response("allUpdate", None))
    assert client.get_table_update_latest("br_x", "tab") is None


def test_update_latest_parsed_to_date(client, backend):
    backend.set_response(
        "allUpdate",
        {
            "allUpdate": {
                "items": [{"id": "u:1", "latest": "2026-06-01T10:00:00"}]
            }
        },
    )
    assert client.get_table_update_latest("br_x", "tab") == datetime.date(
        2026, 6, 1
    )


def _table_latest(client, backend, latest):
    backend.set_response(
        "allUpdate",
        {"allUpdate": {"items": [{"id": "u:1", "latest": latest}]}},
    )
    return client.get_table_update_latest("br_x", "tab")


def test_update_latest_date_is_taken_in_brasilia(client, backend):
    # 22:40 de Brasília em 14/12 é 01:40 UTC de 15/12: a data é 14/12.
    assert _table_latest(
        client, backend, "2026-12-15T01:40:00+00:00"
    ) == datetime.date(2026, 12, 14)


def test_update_latest_daytime_keeps_the_same_date(client, backend):
    assert _table_latest(
        client, backend, "2026-12-14T17:25:52.384+00:00"
    ) == datetime.date(2026, 12, 14)


def test_update_latest_date_only_source_update_keeps_its_date(client, backend):
    # Update da fonte gravado como data (meia-noite de Brasília = 03:00 UTC).
    assert _table_latest(
        client, backend, "2026-12-01T03:00:00+00:00"
    ) == datetime.date(2026, 12, 1)


def test_table_status_returns_slug(client, backend):
    backend.set_response(
        "allTable",
        {"allTable": {"items": [{"status": {"slug": "published"}}]}},
    )
    assert client.get_table_status("br_x", "tab") == "published"


def test_missing_table_status_returns_none(client, backend):
    backend.set_response("allTable", {"allTable": {"items": []}})
    assert client.get_table_status("br_x", "tab") is None


def test_table_without_status_raises_clear_error(client, backend):
    backend.set_response(
        "allTable", {"allTable": {"items": [{"status": None}]}}
    )
    with pytest.raises(ValueError, match=r"br_x\.tab está sem status"):
        client.get_table_status("br_x", "tab")


def test_coverage_max_date_none_when_no_coverage(client, backend):
    backend.set_response("allCoverage", {"allCoverage": {"items": []}})
    assert client.get_coverage_max_date("br_x", "tab") is None


def test_coverage_max_date_picks_max_across_ranges(client, backend):
    # free termina em 2025-11, pro termina em 2026-05 — o maior dos dois vence.
    backend.set_response(
        "allCoverage",
        {
            "allCoverage": {
                "items": [
                    {
                        "datetimeRanges": {
                            "items": [
                                {
                                    "endYear": 2025,
                                    "endMonth": 11,
                                    "endDay": None,
                                }
                            ]
                        }
                    },
                    {
                        "datetimeRanges": {
                            "items": [
                                {
                                    "endYear": 2026,
                                    "endMonth": 5,
                                    "endDay": None,
                                }
                            ]
                        }
                    },
                ]
            }
        },
    )
    assert client.get_coverage_max_date("br_x", "tab") == datetime.date(
        2026, 5, 1
    )


def test_coverage_max_date_defaults_missing_month_day_to_one(client, backend):
    # Cobertura anual (só endYear) não deve quebrar — mês/dia default para 1.
    backend.set_response(
        "allCoverage",
        {
            "allCoverage": {
                "items": [
                    {
                        "datetimeRanges": {
                            "items": [
                                {
                                    "endYear": 2025,
                                    "endMonth": None,
                                    "endDay": None,
                                }
                            ]
                        }
                    }
                ]
            }
        },
    )
    assert client.get_coverage_max_date("br_x", "tab") == datetime.date(
        2025, 1, 1
    )


def test_mutation_errors_raise(client, backend):
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", RDS)
    )
    backend.set_response("allPoll", node_response("allPoll", "poll-9"))
    backend.set_response(
        "CreateUpdatePoll",
        mutation_response(
            "CreateUpdatePoll",
            errors=[{"field": "latest", "messages": ["inválido"]}],
        ),
    )
    with pytest.raises(BackendMutationError):
        client.upsert_raw_source_poll(
            "br_x", "tab", latest=datetime.date(2026, 6, 1)
        )


# ============================================================ TIPO 3 — auth cache
def test_token_authenticated_once_per_instance(monkeypatch):
    monkeypatch.setattr(
        "pipelines.utils.metadata.client.get_credentials_from_secret",
        lambda secret_path: {"email": "e", "password": "p"},
    )
    backend = RecordingBackend()
    backend.set_response("tokenAuth", {"tokenAuth": {"token": "live-token"}})
    backend.set_response(
        "allRawdatasource", node_response("allRawdatasource", "rds-1")
    )
    backend.set_response("allPoll", node_response("allPoll", "poll-9"))
    backend.set_response("allUpdate", node_response("allUpdate", "upd-9"))
    backend.set_response(
        "CreateUpdatePoll", mutation_response("CreateUpdatePoll")
    )
    backend.set_response(
        "CreateUpdateUpdate", mutation_response("CreateUpdateUpdate")
    )

    # pyrefly: ignore [bad-argument-type]
    client = MetadataClient(env="dev", backend=backend)
    client.upsert_raw_source_poll(
        "br_x", "tab", latest=datetime.date(2026, 6, 1)
    )
    client.upsert_raw_source_update(
        "br_x", "tab", latest=datetime.date(2026, 6, 1)
    )

    token_calls = [c for c in backend.calls if "tokenAuth" in c["query"]]
    assert (
        len(token_calls) == 1
    )  # §1.6: o código antigo re-autenticava por mutation


def test_invalid_env_rejected():
    with pytest.raises(ValueError, match="env inválido"):
        # pyrefly: ignore [bad-argument-type]
        MetadataClient(env="production")
