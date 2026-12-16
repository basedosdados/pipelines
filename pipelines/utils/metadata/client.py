"""
MetadataClient — camada de transporte da interação com o backend da BD.

Cliente único para os recursos do backend que as pipelines escrevem e leem:
`Coverage.DateTimeRange`, `Update` (FK Table e FK RawDataSource) e `Poll` (FK
RawDataSource). Concentra toda a costura de GraphQL num só lugar:

- uma instância por flow, parametrizada por `env` (dev/staging/prod) — sem URL
  hardcoded;
- autentica uma vez e reaproveita o token em todas as mutations;
- resolve `Entity` dinamicamente pelo slug, em vez de UUIDs embutidos no código;
- verifica o campo `errors` de cada mutation e levanta `BackendMutationError`;
- todo GraphQL passa por `self._backend`, injetável nos testes.

Não conhece regra de negócio: recebe DTOs já validados (`dto.py`) e os envia.
"""

from __future__ import annotations

import datetime
from typing import Literal
from zoneinfo import ZoneInfo

import basedosdados as bd

from pipelines.constants import constants
from pipelines.utils.metadata.dto import (
    DateTimeRangeInput,
    PollInput,
    RawSourceUpdateInput,
    TableUpdateInput,
    _to_iso8601,
)
from pipelines.utils.utils import log
from pipelines.utils.vault import get_credentials_from_secret

_API_URL_BY_ENV = {
    "prod": constants.API_URL.value["prod"],
    "staging": constants.API_URL.value["staging"],
    # `dev` escreve no backend de staging (API_URL não tem chave 'dev').
    "dev": constants.API_URL.value["staging"],
}


class BackendMutationError(RuntimeError):
    """Mutation GraphQL retornou `errors` não-vazio."""

    def __init__(self, mutation_class: str, errors: object):
        super().__init__(f"{mutation_class} falhou: {errors}")
        self.mutation_class = mutation_class
        self.errors = errors


_FUSO_BRASILIA = ZoneInfo("America/Sao_Paulo")


def _datetime_in_brasilia(latest: str) -> datetime.datetime:
    """Instante de `Update.latest` no horário de Brasília.

    O backend devolve o instante em UTC. Pegar os 10 primeiros caracteres dava
    a data em UTC: uma carga às 22h de Brasília do dia D virava D+1, e a
    publicação da fonte em D+1 empatava e não era carregada. As datas das
    fontes e o calendário da equipe são de Brasília, então a conversão sai
    daqui. Um valor sem fuso é lido como está. O datetime (e não só a data)
    preserva a precisão que o guarda de regressão de `upsert_raw_source_update`
    compara.
    """
    try:
        instant = datetime.datetime.fromisoformat(
            latest.replace("Z", "+00:00")
        )
    except ValueError:
        return datetime.datetime.strptime(latest[:10], "%Y-%m-%d")
    if instant.tzinfo is None:
        return instant
    return instant.astimezone(_FUSO_BRASILIA)


class MetadataClient:
    def __init__(
        self,
        env: Literal["dev", "prod", "staging"] = "dev",
        billing_project: str | None = None,
        *,
        backend: bd.Backend | None = None,
        entity_ids: dict[str, str] | None = None,
    ):
        if env not in _API_URL_BY_ENV:
            raise ValueError(f"env inválido: {env!r}. Use dev/prod/staging.")
        self.env = env
        self.billing_project = billing_project
        self._backend = backend or bd.Backend(graphql_url=_API_URL_BY_ENV[env])
        self._token: str | None = None
        self._entity_ids: dict[str, str] = dict(entity_ids or {})

    # ----------------------------------------------------------------- transporte
    def _execute(
        self,
        query: str,
        variables: dict | None = None,
        headers: dict | None = None,
    ):
        """Costura única de GraphQL. Os testes substituem `self._backend`."""
        return self._backend._execute_query(
            query, variables=variables or {}, headers=headers
        )

    def _query_id(
        self, query_class: str, query_parameters: dict
    ) -> str | None:
        """Resolve no máximo um nó para os parâmetros dados e devolve seu `_id`
        (ou None). Levanta se a query casar mais de um objeto."""
        _filter = ", ".join(query_parameters)
        keys = [p.replace("$", "").split(":")[0] for p in query_parameters]
        values = list(query_parameters.values())
        _input = ", ".join(f"{k}:${k}" for k in keys)
        query = (
            f"query({_filter}) {{ {query_class}({_input}) "
            f"{{ edges {{ node {{ _id }} }} }} }}"
        )
        variables = dict(zip(keys, values, strict=False))
        response = self._execute(query, variables)
        nodes = response[query_class]["items"]
        if len(nodes) > 1:
            raise ValueError(
                f"{query_class}: mais de um nó encontrado para {variables}; "
                "refine os parâmetros para retornar um único objeto."
            )
        if not nodes:
            return None
        return nodes[0]["_id"]

    def _mutate(self, mutation_class: str, payload: dict) -> str:
        """Executa uma mutation `CreateUpdate*` com token cacheado e checagem do
        campo `errors`; devolve o id do nó criado/atualizado."""
        _classe = mutation_class.replace("CreateUpdate", "").lower()
        query = f"""
            mutation($input: {mutation_class}Input!) {{
                {mutation_class}(input: $input) {{
                    errors {{ field, messages }},
                    clientMutationId,
                    {_classe} {{ id }}
                }}
            }}
        """
        response = self._execute(
            query, {"input": payload}, self._auth_headers()
        )
        result = response[mutation_class]
        if result.get("errors"):
            raise BackendMutationError(mutation_class, result["errors"])
        node_id = result[_classe]["id"]
        return node_id.split(":")[1] if ":" in node_id else node_id

    # ---------------------------------------------------------------------- auth
    def _authenticate(self) -> str:
        if self._token is None:
            self._token = self._fetch_token()
        return self._token

    def _auth_headers(self) -> dict:
        return {"Authorization": f"Bearer {self._authenticate()}"}

    def _fetch_token(self) -> str:
        cred_mode = "prod" if self.env == "prod" else "staging"
        credentials = get_credentials_from_secret(
            secret_path=f"api_user_{cred_mode}"
        )
        mutation = """
            mutation ($email: String!, $password: String!) {
                tokenAuth(email: $email, password: $password) { token }
            }
        """
        response = self._execute(
            mutation,
            {
                "email": credentials["email"],
                "password": credentials["password"],
            },
        )
        return response["tokenAuth"]["token"]

    def _entity_id(self, kind: Literal["day", "month"]) -> str:
        """Resolve o id da `Entity` pelo slug.

        Em produção o id é buscado no backend (`allEntity`) e cacheado. Nos
        testes unitários o id é injetado via `entity_ids=` no construtor.
        """
        if kind in self._entity_ids:
            return self._entity_ids[kind]
        resolved = self._query_id("allEntity", {"$slug: String": kind})
        if not resolved:
            raise ValueError(
                f"Entity slug {kind!r} não encontrada no backend."
            )
        self._entity_ids[kind] = resolved
        return resolved

    # --------------------------------------------------------------- resolvers
    def get_table_id(self, dataset_id: str, table_id: str) -> str:
        # pyrefly: ignore [bad-return]
        return self._backend._get_table_id_from_name(
            gcp_dataset_id=dataset_id, gcp_table_id=table_id
        )

    def get_coverage_spec_raw(
        self, dataset_id: str, table_id: str
    ) -> dict | None:
        """Busca `coverageSpec(datasetId, tableId)` no backend — ver
        `pipelines.utils.metadata.coverage.coverage_from_backend` pra
        receber isso já validado num `CoverageSpec`.

        Resolve por `gcp_dataset_id`/`gcp_table_id` (não pelo PK da `Table`),
        então usa os mesmos identificadores que `get_table_id` recebe.

        Returns:
            Dict no shape `{"tier": ..., "dateColumnKind": ..., "coverageColumns":
            [{"name": ..., "entity": ...}, ...]}`, ou `None` se o backend não
            achar nenhum `CloudTable` com esse `dataset_id`/`table_id`.
        """
        query = """
            query($datasetId: String!, $tableId: String!) {
                coverageSpec(datasetId: $datasetId, tableId: $tableId) {
                    tier
                    dateColumnKind
                    coverageColumns { name entity }
                }
            }
        """
        response = self._execute(
            query, {"datasetId": dataset_id, "tableId": table_id}
        )
        spec = response["coverageSpec"]
        if spec is None:
            return None
        return {
            "tier": spec["tier"],
            "date_column_kind": spec["dateColumnKind"],
            "coverage_columns": spec["coverageColumns"],
        }

    def _raw_source_id(
        self, dataset_id: str, table_id: str, url: str | None = None
    ) -> str | None:
        """Resolve o `_id` do `RawDataSource` ligado à tabela.

        Com `url=None` (padrão) delega ao `_query_id`: devolve o único nó (ou
        `None`) e levanta se a tabela tiver mais de uma fonte — comportamento
        inalterado. Com `url` informado, busca todas as fontes da tabela e
        filtra localmente pela URL exata, exigindo casar exatamente uma (o
        backend não expõe filtro por `url`)."""
        table_pk = self.get_table_id(dataset_id, table_id)
        if url is None:
            return self._query_id(
                "allRawdatasource", {"$tables_Id: ID": table_pk}
            )
        query = (
            "query($tables_Id: ID) { allRawdatasource(tables_Id: $tables_Id) "
            "{ edges { node { _id, url } } } }"
        )
        response = self._execute(query, {"tables_Id": table_pk})
        items = response["allRawdatasource"]["items"]
        matches = [item for item in items if item.get("url") == url]
        if len(matches) != 1:
            raise ValueError(
                f"allRawdatasource: esperava exatamente uma fonte com "
                f"url={url!r} para {{'tables_Id': {table_pk}}}, encontrei "
                f"{len(matches)}; verifique a url informada."
            )
        return matches[0]["_id"]

    # ------------------------------------------------------------------ leitura
    def get_table_status(self, dataset_id: str, table_id: str) -> str | None:
        """Lê o slug do status da tabela no backend.

        Returns:
            O slug do status, ou `None` se a tabela não existe no backend.

        Raises:
            ValueError: se a tabela existe mas está sem status. Sem essa
                checagem, o acesso a `status["slug"]` quebrava com um
                `TypeError` que não diz qual é o problema.
        """
        table_pk = self.get_table_id(dataset_id, table_id)
        query = """query($table_id: ID) {
            allTable(id: $table_id) { edges { node { status { slug } } } }
        }"""
        response = self._execute(query, {"table_id": table_pk})
        nodes = response["allTable"]["items"]
        if not nodes:
            return None
        status = nodes[0].get("status")
        if status is None:
            raise ValueError(
                f"A tabela {dataset_id}.{table_id} está sem status no backend. "
                "Defina o status da tabela (por exemplo, 'published' ou "
                "'under_review') no admin do backend e rode de novo."
            )
        return status["slug"]

    def get_coverage_ids(self, dataset_id: str, table_id: str):
        """Lê os ids de Coverage free (is_closed=False) e pro (is_closed=True) e
        devolve um `policy.CoverageIds`. A validação de topologia fica a cargo da
        policy, não aqui.
        """
        from pipelines.utils.metadata.policy import CoverageIds

        table_pk = self.get_table_id(dataset_id, table_id)
        pro = self._query_id(
            "allCoverage",
            {"$table_Id: ID": table_pk, "$isClosed: Boolean": True},
        )
        free = self._query_id(
            "allCoverage",
            {"$table_Id: ID": table_pk, "$isClosed: Boolean": False},
        )
        return CoverageIds(free=free, pro=pro)

    def get_table_update_latest(
        self, dataset_id: str, table_id: str
    ) -> datetime.date | None:
        """Lê o campo `latest` do `Update` vinculado à `Table`."""
        table_pk = self.get_table_id(dataset_id, table_id)
        latest = self._read_update_latest(
            "$table_Id: ID", table_pk, "table_Id"
        )
        return latest.date() if latest is not None else None

    def get_coverage_max_date(
        self, dataset_id: str, table_id: str
    ) -> datetime.date | None:
        """Lê a cobertura real (`Coverage.DateTimeRange`) e devolve o maior
        `end` entre todas as faixas (free + pro). `None` se a tabela não tiver
        nenhuma `Coverage.DateTimeRange` cadastrada.

        Contraparte de `get_table_update_latest`: enquanto aquele lê um
        timestamp de execução, este lê a competência de dados mais recente
        que a tabela realmente cobre — a base de comparação usada pelo
        `compare_against="coverage"` de `poll_source_for_update`.
        """
        table_pk = self.get_table_id(dataset_id, table_id)
        query = """query($table_Id: ID) {
            allCoverage(table_Id: $table_Id) {
                edges { node { datetimeRanges {
                    edges { node { endYear endMonth endDay } }
                } } }
            }
        }"""
        response = self._execute(query, {"table_Id": table_pk})
        end_dates = []
        for coverage in response["allCoverage"]["items"]:
            for dtr in coverage["datetimeRanges"]["items"]:
                year, month, day = (
                    dtr["endYear"],
                    dtr["endMonth"],
                    dtr["endDay"],
                )
                if year is None:
                    continue
                end_dates.append(datetime.date(year, month or 1, day or 1))
        return max(end_dates) if end_dates else None

    def get_raw_source_update_latest(
        self, dataset_id: str, table_id: str, url: str | None = None
    ) -> datetime.date | None:
        """Lê o campo `latest` do `Update` vinculado ao `RawDataSource`.

        `url` seleciona a fonte específica (por URL exata) quando a tabela tem
        mais de uma fonte ligada; `None` (padrão) mantém o comportamento de
        fonte única."""
        rds_id = self._raw_source_id(dataset_id, table_id, url=url)
        if rds_id is None:
            return None
        latest = self._read_update_latest(
            "$rawDataSource_Id: ID", rds_id, "rawDataSource_Id"
        )
        return latest.date() if latest is not None else None

    def _read_update_latest(
        self, filter_decl: str, value: str, field: str
    ) -> datetime.datetime | None:
        query = f"""query({filter_decl}) {{
            allUpdate({field}: ${field}) {{ edges {{ node {{ id, latest }} }} }}
        }}"""
        response = self._execute(query, {field: value})
        nodes = response["allUpdate"]["items"]
        if not nodes or not nodes[0].get("latest"):
            return None
        return _datetime_in_brasilia(nodes[0]["latest"])

    # ------------------------------------------------------ escrita (1 por entidade)
    def upsert_raw_source_poll(
        self, dataset_id: str, table_id: str, *, latest, url: str | None = None
    ) -> str:
        """Cria/atualiza o `Poll` ligado ao `RawDataSource`.

        `url` seleciona a fonte específica (por URL exata) quando a tabela tem
        mais de uma fonte ligada; `None` (padrão) mantém o comportamento de
        fonte única."""
        rds_id = self._raw_source_id(dataset_id, table_id, url=url)
        existing = self._query_id("allPoll", {"$rawDataSource_Id: ID": rds_id})
        if existing:
            return self._mutate(
                "CreateUpdatePoll",
                {"id": existing, "latest": _to_iso8601(latest)},
            )
        dto = PollInput(
            # pyrefly: ignore [bad-argument-type]
            rawDataSource=rds_id,
            latest=latest,
            entity=self._entity_id("day"),
        )
        return self._mutate("CreateUpdatePoll", dto.model_dump())

    def upsert_raw_source_update(
        self, dataset_id: str, table_id: str, *, latest, url: str | None = None
    ) -> str:
        """Cria/atualiza o `Update` ligado ao `RawDataSource`.

        `url` seleciona a fonte específica (por URL exata) quando a tabela tem
        mais de uma fonte ligada; `None` (padrão) mantém o comportamento de
        fonte única."""
        rds_id = self._raw_source_id(dataset_id, table_id, url=url)
        if rds_id is None:
            raise ValueError(
                f"RawDataSource não encontrado para {dataset_id}.{table_id}"
            )
        latest_iso = _to_iso8601(latest)
        existing = self._query_id(
            "allUpdate", {"$rawDataSource_Id: ID": rds_id}
        )
        if existing:
            # O Update da fonte é o máximo entre as tabelas que a usam: uma
            # tabela com dado mais antigo não pode fazê-lo regredir.
            current = self._read_update_latest(
                "$rawDataSource_Id: ID", rds_id, "rawDataSource_Id"
            )
            new = datetime.datetime.fromisoformat(latest_iso)
            if current is not None and new <= current:
                log(
                    f"RawDataSource.Update não alterado: {new} não é maior "
                    f"que o latest atual {current} ({dataset_id}.{table_id})"
                )
                return existing
            return self._mutate(
                "CreateUpdateUpdate",
                {"id": existing, "latest": latest_iso},
            )
        dto = RawSourceUpdateInput(
            # pyrefly: ignore [bad-argument-type]
            rawDataSource=rds_id,
            latest=latest,
            frequency=1,
            entity=self._entity_id("month"),
        )
        return self._mutate(
            "CreateUpdateUpdate", dto.model_dump(exclude_none=True)
        )

    def upsert_table_update(
        self, dataset_id: str, table_id: str, *, latest
    ) -> str:
        """Cria/atualiza o `Update` ligado à `Table`."""
        table_pk = self.get_table_id(dataset_id, table_id)
        existing = self._query_id("allUpdate", {"$table_Id: ID": table_pk})
        if existing:
            return self._mutate(
                "CreateUpdateUpdate",
                {"id": existing, "latest": _to_iso8601(latest)},
            )
        dto = TableUpdateInput(
            table=table_pk,
            latest=latest,
            frequency=1,
            entity=self._entity_id("month"),
        )
        return self._mutate(
            "CreateUpdateUpdate", dto.model_dump(exclude_none=True)
        )

    def upsert_coverage_datetime_range(self, dto: DateTimeRangeInput) -> str:
        """Cria/atualiza um `Coverage.DateTimeRange` a partir de um DTO validado."""
        existing = self._query_id(
            "allDatetimerange", {"$coverage_Id: ID": dto.coverage}
        )
        payload = dto.model_dump(exclude_none=True)
        if existing:
            payload["id"] = existing
        else:
            # Um range novo sem `interval` é recusado pelo backend ("Interval
            # must exist in ranges with start and end dates"). Tabelas cujo
            # range foi semeado no registro nunca caíam aqui; uma tabela
            # part_bdpro registrada sem range (o correto, para não declarar a
            # janela paga como gratuita) cai na primeira materialização.
            payload.setdefault("interval", 1)
        return self._mutate("CreateUpdateDateTimeRange", payload)

    # ------------------------------------------------------------------ limpeza
    def clean_dangling_flow_schedules(self, flow_names: list[str]) -> int:
        """Remove no backend o `DisabledFlowSchedule` de deployments já
        deletados do Prefect -- outra metade da limpeza de órfãos (issue
        #2155), chamada por
        `clean_orphaned_deployments.tasks._clean_backend_dangling_schedules`
        logo depois de deletar cada deployment de verdade.

        Args:
            flow_names: Nomes de deployment confirmados deletados do
                Prefect (mesmo valor de `DisabledFlowSchedule.flow_name`
                no backend).

        Returns:
            Quantidade de linhas removidas.
        """
        mutation = """
            mutation($flowNames: [String]!) {
                cleanDanglingFlowSchedules(flowNames: $flowNames) {
                    ok
                    removed
                    errors
                }
            }
        """
        response = self._execute(
            mutation, {"flowNames": flow_names}, self._auth_headers()
        )
        result = response["cleanDanglingFlowSchedules"]
        if not result["ok"]:
            raise BackendMutationError(
                "CleanDanglingFlowSchedules", result["errors"]
            )
        return result["removed"]
