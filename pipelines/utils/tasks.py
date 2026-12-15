"""
Tasks compartilhadas — Prefect 3.
"""

import json
from pathlib import Path
from time import sleep
from typing import Any

import basedosdados as bd
from basedosdados.download.download import _google_client
from dbt.cli.main import dbtRunner
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from google.cloud.bigquery import TableReference
from prefect import task
from prefect.client.schemas.objects import State, TaskRun
from prefect.states import Completed

from pipelines.utils.gcs import DBTArtifactUploader, dump_header
from pipelines.utils.schema_check import (
    Column,
    SchemaCheckResult,
    SchemaMismatchError,
    StagingSchema,
    UploadSchema,
    check,
    schema_title,
)
from pipelines.utils.utils import bq_safe_column_name, log
from pipelines.utils.vault import get_credentials_from_secret

# ──────────────────────────────────────────────────────────────────────────────
# Vault
# ──────────────────────────────────────────────────────────────────────────────


@task(retries=3, retry_delay_seconds=10)
def get_credentials(secret_path: str) -> dict:
    """Retorna credenciais do Vault para o caminho informado."""
    return get_credentials_from_secret(secret_path)


# ──────────────────────────────────────────────────────────────────────────────
# Flow run
# ──────────────────────────────────────────────────────────────────────────────


@task
def rename_flow_run_dataset_table(
    prefix: str, dataset_id: str, table_id: str
) -> None:
    """Renomeia o flow run na UI do Prefect com o padrão '<prefix><dataset_id>.<table_id>'.

    É síncrona de propósito: todos os flows que a chamam são síncronos, e uma
    task `async` chamada de um flow síncrono só devolve uma coroutine que
    ninguém aguarda — a task nunca executa.

    Args:
        prefix: Prefixo do nome, por exemplo `"Dump: "`.
        dataset_id: ID do dataset.
        table_id: ID da tabela.
    """
    from prefect.client.orchestration import get_client
    from prefect.runtime import flow_run as flow_run_ctx

    with get_client(sync_client=True) as client:
        client.update_flow_run(
            flow_run_id=flow_run_ctx.id,
            name=f"{prefix}{dataset_id}.{table_id}",
        )


# ──────────────────────────────────────────────────────────────────────────────
# Upload GCS
# ──────────────────────────────────────────────────────────────────────────────


def _check_staging(
    tb: bd.Table, data_path: str | Path, source_format: str, overwrite: bool
) -> tuple[SchemaCheckResult, bigquery.Table] | None:
    """
    Compara o schema da tabela em staging, no BigQuery ao schema definido pelo
    arquivo arquivo local a ser subido no GCS (parquet ou csv).
    As classes StagingSchema e UploadSchema são usadas para representar cada um
    e o resultado é um objeto SchemaCheckResult, com diferenças de nome e tipo de
    colunas e a lista de colunas adicionadas.

        Args: tb: tabela `basedosdados` representando a tabela no BigQuery.
            data_path: arquivo ou diretório com os dados que serão carregados.
            source_format: `"csv"` ou `"parquet"`.
            overwrite: indicador de operação de sobrescrita.
    """
    client = tb.client["bigquery_staging"]
    try:
        table = client.get_table(tb.table_full_name["staging"])
    except NotFound:
        return None  # primeiro upload: nada a comparar
    print("Check staging")
    result = check(
        StagingSchema.from_table(table),
        UploadSchema.from_files(data_path, source_format),
        source_format,
        overwrite=overwrite,
    )
    return result, table


def _retry_unless_schema_mismatch(
    task: Any, task_run: TaskRun, state: State
) -> bool:
    """Não retenta divergência de schema: repetir não a resolve.

    Qualquer outra falha, inclusive da própria checagem, é retentada.
    """
    error = state.result(raise_on_failure=False)
    return not isinstance(error, SchemaMismatchError)


def _sync_staging_schema(
    tb: bd.Table,
    table: bigquery.Table | None = None,
    incoming: tuple[Column, ...] | None = None,
    data_sample_path: str | Path | None = None,
    source_format: str | None = None,
) -> None:
    """Adiciona ao schema da staging as colunas que a fonte passou a trazer.

    Em `dump_mode="append"` a tabela de staging só é criada quando ainda não
    existe, então seu schema fica congelado na criação. Quando a fonte ganha uma
    coluna, o arquivo novo a traz mas a definição da tabela externa não, e o dbt
    quebra com `Unrecognized name` na primeira materialização seguinte.

    A definição é alterada no lugar, pela API do BigQuery. O prefixo do GCS não é
    tocado: recriar a tabela ou chamar `Storage.delete_table` apagaria todo o
    histórico já carregado.

    A operação é aditiva por decisão — só acrescenta colunas ausentes, nunca
    remove nem reordena. Um arquivo parcial ou uma carga de um período só não
    pode encolher o schema de uma tabela histórica.

    As colunas chegam de `SchemaCheckResult.added_columns`, já com o nome
    normalizado por `bq_safe_column_name` e comparadas com a staging. O tipo é
    o do arquivo (Parquet); em CSV não há tipo e a coluna é `STRING`.

    Args:
        tb: tabela `basedosdados` já instanciada, apontando para a staging.
        table: `bigquery.Table` lido por `_check_staging`.
        incoming: colunas do upload ausentes na staging.
        data_sample_path: arquivo de amostra já resolvido por `dump_header`
            (não o dado bruto — o chamador resolve `dump_header` antes).
        source_format: formato real já resolvido por `dump_header`
            (`"csv"` ou `"parquet"`).
    """
    # O cliente da lib é quem criou a tabela externa e escreve no prefixo. Abrir
    # um `bigquery.Client` aqui cairia no ADC do pod, sem permissão de update.
    client = tb.client["bigquery_staging"]

    if table is None:
        table = client.get_table(tb.table_full_name["staging"])

    if incoming is None:
        # Sem a checagem (ex.: promoção parcial em `build_and_promote`): as
        # colunas novas saem do header, comparadas com a staging.
        if data_sample_path is None or source_format is None:
            raise ValueError(
                "Sem `incoming`, informe `data_sample_path` e `source_format`."
            )
        header_fields = tb._load_staging_schema_from_data(
            data_sample_path=data_sample_path, source_format=source_format
        )
        current = {bq_safe_column_name(field.name) for field in table.schema}
        new_fields = [
            bigquery.SchemaField(
                name=bq_safe_column_name(field.name),
                field_type=field.field_type,
            )
            for field in header_fields
            if bq_safe_column_name(field.name) not in current
        ]
    else:
        new_fields = [
            bigquery.SchemaField(
                name=c.name, field_type=c.data_type or "STRING"
            )
            for c in incoming
        ]

    if not new_fields:
        return

    # O schema da tabela externa vive em `table.schema`; o do
    # `external_data_configuration` fica vazio nas tabelas criadas pela lib.
    # Arquivos antigos, sem a coluna, passam a devolver NULL para ela.
    table.schema = list(table.schema) + new_fields
    client.update_table(table, ["schema"])

    print(
        "Colunas novas na fonte adicionadas ao schema da staging: "
        + ", ".join(field.name for field in new_fields)
    )


def _upload_to_gcs(
    data_path: str | Path,
    dataset_id: str,
    table_id: str,
    bucket_name: str,
    dump_mode: str = "append",
) -> tuple[SchemaCheckResult | None, str]:
    """Sobe os dados para a staging, checando o schema antes de alterar algo.

    Returns:
        `(result, source_format)`: o resultado da checagem (`None` quando não
        houve comparação, isto é, no primeiro upload) e o formato detectado
        por `dump_header`.
    """
    # Valida antes de qualquer efeito colateral
    if dump_mode not in ("append", "overwrite"):
        raise ValueError(
            f"dump_mode inválido: {dump_mode!r}. Use 'append' ou 'overwrite'."
        )

    # billing_project_id casado com o bucket: a SA do pod tem
    # serviceusage.services.use apenas no próprio projeto; o default
    # basedosdados-staging da lib dispara 403 em blob.exists().
    billing_project_id = bucket_name
    tb = bd.Table(
        dataset_id=dataset_id,
        table_id=table_id,
        bucket_name=bucket_name,
        billing_project_id=billing_project_id,
    )
    st = bd.Storage(
        dataset_id=dataset_id,
        table_id=table_id,
        bucket_name=bucket_name,
        billing_project_id=billing_project_id,
    )
    storage_link = (
        f"https://console.cloud.google.com/storage/browser/"
        f"{bucket_name}/staging/{dataset_id}/{table_id}"
    )
    header_path, source_format = dump_header(data_path=data_path)
    title = schema_title(dataset_id, table_id, source_format, dump_mode)
    result = None
    if dump_mode == "append":
        if not tb.table_exists(mode="staging"):
            tb.create(
                path=header_path,
                if_storage_data_exists="replace",
                if_table_exists="replace",
                source_format=source_format,
            )
            st.delete_table(
                mode="staging", bucket_name=bucket_name, not_found_ok=True
            )
            print(
                f"Tabela criada: {tb.table_full_name['staging']}\n{storage_link}"
            )
        else:
            print(f"Tabela já existe: {tb.table_full_name['staging']}")
            checked = _check_staging(
                tb=tb,
                data_path=data_path,
                source_format=source_format,
                overwrite=False,
            )
            if checked is None:
                raise RuntimeError(
                    "Staging deixou de existir durante a checagem de schema "
                    "— upload abortado."
                )
            result, table = checked
            # Antes de alterar a staging ou o bucket.
            result.raise_if_errors(title)
            _sync_staging_schema(
                tb=tb, table=table, incoming=result.added_columns
            )

    else:  # overwrite
        if tb.table_exists(mode="staging"):
            # O schema antigo é lido antes da deleção.
            checked = _check_staging(
                tb=tb,
                data_path=data_path,
                source_format=source_format,
                overwrite=True,
            )
            result = checked[0] if checked else None
            st.delete_table(
                mode="staging", bucket_name=bucket_name, not_found_ok=True
            )
            # mode="staging", NUNCA mode="all": `all` apaga também a tabela
            # materializada de prod. O `bd.Table` monta os nomes das tabelas
            # pelo config do pod, não pelo `bucket_name`: no pool de prod, até
            # a etapa de dev (bucket basedosdados-dev) apagaria
            # `basedosdados.<dataset>.<tabela>`. Ver #2296.
            tb.delete(mode="staging")
            print(f"Tabela anterior removida: {tb.table_full_name['staging']}")
        tb.create(
            path=header_path,
            if_storage_data_exists="replace",
            if_table_exists="replace",
            source_format=source_format,
        )
        st.delete_table(
            mode="staging", bucket_name=bucket_name, not_found_ok=True
        )
        print(
            f"Tabela recriada: {tb.table_full_name['staging']}\n{storage_link}"
        )

    if not tb.table_exists(mode="staging"):
        raise RuntimeError(
            "Tabela não existe em staging após criação — upload abortado."
        )

    st.upload(path=data_path, mode="staging", if_exists="replace")
    print(
        f"Upload concluído: gs://{bucket_name}/staging/{dataset_id}/{table_id}"
    )
    return result, source_format


@task(
    retries=3,
    retry_delay_seconds=30,
    retry_condition_fn=_retry_unless_schema_mismatch,
)
def upload_to_gcs(
    data_path: str | Path,
    dataset_id: str,
    table_id: str,
    bucket_name: str,
    dump_mode: str = "append",
) -> State | None:
    """Faz upload dos dados para o bucket GCS e cria a tabela staging no BQ se necessário.

    Havendo avisos de schema, retorna `Completed(name="SchemaWarning")`, que a
    Automation do Prefect usa para alertar. Divergência de erro levanta
    `SchemaMismatchError` antes de alterar a staging ou o bucket.
    """
    result, source_format = _upload_to_gcs(
        data_path=data_path,
        dataset_id=dataset_id,
        table_id=table_id,
        bucket_name=bucket_name,
        dump_mode=dump_mode,
    )
    title = schema_title(dataset_id, table_id, source_format, dump_mode)
    if result and result.warnings:
        text = result.render(title)
        log(text, "warning")
        return Completed(name="SchemaWarning", message=text)
    return None


# ──────────────────────────────────────────────────────────────────────────────
# dbt
# ──────────────────────────────────────────────────────────────────────────────


def _resolve_dbt_model_path(dataset_id: str, table_id: str) -> Path:
    """Resolve o caminho do modelo dbt, com ou sem o prefixo `{dataset_id}__`.

    A maioria dos modelos do repositório nomeia o arquivo
    `{dataset_id}__{table_id}.sql` (o alias real da tabela vem de
    `config(alias=...)` dentro do SQL, pra evitar colisão de nome de modelo
    entre datasets). Uma minoria nomeia o arquivo direto como
    `{table_id}.sql`. Detecta qual dos dois existe de verdade em vez de
    depender de um booleano declarado pelo chamador — fonte recorrente de
    bugs quando calculado errado (ex. `table-approve` inferindo pelo nome do
    arquivo `.sql` modificado no PR).

    Args:
        dataset_id: ID do dataset no backend/BigQuery.
        table_id: ID da tabela no backend/BigQuery.

    Returns:
        O caminho do modelo dbt a selecionar — o com prefixo, se existir;
        senão o sem prefixo; senão o com prefixo mesmo assim, pra manter a
        mensagem de erro de "modelo não encontrado" de sempre.
    """
    models_folder = Path("models") / dataset_id
    aliased_path = models_folder / f"{dataset_id}__{table_id}.sql"
    plain_path = models_folder / f"{table_id}.sql"

    if aliased_path.exists():
        return aliased_path
    if plain_path.exists():
        return plain_path
    return aliased_path


@task(retries=0)
def run_dbt(
    dataset_id: str,
    table_id: str | None = None,
    dbt_command: str = "run/test",
    target: str = "dev",
    flags: str | None = None,
    _vars: dict[str, Any] | str | None = None,
    register_materialization: bool = True,
) -> None:
    """
    Executa um modelo dbt (run e/ou test) e sobe os artefatos ao GCS ao final.

    Em prod (`target="prod"`, com `table_id`), logo depois de um `run` bem
    sucedido e antes do `test`: exporta o CSV de download da tabela e
    registra a materialização no backend (`register_table_materialization_task`:
    cobertura, `Update` da tabela e regras de acesso do BD Pro). Depois do
    `run`, a tabela de prod já mudou, e o CSV e o metadado precisam
    acompanhar o datalake mesmo se o teste falhar. Sem `table_id` (dataset
    inteiro), nada disso acontece: quem chama registra tabela por tabela.

    register_materialization: `False` só pra quem precisa registrar com uma
    cobertura calculada à mão (`coverage=`), como o `br_sfb_sicar`. Nesse
    caso o chamador registra por conta própria, logo depois do `run`.

    dbt_command aceita: "run", "test", "run/test", "run and test"

    flags: argumentos extras pro `dbt run` (ex. `"--full-refresh"`) —
    aplicados **só** no subcomando `run`, nunca em `test`. `dbt test` não
    aceita `--full-refresh` (nem a maioria das flags de `run`) — passar
    pra ele derruba o flow com `No such option` mesmo o `run` tendo
    passado. Confirmado invocando `dbtRunner().invoke(["test", ...,
    "--full-refresh"])` diretamente: `result.exception` vem com
    `"No such option: '--full-refresh'."`.
    """
    if dbt_command not in ["run", "test", "run and test", "run/test"]:
        raise ValueError(f"dbt_command inválido: {dbt_command!r}")

    models_folder = Path("models") / dataset_id
    if table_id is not None:
        selected = _resolve_dbt_model_path(dataset_id, table_id)
    else:
        selected = models_folder

    if not selected.is_dir() and not selected.exists():
        raise FileNotFoundError(f"Modelo dbt não encontrado: {selected}")
    if selected.is_dir() and not any(selected.iterdir()):
        raise ValueError(f"Diretório de modelos vazio: {selected}")

    if target == "prod":
        with open("/credentials-prod/prod.json") as f:
            sa = json.loads(f.read())
        log(
            f"dbt target=prod | project={sa['project_id']} | account={sa['client_email']}"
        )

    vars_dict = json.loads(_vars) if isinstance(_vars, str) else (_vars or {})

    commands = []
    if "run" in dbt_command:
        commands.append("run")
    if "test" in dbt_command:
        commands.append("test")

    try:
        runner = dbtRunner()
        for cmd in commands:
            cli_args = [
                cmd,
                "--select",
                selected.as_posix(),
                "--target",
                target,
            ]
            if flags and cmd == "run":
                cli_args.extend(flags.split())
            if vars_dict:
                cli_args.extend(["--vars", json.dumps(vars_dict)])

            log(f"dbt {' '.join(cli_args)}")
            result = runner.invoke(cli_args)

            if result.exception:
                raise Exception(f"dbt {cmd} exception: {result.exception}")
            if not result.success:
                failed_names = []
                run_result = getattr(result, "result", None)
                if run_result is not None:
                    separator = "─" * 80
                    # pyrefly: ignore[missing-attribute]
                    for node_result in run_result.results:
                        if node_result.status not in {"error", "fail"}:
                            continue
                        failed_names.append(node_result.node.name)
                        log(f"Falhou: {node_result.node.name}", "error")
                        column_name = getattr(
                            node_result.node, "column_name", None
                        )
                        if column_name:
                            log(f"  coluna: {column_name}", "error")
                        log(f"  {node_result.message}", "error")
                        compiled_code = getattr(
                            node_result.node, "compiled_code", None
                        )
                        if compiled_code:
                            log(
                                f"  query compilada:\n{compiled_code}",
                                "error",
                            )
                        log(separator, "error")

                detail = (
                    f" — {', '.join(failed_names)}" if failed_names else ""
                )
                raise Exception(
                    f"dbt {cmd} falhou para {selected.as_posix()} "
                    f"(target={target}){detail}"
                )
            log(f"dbt {cmd} OK: {selected.as_posix()} (target={target})")

            if cmd == "run" and target == "prod" and table_id is not None:
                log(f"Exportando {dataset_id}.{table_id} para GCS")
                download_data_to_gcs.fn(
                    dataset_id=dataset_id, table_id=table_id
                )
                if register_materialization:
                    # Import tardio: metadata.tasks é pesado e não é usado
                    # em dev.
                    from pipelines.utils.metadata.tasks import (
                        register_table_materialization_task,
                    )

                    register_table_materialization_task.fn(
                        dataset_id=dataset_id,
                        table_id=table_id,
                        env="prod",
                        bq_project="basedosdados",
                        prefect_mode="prod",
                    )
    finally:
        try:
            DBTArtifactUploader(
                dataset_id=dataset_id, table_id=table_id, target=target
            ).run()
        except Exception as e:
            log(f"Aviso: falha ao subir artefatos dbt: {e}", "warning")


# ──────────────────────────────────────────────────────────────────────────────
# Download BQ → GCS
# ──────────────────────────────────────────────────────────────────────────────


def _execute_query_in_bigquery(
    billing_project_id: str, query: str, path: str, location: str = "US"
) -> None:
    client = _google_client(billing_project_id, from_file=True, reauth=False)
    job = client["bigquery"].query(query)
    while not job.done():
        sleep(1)
    dest = job._properties["configuration"]["query"]["destinationTable"]
    dataset_ref = bigquery.DatasetReference(
        dest["projectId"], dest["datasetId"]
    )
    table_ref = dataset_ref.table(dest["tableId"])
    job_config = bigquery.job.ExtractJobConfig(compression="GZIP")
    extract_job = client["bigquery"].extract_table(
        table_ref, path, location=location, job_config=job_config
    )
    extract_job.result()


def _table_expects_bdpro_paywall(dataset_id: str, table_id: str) -> bool:
    """Diz se a tabela deveria estar paywalled, segundo o backend.

    A verdade é a Coverage "pro" (`isClosed=True`) registrada no backend — não a
    presença da row access policy, que o `CREATE OR REPLACE TABLE` do dbt apaga a
    cada `dbt run`.

    Args:
        dataset_id: GCP dataset id (ex.: `br_senado_dados_abertos_administrativos`).
        table_id: slug da tabela.

    Returns:
        True se existe Coverage pro (ou se não foi possível determinar — o padrão
        é fechar, nunca vazar).
    """
    from pipelines.utils.utils import log

    try:
        backend = bd.Backend(
            graphql_url="https://api.basedosdados.org/api/v1/graphql"
        )
        django_table_id = backend._get_table_id_from_name(
            gcp_dataset_id=dataset_id, gcp_table_id=table_id
        )
        data = backend._execute_query(
            f"""query {{ allTable(id: "{django_table_id}") {{
                edges {{ node {{ coverages {{ edges {{ node {{
                    isClosed }} }} }} }} }} }} }}"""
        )
        items = data.get("allTable", {}).get("items", [])
        if not items:
            log(
                "Tabela não encontrada no backend — assumindo paywall "
                "(fail closed), export open ignorado"
            )
            return True
        coverages = items[0].get("coverages", []) or []
        return any(c.get("isClosed") for c in coverages)
    except Exception as e:
        log(
            f"Não foi possível consultar as Coverages no backend ({e}) — "
            "assumindo paywall (fail closed), export open ignorado"
        )
        return True


@task(retries=2, retry_delay_seconds=30)
def download_data_to_gcs(
    dataset_id: str,
    table_id: str,
    project_id: str = "basedosdados",
    bd_project_mode: str = "prod",
    billing_project_id: str | None = None,
    location: str = "US",
) -> None:
    """Exporta tabela do BigQuery para GCS como CSV.gz.

    Regras:
    - > 1 GB: sem download
    - 100 MB - 1 GB: apenas BDPro
    - < 100 MB: open + BDPro (se tiver row access policy bdpro_filter)
    """
    if not billing_project_id:
        billing_project_id = project_id

    client = _google_client(billing_project_id, from_file=True, reauth=False)

    bq_table_ref = TableReference.from_string(
        f"{project_id}.{dataset_id}.{table_id}"
    )
    bq_table = client["bigquery"].get_table(bq_table_ref)
    num_bytes = bq_table.num_bytes
    log(f"Tamanho da tabela: {num_bytes} bytes ({bq_table.num_rows} linhas)")

    # Views retornam num_bytes=0 — consulta o tamanho via Django API
    if num_bytes == 0:
        log("Tabela é uma view, consultando tamanho via API Django")
        b = bd.Backend(
            graphql_url="https://api.basedosdados.org/api/v1/graphql"
        )
        django_table_id = b._get_table_id_from_name(
            gcp_dataset_id=dataset_id, gcp_table_id=table_id
        )
        data = b._execute_query(
            f"""query {{ allTable(id: "{django_table_id}") {{
                edges {{ node {{ uncompressedFileSize }} }} }} }}"""
        )
        items = data.get("allTable", {}).get("items", [])
        if not items:
            log("Tabela não encontrada na API — download ignorado")
            return
        num_bytes = items[0]["uncompressedFileSize"] or 0

    # pyrefly: ignore [unsupported-operation]
    if num_bytes > 1_000_000_000:
        log("Tabela > 1 GB — sem download disponível")
        return

    url_paths = get_credentials_from_secret("url_download_data")
    url_open = url_paths["URL_DOWNLOAD_OPEN"]
    url_closed = url_paths["URL_DOWNLOAD_CLOSED"]
    query = f"SELECT * FROM `{project_id}.{dataset_id}.{table_id}`"

    # pyrefly: ignore [unsupported-operation]
    if num_bytes >= 100_000_000:
        log("Tabela entre 100 MB e 1 GB — apenas BDPro")
        _execute_query_in_bigquery(
            billing_project_id,
            query,
            f"{url_closed}{dataset_id}/{table_id}/{table_id}_bdpro.csv.gz",
            location,
        )
        return

    # < 100 MB: open + BDPro se houver filtro
    bdpro = False
    try:
        drop_policy = f"DROP ROW ACCESS POLICY bdpro_filter ON `{project_id}.{dataset_id}.{table_id}`"
        job = client["bigquery"].query(drop_policy)
        while not job.done():
            sleep(1)
        job.result()
        bdpro = True
        log("Row access policy bdpro_filter removida temporariamente")
    except NotFound:
        # A policy pode faltar por dois motivos muito diferentes: a tabela é
        # aberta, ou o `CREATE OR REPLACE TABLE` do `dbt run` acabou de apagar
        # as policies desta tabela paywalled. Sem desempatar, o export open
        # abaixo publicaria a janela BD Pro inteira. Quem desempata é o backend.
        if _table_expects_bdpro_paywall(dataset_id, table_id):
            log(
                "Tabela tem Coverage pro mas está sem row access policy "
                "bdpro_filter (provavelmente apagada pelo CREATE OR REPLACE do "
                "dbt run) — export open IGNORADO para não publicar dados BD "
                "Pro; exportando apenas BDPro"
            )
            _execute_query_in_bigquery(
                billing_project_id,
                query,
                f"{url_closed}{dataset_id}/{table_id}/{table_id}_bdpro.csv.gz",
                location,
            )
            log("Exportação BDPro concluída")
            return
        log("Sem row access policy bdpro_filter — todos os dados são abertos")
    except Exception as e:
        raise ValueError(f"Erro ao remover bdpro_filter: {e}") from e

    log("Exportando dados abertos")
    _execute_query_in_bigquery(
        billing_project_id,
        query,
        f"{url_open}{dataset_id}/{table_id}/{table_id}.csv.gz",
        location,
    )
    log("Exportação open concluída")

    if bdpro:
        restore_policy = (
            f"CREATE OR REPLACE ROW ACCESS POLICY bdpro_filter "
            f"ON `{project_id}.{dataset_id}.{table_id}` "
            f'GRANT TO ("group:bd-pro@basedosdados.org", "group:sudo@basedosdados.org") '
            f"FILTER USING (TRUE)"
        )
        job = client["bigquery"].query(restore_policy)
        while not job.done():
            sleep(1)
        log("Row access policy bdpro_filter restaurada")

        log("Exportando dados BDPro")
        _execute_query_in_bigquery(
            billing_project_id,
            query,
            f"{url_closed}{dataset_id}/{table_id}/{table_id}_bdpro.csv.gz",
            location,
        )
        log("Exportação BDPro concluída")
