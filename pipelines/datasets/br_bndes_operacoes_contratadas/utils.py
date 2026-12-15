"""
Funcoes puras de br_bndes_operacoes_contratadas, sem Prefect.

Tres responsabilidades:
  - get_source_last_modified: le o sinal de atualizacao (CKAN last_modified) -> poll
  - download_csv: baixa o CSV consolidado (stream p/ disco + resume via Range)
  - clean: le o CSV bruto e grava Parquet particionado por ano (schema explicito)

get_source_last_modified serve as seis tabelas; download_csv/clean sao
genericas as duas tabelas de TABLES_CONSTANTS ("operacoes_indiretas_automaticas"
e "operacoes_nao_automaticas"); a URL/schema de cada uma e resolvida pelo
chamador (url ou table_id), nao tem default fixo aqui.

As funcoes da operacoes_pre_embarque ficam no fim do modulo, de build_paths a
clean_table, e leem constants_pre_embarque.

Passo a passo de implementacao de cada funcao: ver task_davi/ROADMAP.md, secao 2.
"""

import hashlib
import re
import shutil
from datetime import date, datetime
from pathlib import Path
from typing import Any

import basedosdados as bd
import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from pipelines.datasets.br_bndes_operacoes_contratadas.constants import (
    TABLES_CONSTANTS,
    constants_administracao_publica,
    constants_exportacao_bens,
    constants_exportacao_servicos,
    constants_pre_embarque,
)
from pipelines.utils.metadata.domain import DateFormat
from pipelines.utils.utils import brasil_proxy_url, log


def get_source_last_modified(url: str, last_modified_format: str) -> date:
    """
    Le o dia do `last_modified` do recurso no CKAN (sinal do poll).

    Faz GET em `url` (RESOURCE_SHOW_URL da tabela), parseia
    result["last_modified"] com `last_modified_format` e devolve so o dia; a
    hora fica no log.

    Args:
        url (str): RESOURCE_SHOW_URL do recurso CKAN da tabela.
        last_modified_format (str): LAST_MODIFIED_FORMAT da classe da tabela.

    Returns:
        date: Dia da ultima publicacao do CSV no portal.
    """
    response = httpx.get(url, timeout=60, proxy=brasil_proxy_url())
    response.raise_for_status()
    last_modified_date_iso = response.json()["result"]["last_modified"]
    last_modified_date = datetime.strptime(
        last_modified_date_iso, last_modified_format
    )
    log(f"Fonte last_modified: {last_modified_date}")

    return last_modified_date.date()


def get_datastore_row_count(resource_id: str) -> int:
    """
    Le quantas linhas o datastore do CKAN declara para o recurso.

    Serve de contraprova para downloads sem Content-Length (o
    /datastore/dump responde chunked, entao o download_csv nao consegue
    validar o tamanho): o clean compara este total com as linhas lidas.

    Args:
        resource_id (str): ID do recurso no CKAN.

    Returns:
        int: total de linhas do recurso no datastore.
    """
    response = httpx.get(
        "https://dadosabertos.bndes.gov.br/api/3/action/datastore_search",
        params={"resource_id": resource_id, "limit": 0},
        proxy=brasil_proxy_url(),
    )
    response.raise_for_status()

    return int(response.json()["result"]["total"])


def assert_row_count(rows_read: int, resource_id: str) -> None:
    """
    Falha alto quando o CSV baixado tem menos linhas do que a fonte declara.

    Args:
        rows_read (int): linhas lidas do CSV baixado.
        resource_id (str): ID do recurso no CKAN.

    Raises:
        ValueError: quando as contagens divergem.
    """
    rows_expected = get_datastore_row_count(resource_id)

    if rows_read != rows_expected:
        raise ValueError(
            f"CSV incompleto: {rows_read} linhas lidas, "
            f"{rows_expected} declaradas pelo datastore do recurso "
            f"{resource_id}."
        )

    log(f"Contagem de linhas confere com a fonte: {rows_read}")


def get_source_md5(url: str) -> str:
    """
    Le o MD5 que o CKAN publica para o recurso (result.hash).

    Args:
        url (str): RESOURCE_SHOW_URL do recurso CKAN da tabela.

    Returns:
        str: MD5 do arquivo publicado.
    """
    response = httpx.get(url, timeout=60, proxy=brasil_proxy_url())
    response.raise_for_status()

    return response.json()["result"]["hash"]


def assert_md5(path: Path, expected_md5: str) -> None:
    """
    Confere o MD5 do arquivo baixado contra o publicado pela fonte.

    Se nao bater, apaga o arquivo e levanta erro.

    Args:
        path (Path): arquivo baixado.
        expected_md5 (str): MD5 publicado pela fonte (get_source_md5).

    Raises:
        ValueError: quando os MD5 divergem.
    """
    md5 = hashlib.md5(usedforsecurity=False)
    with open(path, "rb") as file:
        chunk = file.read(1024 * 1024)
        while chunk:
            md5.update(chunk)
            chunk = file.read(1024 * 1024)

    if md5.hexdigest() != expected_md5:
        path.unlink()
        raise ValueError(
            f"O MD5 de {path} ({md5.hexdigest()}) nao bate com o publicado "
            f"pela fonte ({expected_md5})."
        )

    log(f"Download conferido pelo MD5: {path}")


def parse_decimal_ptbr(s: pd.Series) -> pd.Series:
    """
    Normaliza o separador decimal pt-BR do CSV (virgula -> ponto).

    Vale p/ valor_operacao, valor_desembolsado e taxa_juros: no CSV do dados
    abertos nao ha separador de milhar, entao so troca ',' por '.'. Devolve
    STRING (nao numero): o staging do BD e todo string e quem tipa e o
    safe_cast do dbt; aqui so deixamos o decimal no formato que o safe_cast
    aceita (ex.: "8750,50" -> "8750.50").

    Args:
        s (pd.Series): Serie de strings (ex.: "8750,50").

    Returns:
        pd.Series: Serie de strings com '.' decimal (ex.: "8750.50").
    """

    return s.str.replace(",", ".", regex=False)


def download_csv(
    dest: Path,
    url: str,
    chunk_size: int = 1024 * 1024,
    validate_size: bool = True,
) -> Path:
    """
    Baixa o CSV consolidado streamando p/ disco, com resume via Range.

    Memoria constante (nao carrega o 1,2 GB na RAM). Se `dest` ja existe
    parcialmente, retoma de onde parou pedindo `Range: bytes=<n>-`. Resposta
    206 (Partial Content) -> append a partir da posicao atual; resposta 200 ->
    o servidor ignorou o Range, rebaixar do zero (modo "wb"). Ao validar o
    tamanho final, lembrar que em 206 o Content-Length do response e o do trecho
    pedido, nao o do arquivo inteiro.

    Args:
        dest (Path): Caminho de destino do arquivo .csv.
        url (str): URL de download (DOWNLOAD_URL da tabela).
        chunk_size (int): Tamanho do bloco de escrita (bytes).
        validate_size (bool): confere o tamanho final contra o
            Content-Length/Content-Range da resposta. Passe False para
            endpoints que respondem chunked (sem Content-Length) e ignoram
            Range, como o /datastore/dump do CKAN.

    Returns:
        Path: O proprio `dest`, ja com o arquivo completo.
    """

    Path.mkdir(dest.parent, parents=True, exist_ok=True)
    bytes_downloaded = (
        dest.stat().st_size if validate_size and dest.is_file() else 0
    )

    headers = (
        {"Range": f"bytes={bytes_downloaded}-"} if bytes_downloaded else {}
    )

    with httpx.stream(
        method="GET",
        url=url,
        headers=headers,
        timeout=20,
        proxy=brasil_proxy_url(),
    ) as response:
        if response.status_code == 200:
            mode = "wb"
        elif response.status_code == 206:
            mode = "ab"
        else:
            response.raise_for_status()

        origem = (
            f"resume de {bytes_downloaded} bytes"
            if mode == "ab"  # pyrefly: ignore [unbound-name]
            else "download novo"
        )
        log(f"Baixando CSV do BNDES para {dest} ({origem})")

        with open(dest, mode=mode) as fd:
            for chunk in response.iter_bytes(chunk_size=chunk_size):
                fd.write(chunk)

        if not validate_size:
            log(f"Download concluído: {dest.stat().st_size} bytes em {dest}")
            return dest

        if response.status_code == 200:
            file_length = int(response.headers["Content-Length"])

        if response.status_code == 206:
            file_length = int(
                # pyrefly: ignore [unnecessary-type-conversion]
                str(response.headers["Content-Range"]).split("/")[-1]
            )

        # pyrefly: ignore [unbound-name]
        if file_length != dest.stat().st_size:
            raise httpx.HTTPError(
                "Download não pode ser finalizado mesmo com várias tentativas."
            )

        log(f"Download concluído: {file_length} bytes em {dest}")

        return dest


def _extract_cnae_hierarchy(
    dataframe: pd.DataFrame,
    cnae_column: str,
    levels: list[str] | None = None,
    verify_diretorios: bool = True,
    df_diretorios: pd.DataFrame | None = None,
) -> pd.DataFrame:
    df_extracted = dataframe.copy()

    if levels is None:
        levels = ["secao", "divisao", "grupo", "classe", "subclasse"]
    cnae_series = df_extracted[cnae_column].astype(str).str.strip().str.upper()

    # 1. Extração dos códigos da hierarquia via Regex
    if "secao" in levels:
        df_extracted["secao_cnae"] = cnae_series.str.extract(
            r"(^[A-Z]){1}", expand=False
        )

    if "divisao" in levels:
        df_extracted["divisao_cnae"] = cnae_series.str.extract(
            r"^[A-Z]{1}(\d{2})", expand=False
        )

    if "grupo" in levels:
        df_extracted["grupo_cnae"] = cnae_series.str.extract(
            r"^[A-Z]{1}(\d{3})", expand=False
        )

    if "classe" in levels:
        df_extracted["classe_cnae"] = cnae_series.str.extract(
            r"^[A-Z]{1}(\d{5})", expand=False
        )

    if "subclasse" in levels:
        df_extracted["subclasse_cnae"] = cnae_series.str.extract(
            r"^[A-Z]{1}(\d{7})", expand=False
        )

    # 2. Limpeza de Níveis Inexistentes
    # Se o código do BNDES for de nível alto (Divisão/Grupo), anula os níveis inferiores falsos
    if "subclasse_cnae" in df_extracted.columns:
        df_extracted.loc[
            df_extracted["subclasse_cnae"].str.endswith("00000"),
            "subclasse_cnae",
        ] = None

    if "classe_cnae" in df_extracted.columns:
        df_extracted.loc[
            df_extracted["classe_cnae"].str.endswith("0000"), "classe_cnae"
        ] = None

    if "grupo_cnae" in df_extracted.columns:
        df_extracted.loc[
            df_extracted["grupo_cnae"].str.endswith("000"), "grupo_cnae"
        ] = None
    if "divisao_cnae" in df_extracted.columns:
        df_extracted.loc[
            df_extracted["grupo_cnae"].str.endswith("00"), "divisao_cnae"
        ] = None

    # Remove a coluna bruta original
    df_extracted = df_extracted.drop(columns=[cnae_column])

    # 3. Validação opcional cruzada com o diretório da Base dos Dados
    if verify_diretorios and df_diretorios is not None:
        for col in levels:
            col_name = f"{col}_cnae"
            if (
                col_name in df_extracted.columns
                and col in df_diretorios.columns
            ):
                valid_codes = set(
                    df_diretorios[col].dropna().astype(str).unique()
                )

                # Anula valores que não existem na dimensão oficial
                mask_invalid = df_extracted[col_name].notna() & ~df_extracted[
                    col_name
                ].isin(valid_codes)
                df_extracted.loc[mask_invalid, col_name] = None

    return df_extracted


def get_cnae_diretorios(levels: list[str] | None = None) -> pd.DataFrame:

    if levels is None:
        levels = ["secao", "divisao", "grupo", "classe", "subclasse"]
    df_diretorios = bd.read_sql(
        """
                SELECT DISTINCT {}
                FROM `basedosdados.br_bd_diretorios_brasil.cnae_2`
                """.format(",".join(levels)),
        from_file=True,
    )
    return df_diretorios


def _transform_chunk(
    df: pd.DataFrame, table_id: str, df_diretorios: pd.DataFrame | None = None
) -> pd.DataFrame:
    """
    Aplica as transformacoes de limpeza a um chunk do CSV (tudo string na entrada).

    Portado de task_davi/clean.py, adaptado ao CSV do dados abertos.

    Args:
        df (pd.DataFrame): Chunk cru lido com dtype=str.
        table_id (str): Chave em TABLES_CONSTANTS (ex.:
            "operacoes_indiretas_automaticas") usada p/ resolver
            DROP_COLUMNS/RENAME/ORDER_COLUMNS da tabela.
        df_diretorios (pd.DataFrame | None): DataFrame com os diretórios CNAE.

    Returns:
        pd.DataFrame: Chunk limpo, com as colunas de ORDER_COLUMNS da tabela
            (inclui `ano` derivado de data_contratacao).
    """
    table_constants = TABLES_CONSTANTS[table_id]
    df_dropped_cols = df.drop(columns=table_constants.DROP_COLUMNS.value)

    df_renamed_cols = df_dropped_cols.rename(
        columns=table_constants.RENAME.value
    )

    df_striped = df_renamed_cols.apply(lambda col: col.str.strip())

    df_striped["fonte_recurso"] = df_striped["fonte_recurso"].replace(
        "-", pd.NA
    )

    df_striped[["valor_operacao", "valor_desembolsado", "taxa_juros"]] = (
        df_striped[
            ["valor_operacao", "valor_desembolsado", "taxa_juros"]
        ].apply(parse_decimal_ptbr)
    )

    date = pd.to_datetime(
        df_striped["data_contratacao"], format="%Y-%m-%d", errors="coerce"
    )

    df_striped["ano"] = date.dt.year.astype("Int64")

    n_sem_ano = int(df_striped["ano"].isna().sum())
    if n_sem_ano:
        log(
            f"AVISO: {n_sem_ano} linha(s) com data_contratacao inválida "
            "(ano nulo) — descartada(s) do particionamento."
        )
        df_striped = df_striped[df_striped["ano"].notna()]

    df_striped["id_municipio"] = df_striped["id_municipio"].str.replace(
        r"\.0$", "", regex=True
    )

    # valido = 7 digitos E nao e sentinela de "municipio desconhecido"
    # ("9999999", 122 linhas; o "0" ja cai no fullmatch por ter 1 digito).
    valido = df_striped["id_municipio"].str.fullmatch(r"\d{7}") & (
        df_striped["id_municipio"] != "9999999"
    )

    df_striped["id_municipio"] = df_striped["id_municipio"].where(
        valido, pd.NA
    )

    if table_id == "operacoes_nao_automaticas" and df_diretorios is not None:
        df_striped = _extract_cnae_hierarchy(
            df_striped,
            "codigo_cnae_2",
            df_diretorios=df_diretorios,
        )
    return df_striped[table_constants.ORDER_COLUMNS.value]


def clean(csv_path: Path, output_dir: Path, table_id: str) -> Path:
    """
    Le o CSV bruto em chunks e grava Parquet particionado por ano.

    Le com read_csv(sep=";", encoding="cp1252", dtype=str, chunksize=CHUNKSIZE da tabela),
    limpa cada chunk com _transform_chunk e vai anexando cada ano num
    pq.ParquetWriter proprio (um por particao, mantido aberto entre chunks) ->
    memoria constante. O SCHEMA da tabela (via table_id) garante que anos
    espalhados por varios chunks gravem tipos consistentes.

    Args:
        csv_path (Path): CSV bruto baixado.
        output_dir (Path): Raiz de saida; grava output_dir/ano=<ano>/data.parquet.
        table_id (str): Chave em TABLES_CONSTANTS que identifica a
            tabela (ORDER_COLUMNS/SCHEMA), repassada a _transform_chunk.

    Returns:
        Path: `output_dir` (raiz das particoes gravadas).
    """
    table_constants = TABLES_CONSTANTS[table_id]
    file_cols = [c for c in table_constants.ORDER_COLUMNS.value if c != "ano"]

    shutil.rmtree(output_dir, ignore_errors=True)

    writers = {}
    total_rows = 0

    if table_id == "operacoes_nao_automaticas":
        df_diretorios = get_cnae_diretorios()
    else:
        df_diretorios = None

    for i, chunk in enumerate(
        pd.read_csv(
            csv_path,
            sep=";",
            encoding="cp1252",
            dtype=str,
            chunksize=table_constants.CHUNKSIZE.value,
        ),
        start=1,
    ):
        df = _transform_chunk(chunk, table_id, df_diretorios=df_diretorios)
        for year, group in df.groupby("ano"):
            # pyrefly: ignore [bad-argument-type]
            if int(year) not in writers:
                Path.mkdir(
                    # pyrefly: ignore [bad-argument-type]
                    output_dir / f"ano={int(year)}/",
                    parents=True,
                    exist_ok=True,
                )

                # pyrefly: ignore [bad-argument-type]
                writers[int(year)] = pq.ParquetWriter(
                    # pyrefly: ignore [bad-argument-type]
                    output_dir / f"ano={int(year)}/data.parquet",
                    table_constants.SCHEMA.value,
                    compression="snappy",
                )

            table = pa.Table.from_pandas(
                group[file_cols],
                schema=table_constants.SCHEMA.value,
                preserve_index=False,
            )

            # pyrefly: ignore [bad-argument-type]
            writers[int(year)].write_table(table)

        total_rows += len(df)
        log(f"Chunk {i}: {len(df)} linhas ({total_rows} acumuladas)")

    for write in writers.values():
        write.close()

    log(
        f"Limpeza concluída: {total_rows} linhas em {len(writers)} "
        f"partições (anos) -> {output_dir}"
    )
    return output_dir


def _transform_administracao_publica(df: pd.DataFrame) -> pd.DataFrame:
    """
    Limpa o CSV de operacoes_administracao_publica (tudo string na entrada).

    Filtra so as operacoes no nivel CONTRATADA, renomeia as colunas para os nomes
    BD, normaliza a UF, deriva o ano da contratacao e devolve as colunas de
    constants_administracao_publica.ORDER_COLUMNS.

    Args:
        df (pd.DataFrame): CSV cru lido com dtype=str.

    Returns:
        pd.DataFrame: colunas de ORDER_COLUMNS (inclui `ano`), so linhas CONTRATADA.
    """
    df = df.rename(columns=constants_administracao_publica.RENAME.value)
    df = df[
        df["nivel_atual"]
        == constants_administracao_publica.NIVEL_ATUAL_KEEP.value
    ]

    df = df.apply(lambda c: c.str.strip())

    df["sigla_uf"] = df["sigla_uf"].apply(lambda x: pd.NA if x == "-" else x)

    df["ano"] = pd.to_datetime(
        df["data_nivel_atual"], format="%Y-%m-%d", errors="coerce"
    ).dt.year.astype("Int64")

    # pyrefly: ignore[unnecessary-type-conversion]
    n_sem_ano = int(df["ano"].isna().sum())
    if n_sem_ano:
        log(
            f"AVISO: {n_sem_ano} linha(s) com data_nivel_atual inválida "
            "(ano nulo) — descartada(s) do particionamento."
        )
        df = df[df["ano"].notna()]

    df["nome_municipio"] = df["nome_municipio"].apply(
        lambda x: pd.NA if x in ("-", "DIVERSOS", "SEM MUNICIPIO") else x
    )

    return df[constants_administracao_publica.ORDER_COLUMNS.value]


def clean_administracao_publica(csv_path: Path, output_dir: Path) -> Path:
    """
    Le o CSV de operacoes_administracao_publica e grava Parquet particionado por ano.

    Arquivo pequeno (~4,9 mil linhas) -> le inteiro (sem chunk). Grava
    output_dir/ano=<ano>/data.parquet com constants_administracao_publica.SCHEMA
    (staging all-string).

    Args:
        csv_path (Path): CSV bruto baixado.
        output_dir (Path): raiz de saida; grava output_dir/ano=<ano>/data.parquet.

    Returns:
        Path: `output_dir`.
    """
    shutil.rmtree(output_dir, ignore_errors=True)
    df = pd.read_csv(csv_path, sep=";", encoding="cp1252", dtype=str)

    df = _transform_administracao_publica(df)

    columns = [
        c
        for c in constants_administracao_publica.ORDER_COLUMNS.value
        if c != "ano"
    ]

    for year, group in df.groupby("ano"):
        table = pa.Table.from_pandas(
            group[columns],
            schema=constants_administracao_publica.SCHEMA.value,
            preserve_index=False,
        )

        # pyrefly: ignore [bad-argument-type]
        table_path = output_dir / f"ano={int(year)}"

        table_path.mkdir(parents=True, exist_ok=True)

        pq.write_table(
            table, table_path / "data.parquet", compression="snappy"
        )

    log(
        f"Limpeza concluída: {len(df)} linhas em {df['ano'].nunique()} "
        f"partições (anos) -> {output_dir}"
    )
    return output_dir


def _split_setor_subsetor(
    setor_subsetor: pd.Series, setores_conhecidos: tuple[str, ...]
) -> pd.DataFrame:
    """
    Separa o campo composto `SETOR/SUBSETOR` casando o setor por prefixo.

    Nem o primeiro nem o ultimo "/" servem de corte: `COMERCIO/SERVICOS` tem
    barra no proprio nome e aparece tanto sozinho quanto seguido de subsetor
    (`COMERCIO/SERVICOS/COMERCIO VAREJISTA`). O setor e casado contra
    `setores_conhecidos`, do rotulo mais longo para o mais curto, e o resto e
    o subsetor.

    Valor que nao comeca por um setor conhecido (a fonte criou um setor novo,
    como `SEM RAMO`) e separado na primeira "/" e registrado no log, sem parar
    a carga. Se o setor novo tambem tiver "/" no nome, ele precisa entrar em
    `setores_conhecidos`.

    Cada tabela passa a sua lista: bens e servicos publicam grafias diferentes
    do mesmo agrupamento (`COMERCIO/SERVICOS` e `COMERCIO E SERVICOS`).

    Args:
        setor_subsetor (pd.Series): coluna original concatenada.
        setores_conhecidos (tuple[str, ...]): rotulos de setor publicados na
            tabela.

    Returns:
        pd.DataFrame: colunas `setor_bndes` e `subsetor_bndes`.
    """
    setores = sorted(setores_conhecidos, key=len, reverse=True)
    padrao = "|".join(re.escape(setor) for setor in setores)

    partes = setor_subsetor.str.extract(rf"^({padrao})(?:/(.+))?$")

    sem_setor_conhecido = partes[0].isna() & setor_subsetor.notna()
    desconhecidos = setor_subsetor[sem_setor_conhecido].unique()
    if len(desconhecidos):
        log(
            f"{len(desconhecidos)} valor(es) de setor_subsetor_de_atividade "
            f"fora dos setores conhecidos {setores}, separados na primeira "
            f"'/': {sorted(desconhecidos)[:5]}. Se o setor novo tiver '/' no "
            "nome, inclua-o em SETORES no constants.py."
        )
        partes.loc[sem_setor_conhecido, [0, 1]] = (
            setor_subsetor[sem_setor_conhecido]
            .str.split("/", n=1, expand=True)
            .reindex(columns=[0, 1])
            .to_numpy()
        )

    partes = partes.astype("string")

    return partes.rename(columns={0: "setor_bndes", 1: "subsetor_bndes"})


def _normalize_garantia(
    garantia: pd.Series, rotulos_compostos: tuple[str, ...]
) -> pd.Series:
    """
    Unifica as grafias de `tipo_garantia`.

    Padroniza o separador de tipos combinados para " / ", protegendo antes os
    rotulos que tem "/" no proprio nome.

    Args:
        garantia (pd.Series): coluna original.
        rotulos_compostos (tuple[str, ...]): rotulos cuja "/" e parte do nome,
            na grafia em que a tabela os publica.

    Returns:
        pd.Series: coluna com as grafias unificadas.
    """
    protegida = garantia

    for rotulo in rotulos_compostos:
        esquerda, direita = rotulo.split("/")
        protegida = protegida.str.replace(
            rf"{esquerda}\s*/\s*{direita}",
            rotulo.replace("/", "\x00"),
            regex=True,
        )

    padronizada = protegida.str.replace(r"\s*/\s*", " / ", regex=True)

    return padronizada.str.replace("\x00", "/", regex=False)


def _transform_exportacao_bens(df: pd.DataFrame) -> pd.DataFrame:
    """
    Limpa o CSV de operacoes_exportacao_bens (tudo string na entrada).

    Renomeia para os nomes BD, quebra setor_subsetor em setor_bndes/
    subsetor_bndes, normaliza tipo_garantia e sigla_moeda, anula o pais
    indefinido e deriva o ano da contratacao.

    Args:
        df (pd.DataFrame): CSV cru lido com dtype=str.

    Returns:
        pd.DataFrame: colunas de ORDER_COLUMNS (inclui `ano`).

    Raises:
        ValueError: quando alguma data_contratacao nao casa com %Y-%m-%d.
    """
    df = df.rename(columns=constants_exportacao_bens.RENAME.value)

    df = df.apply(lambda c: c.str.strip())

    df[["setor_bndes", "subsetor_bndes"]] = _split_setor_subsetor(
        df["setor_subsetor"], constants_exportacao_bens.SETORES.value
    )

    df["tipo_garantia"] = _normalize_garantia(
        df["tipo_garantia"].str.replace(
            "Seguro de Crédito", "Seguro de crédito", regex=False
        ),
        constants_exportacao_bens.ROTULOS_COMPOSTOS.value,
    )

    df["sigla_moeda"] = df["sigla_moeda"].replace(
        constants_exportacao_bens.MOEDA.value
    )

    df["nome_pais_destino"] = df["nome_pais_destino"].replace(
        constants_exportacao_bens.PAIS_DESTINO_INDEFINIDO.value, pd.NA
    )

    df["ano"] = pd.to_datetime(
        df["data_contratacao"], format="%Y-%m-%d", errors="coerce"
    ).dt.year.astype("Int64")

    # pyrefly: ignore[unnecessary-type-conversion]
    n_sem_ano = int(df["ano"].isna().sum())
    if n_sem_ano:
        raise ValueError(
            f"{n_sem_ano} linha(s) com data_contratacao fora do formato "
            "%Y-%m-%d: o ano particiona o parquet, entao a fonte mudou de "
            "formato e o clean precisa ser revisto."
        )

    return df[constants_exportacao_bens.ORDER_COLUMNS.value]


def clean_exportacao_bens(csv_path: Path, output_dir: Path) -> Path:
    """
    Le o CSV de operacoes_exportacao_bens e grava Parquet particionado por ano.

    Arquivo pequeno -> le inteiro (sem chunk). Grava
    output_dir/ano=<ano>/data.parquet com constants_exportacao_bens.SCHEMA
    (staging all-string).

    Args:
        csv_path (Path): CSV bruto baixado.
        output_dir (Path): raiz de saida; grava output_dir/ano=<ano>/data.parquet.

    Returns:
        Path: `output_dir`.
    """
    shutil.rmtree(output_dir, ignore_errors=True)
    df = pd.read_csv(csv_path, sep=";", encoding="cp1252", dtype=str)

    df = _transform_exportacao_bens(df)

    columns = [
        c for c in constants_exportacao_bens.ORDER_COLUMNS.value if c != "ano"
    ]

    for year, group in df.groupby("ano"):
        table = pa.Table.from_pandas(
            group[columns],
            schema=constants_exportacao_bens.SCHEMA.value,
            preserve_index=False,
        )

        # pyrefly: ignore [bad-argument-type]
        table_path = output_dir / f"ano={int(year)}"

        table_path.mkdir(parents=True, exist_ok=True)

        pq.write_table(
            table, table_path / "data.parquet", compression="snappy"
        )

    log(
        f"Limpeza concluída: {len(df)} linhas em {df['ano'].nunique()} "
        f"partições (anos) -> {output_dir}"
    )
    return output_dir


def _fix_descricao_encoding(descricao: pd.Series) -> pd.Series:
    """
    Corrige o byte 0x90 solto em `descricao_operacao`.

    A fonte publica cinco linhas com 0x90 no meio de uma palavra, em quatro
    grafias que corrompem a mesma palavra de formas diferentes — nao ha regra
    generica que acerte as quatro, entao a substituicao e explicita.

    Args:
        descricao (pd.Series): coluna original.

    Returns:
        pd.Series: coluna sem o byte invalido.

    Raises:
        ValueError: quando sobra 0x90 fora das grafias conhecidas, sinal de que
            a fonte trouxe uma corrupcao nova e o mapa precisa ser revisto.
    """
    corrigida = descricao.replace(
        constants_exportacao_servicos.DESCRICAO_CORRECOES.value, regex=True
    )

    restantes = corrigida.str.contains("\x90", regex=False, na=False)
    if restantes.any():
        raise ValueError(
            f"{restantes.sum()} linha(s) com o byte 0x90 fora das "
            "grafias conhecidas em descricao_da_operacao: "
            f"{corrigida[restantes].unique().tolist()}"
        )

    return corrigida


def _transform_exportacao_servicos(df: pd.DataFrame) -> pd.DataFrame:
    """
    Limpa o CSV de operacoes_exportacao_servicos (tudo string na entrada).

    Descarta o `_id` do datastore, renomeia para os nomes BD, quebra
    setor_subsetor em setor_bndes/subsetor_bndes, normaliza tipo_garantia e
    sigla_moeda, corrige o encoding de descricao_operacao, corta a data ISO do
    dump para %Y-%m-%d e deriva o ano da contratacao.

    Nao converte decimal: o dump do datastore ja publica ponto como separador
    (o download direto, em cp1252, e que viria com virgula).

    Args:
        df (pd.DataFrame): CSV cru lido com dtype=str.

    Returns:
        pd.DataFrame: colunas de ORDER_COLUMNS (inclui `ano`).

    Raises:
        ValueError: quando alguma data_contratacao nao casa com %Y-%m-%d.
    """
    df = df.drop(columns=constants_exportacao_servicos.DROP_COLUMNS.value)

    df = df.rename(columns=constants_exportacao_servicos.RENAME.value)

    df = df.apply(lambda c: c.str.strip())

    df[["setor_bndes", "subsetor_bndes"]] = _split_setor_subsetor(
        df["setor_subsetor"], constants_exportacao_servicos.SETORES.value
    )

    df["tipo_garantia"] = _normalize_garantia(
        df["tipo_garantia"],
        constants_exportacao_servicos.ROTULOS_COMPOSTOS.value,
    )

    df["sigla_moeda"] = df["sigla_moeda"].replace(
        constants_exportacao_servicos.MOEDA.value
    )

    df["descricao_operacao"] = _fix_descricao_encoding(
        df["descricao_operacao"]
    )

    # o dump traz "1998-07-24T00:00:00"; a hora e sempre zero e nao integra a
    # arquitetura (a coluna e DATE).
    df["data_contratacao"] = df["data_contratacao"].str.slice(0, 10)

    df["ano"] = pd.to_datetime(
        df["data_contratacao"], format="%Y-%m-%d", errors="coerce"
    ).dt.year.astype("Int64")

    # pyrefly: ignore[unnecessary-type-conversion]
    n_sem_ano = int(df["ano"].isna().sum())
    if n_sem_ano:
        raise ValueError(
            f"{n_sem_ano} linha(s) com data_contratacao fora do formato "
            "%Y-%m-%d: o ano particiona o parquet, entao a fonte mudou de "
            "formato e o clean precisa ser revisto."
        )

    return df[constants_exportacao_servicos.ORDER_COLUMNS.value]


def clean_exportacao_servicos(csv_path: Path, output_dir: Path) -> Path:
    """
    Le o CSV de operacoes_exportacao_servicos e grava Parquet por ano.

    Arquivo pequeno -> le inteiro (sem chunk). Confere a contagem de linhas
    contra o datastore antes de transformar: o dump responde chunked, sem
    Content-Length, entao o download_csv nao consegue validar o tamanho e essa
    e a unica contraprova de que o arquivo veio inteiro.

    Args:
        csv_path (Path): CSV bruto baixado.
        output_dir (Path): raiz de saida; grava output_dir/ano=<ano>/data.parquet.

    Returns:
        Path: `output_dir`.
    """
    shutil.rmtree(output_dir, ignore_errors=True)
    df = pd.read_csv(csv_path, sep=",", encoding="utf-8", dtype=str)

    assert_row_count(
        rows_read=len(df),
        resource_id=constants_exportacao_servicos.CKAN_RESOURCE_ID.value,
    )

    df = _transform_exportacao_servicos(df)

    columns = [
        c
        for c in constants_exportacao_servicos.ORDER_COLUMNS.value
        if c != "ano"
    ]

    for year, group in df.groupby("ano"):
        table = pa.Table.from_pandas(
            group[columns],
            schema=constants_exportacao_servicos.SCHEMA.value,
            preserve_index=False,
        )

        # pyrefly: ignore [bad-argument-type]
        table_path = output_dir / f"ano={int(year)}"

        table_path.mkdir(parents=True, exist_ok=True)

        pq.write_table(
            table, table_path / "data.parquet", compression="snappy"
        )

    log(
        f"Limpeza concluída: {len(df)} linhas em {df['ano'].nunique()} "
        f"partições (anos) -> {output_dir}"
    )
    return output_dir


def build_paths() -> tuple[Path, Path]:
    """Cria os diretórios de trabalho da tabela, apagando a saída anterior.

    Returns:
        O diretório de entrada (INPUT_PATH) e o de saída (OUTPUT_PATH/TABLE_ID),
        nessa ordem.
    """
    input_dir = Path(constants_pre_embarque.INPUT_PATH.value)
    output_dir = (
        Path(constants_pre_embarque.OUTPUT_PATH.value)
        / constants_pre_embarque.TABLE_ID.value
    )
    shutil.rmtree(output_dir, ignore_errors=True)
    input_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)
    return input_dir, output_dir


def get_resource() -> dict[str, Any]:
    """Lê os metadados do recurso no CKAN.

    Returns:
        O campo `result` do `resource_show`, com `last_modified`, `url` e
        `hash`, entre outros.
    """
    response = httpx.get(
        constants_pre_embarque.RESOURCE_SHOW_URL.value,
        timeout=60,
        proxy=brasil_proxy_url(),
    )
    response.raise_for_status()
    return response.json()["result"]


def download_table() -> Path:
    """Baixa o CSV do recurso e confere o MD5 contra o que o CKAN publica.

    Returns:
        O caminho do CSV baixado.

    Raises:
        ValueError: Quando o CKAN não publica o MD5, ou quando o arquivo
            baixado não bate com ele.
    """
    input_dir, _ = build_paths()
    csv_path = input_dir / constants_pre_embarque.CSV_FILENAME.value

    resource = get_resource()
    expected_md5 = resource["hash"]
    if not expected_md5:
        raise ValueError(
            "O recurso não publica o MD5 no campo `hash`; sem ele o download "
            "não tem como ser conferido."
        )

    md5 = hashlib.md5(usedforsecurity=False)
    with httpx.stream(
        method="GET",
        url=resource["url"],
        timeout=5 * 60,
        follow_redirects=True,
        proxy=brasil_proxy_url(),
    ) as response:
        response.raise_for_status()
        with open(csv_path, "wb") as file:
            for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                file.write(chunk)
                md5.update(chunk)

    if md5.hexdigest() != expected_md5:
        raise ValueError(
            f"O MD5 do CSV baixado ({md5.hexdigest()}) não bate com o que o "
            f"CKAN publica ({expected_md5})."
        )

    log(f"Download conferido pelo MD5: {csv_path.stat().st_size} bytes")
    return csv_path


def parse_valor(values: pd.Series) -> pd.Series:
    """Converte valor em reais do formato brasileiro para o que o `safe_cast` lê.

    `7.028.400` vira `7028400`, e `1.234,56` viraria `1234.56`.

    Args:
        values: Valores como a fonte publica, com nulo onde não há valor.

    Returns:
        Os mesmos valores como texto, sem ponto de milhar e com ponto decimal.

    Raises:
        ValueError: Quando algum valor não segue o formato brasileiro.
    """
    is_ptbr = values.str.fullmatch(r"\d{1,3}(\.\d{3})*(,\d+)?", na=True)
    if not is_ptbr.all():
        raise ValueError(
            "Valores fora do formato brasileiro: "
            f"{values[~is_ptbr].unique()[:5].tolist()}"
        )

    return values.str.replace(".", "", regex=False).str.replace(
        ",", ".", regex=False
    )


def transform(dataframe: pd.DataFrame) -> pd.DataFrame:
    """Renomeia, padroniza e deriva o `ano`.

    Args:
        dataframe: CSV da fonte, com todas as colunas como texto.

    Returns:
        As colunas de `constants_pre_embarque.ORDER_COLUMNS`, a começar por
        `ano`.

    Raises:
        ValueError: Quando alguma `data_da_contratacao` não segue `dd/mm/aaaa`.
    """
    dataframe = dataframe.drop(
        columns=constants_pre_embarque.DROP_COLUMNS.value
    )
    dataframe = dataframe.rename(columns=constants_pre_embarque.RENAME.value)
    dataframe = dataframe.apply(lambda column: column.str.strip())
    dataframe = dataframe.replace("", pd.NA)
    dataframe["sigla_uf"] = dataframe["sigla_uf"].replace("IE", pd.NA)

    is_municipio = dataframe["id_municipio"].str.fullmatch(
        r"\d{7}", na=False
    ) & (dataframe["id_municipio"] != "9999999")
    dataframe["id_municipio"] = dataframe["id_municipio"].where(is_municipio)

    date = pd.to_datetime(
        dataframe["data_contratacao"],
        format=constants_pre_embarque.SOURCE_DATE_FORMAT.value,
        errors="coerce",
    )
    invalid_dates = dataframe.loc[date.isna(), "data_contratacao"]
    if not invalid_dates.empty:
        raise ValueError(
            f"{len(invalid_dates)} linha(s) com data de contratação fora de "
            f"dd/mm/aaaa: {invalid_dates.unique()[:5].tolist()}"
        )
    dataframe["data_contratacao"] = date.dt.strftime(DateFormat.YEAR_MD.value)
    dataframe["ano"] = date.dt.year.astype(str)

    dataframe["valor_operacao"] = parse_valor(dataframe["valor_operacao"])
    dataframe["valor_desembolsado"] = parse_valor(
        dataframe["valor_desembolsado"]
    )

    return dataframe[constants_pre_embarque.ORDER_COLUMNS.value]


def write_partitions(dataframe: pd.DataFrame, output_dir: Path) -> None:
    """Grava em partições Hive por `ano`, com todas as colunas como texto.

    Args:
        dataframe: Saída de `transform`.
        output_dir: Raiz do particionado.
    """
    columns = [
        column
        for column in constants_pre_embarque.ORDER_COLUMNS.value
        if column != "ano"
    ]
    schema = constants_pre_embarque.SCHEMA.value

    for ano, group in dataframe.groupby("ano"):
        partition = output_dir / f"ano={ano}"
        partition.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pandas(
            group[columns], schema=schema, preserve_index=False
        )
        pq.write_table(table, partition / "data.parquet", compression="snappy")


def clean_table(csv_path: Path) -> Path:
    """Limpa o CSV e grava o particionado por `ano`.

    Args:
        csv_path: CSV baixado por `download_table`.

    Returns:
        O diretório particionado, no formato esperado por `upload_to_gcs`.
    """
    _, output_dir = build_paths()

    dataframe = pd.read_csv(
        csv_path,
        sep=";",
        encoding="cp1252",
        dtype=str,
        keep_default_na=False,
        na_values=[""],
    )
    log(f"{len(dataframe)} linhas lidas de {csv_path}")

    dataframe = transform(dataframe)
    write_partitions(dataframe, output_dir)
    log(
        f"{len(dataframe)} linhas gravadas em {dataframe['ano'].nunique()} "
        f"partições de ano em {output_dir}"
    )

    return output_dir
