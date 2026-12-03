"""Funções compartilhadas pelos scripts de cada tabela do INSE.

Cada script (`escola.py`, `municipio.py`, `uf.py`, `brasil.py`) declara as
fontes por edição e chama `build_table`. Os dados brutos ficam em `code/input/`
e o parquet em `code/output/`, ambos fora do git (`.gitignore`).
"""

import hashlib
import shutil
import ssl
import zipfile
from dataclasses import dataclass, field
from pathlib import Path

import certifi
import google.cloud.storage as gcs
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from models.br_inep_indicador_nivel_socioeconomico.code.constants import (
    DATASET_ID,
    PERCENTUAIS,
    SIGLA_UF,
)

CODE_DIR = Path(__file__).parent
INPUT = CODE_DIR / "input"
OUTPUT = CODE_DIR / "output"

BILLING_PROJECT = "basedosdados-dev"
HEADERS = {"User-Agent": "Mozilla/5.0"}

# O download.inep.gov.br não envia o certificado intermediário da cadeia, e a
# verificação TLS falha. Em vez de desligar a verificação, buscamos o
# intermediário no endereço indicado pelo próprio certificado (campo AIA) e o
# somamos às raízes do certifi. A cadeia continua validada até a raiz
# GlobalSign R46.
#
# O AIA é servido por HTTP, então o arquivo baixado só entra no bundle se o
# SHA-256 bater com o fixado abaixo (conferido com `openssl verify` contra a
# raiz GlobalSign R46 do certifi; vale até 19/11/2030). Se o Inep trocar de
# emissor, troque a URL e o SHA-256 juntos.
INEP_INTERMEDIATE_URL = (
    "http://secure.globalsign.com/cacert/rnpicpedugr46ovtlsca2025.crt"
)
INEP_INTERMEDIATE_SHA256 = (
    "e10747d4da7bab09cba9952f019d3534cb9fba070bf13d8791b1699cd2ff59dd"
)


@dataclass
class Fonte:
    """Uma planilha do Inep para uma edição.

    Attributes:
        url: Endereço do .xlsx ou do .zip.
        rename: Nome original da coluna -> nome na BD. Colunas fora do
            dicionário são descartadas; todas as chaves precisam existir.
        membro: Nome do .xlsx dentro do zip, quando `url` é um zip.
        recode: Coluna da BD -> {código original: código da BD}.
    """

    url: str
    rename: dict[str, str]
    membro: str | None = None
    recode: dict[str, dict[str, str]] = field(default_factory=dict)


def _session() -> requests.Session:
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        backoff_factor=3,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    return session


def inep_ca_bundle() -> Path:
    """Raízes do certifi mais o intermediário do Inep, em um arquivo PEM."""
    bundle = INPUT / "inep_ca_bundle.pem"
    if not bundle.exists():
        INPUT.mkdir(parents=True, exist_ok=True)
        r = _session().get(INEP_INTERMEDIATE_URL, timeout=60)
        r.raise_for_status()
        der = r.content
        digest = hashlib.sha256(der).hexdigest()
        if digest != INEP_INTERMEDIATE_SHA256:
            raise ValueError(
                f"{INEP_INTERMEDIATE_URL}: SHA-256 {digest} difere do fixado "
                f"({INEP_INTERMEDIATE_SHA256}); o certificado não foi usado"
            )
        bundle.write_text(
            Path(certifi.where()).read_text()
            + "\n"
            + ssl.DER_cert_to_PEM_cert(der)
        )
    return bundle


def download(url: str) -> Path:
    """Baixa `url` para `INPUT`, a menos que o arquivo já esteja lá."""
    destino = INPUT / url.rsplit("/", 1)[-1]
    if destino.exists():
        return destino
    INPUT.mkdir(parents=True, exist_ok=True)
    with _session().get(
        url,
        headers=HEADERS,
        verify=str(inep_ca_bundle()),
        stream=True,
        timeout=600,
    ) as r:
        r.raise_for_status()
        parcial = destino.with_suffix(destino.suffix + ".part")
        with open(parcial, "wb") as f:
            for chunk in r.iter_content(chunk_size=1 << 20):
                f.write(chunk)
        parcial.rename(destino)
    print(f"baixado {destino.name}")
    return destino


def _xlsx(fonte: Fonte) -> Path:
    arquivo = download(fonte.url)
    if fonte.membro is None:
        return arquivo
    destino = INPUT / fonte.membro
    if not destino.exists():
        # Extrai para `.part` e só renomeia no fim, para uma extração
        # interrompida não deixar um .xlsx incompleto no cache.
        parcial = destino.with_suffix(destino.suffix + ".part")
        try:
            with (
                zipfile.ZipFile(arquivo) as z,
                z.open(fonte.membro) as src,
                open(parcial, "wb") as dst,
            ):
                shutil.copyfileobj(src, dst)
        except BaseException:
            parcial.unlink(missing_ok=True)
            raise
        parcial.rename(destino)
    return destino


def read_inep(fonte: Fonte) -> pd.DataFrame:
    """Lê a primeira aba da planilha, como texto, e aplica o `rename`.

    As planilhas trazem linhas de nota antes do cabeçalho (2011-2013, 2015 e
    2019) e asteriscos nos nomes das colunas (`MEDIA_INSE*`). O cabeçalho é a
    primeira linha cuja primeira célula começa com `CO`/`NU_ANO`.
    """
    raw = (
        pd.read_excel(_xlsx(fonte), sheet_name=0, dtype=str, header=None)
        .dropna(how="all")
        .dropna(how="all", axis=1)
    )
    primeira = raw.iloc[:, 0].astype(str)
    linha = primeira[primeira.str.startswith(("CO", "NU_ANO"))].index[0]
    df = raw.loc[linha:].iloc[1:].copy()
    df.columns = [str(c).strip().rstrip("*").strip() for c in raw.loc[linha]]

    faltando = set(fonte.rename) - set(df.columns)
    if faltando:
        raise KeyError(f"{fonte.url}: colunas ausentes {sorted(faltando)}")

    df = df[list(fonte.rename)].rename(columns=fonte.rename)
    df = df.apply(lambda s: s.str.strip())
    for coluna, mapa in fonte.recode.items():
        df[coluna] = df[coluna].replace(mapa)
    return df


def clean(df: pd.DataFrame, ano: int) -> pd.DataFrame:
    """Tratamentos comuns a todas as tabelas.

    - `ano` da edição (as planilhas de 2019 e anteriores não têm a coluna);
    - `sigla_uf` a partir do código IBGE da UF (`id_uf`), que é descartado;
    - `quantidade_alunos_inse` como inteiro;
    - `inse` nulo nos estratos sem alunos (`quantidade_alunos_inse` 0 ou
      vazia): o Inep preenche esses estratos com média 0, que não é um valor
      da escala;
    - percentual vazio vira 0 quando a linha tem algum percentual preenchido:
      em 2023 o Inep deixa em branco os níveis sem alunos (até 2021 escrevia
      0), e os preenchidos dessas linhas já somam 100;
    - linhas repetidas por inteiro descartadas (a planilha de municípios de
      2023 traz 54.165 cópias exatas).
    """
    df = df.copy()
    df.insert(0, "ano", ano)

    if "id_uf" in df.columns:
        df["sigla_uf"] = df["id_uf"].map(SIGLA_UF)
        sem_sigla = df.loc[df["sigla_uf"].isna(), "id_uf"].unique()
        if len(sem_sigla):
            raise ValueError(f"{ano}: código de UF sem sigla {sem_sigla}")
        df = df.drop(columns="id_uf")

    df["quantidade_alunos_inse"] = pd.to_numeric(
        df["quantidade_alunos_inse"], errors="raise"
    ).astype("Int64")
    sem_alunos = df["quantidade_alunos_inse"].fillna(0).eq(0)
    df.loc[sem_alunos, "inse"] = None

    percentuais = [c for c in PERCENTUAIS if c in df.columns]
    if percentuais:
        com_algum = df[percentuais].notna().any(axis=1)
        df.loc[com_algum, percentuais] = df.loc[com_algum, percentuais].fillna(
            "0"
        )

    antes = len(df)
    df = df.drop_duplicates()
    if len(df) < antes:
        print(f"{ano}: {antes - len(df)} linhas repetidas descartadas")
    return df


def build_table(
    table_id: str,
    fontes: dict[int, Fonte],
    colunas: list[str],
    chave: list[str],
) -> pd.DataFrame:
    """Lê todas as edições, limpa, valida a chave e grava o parquet."""
    partes = [
        clean(read_inep(fonte), ano) for ano, fonte in sorted(fontes.items())
    ]
    df = pd.concat(partes, ignore_index=True)

    for coluna in colunas:
        if coluna not in df.columns:
            df[coluna] = None
    df = df[colunas]

    duplicadas = df.duplicated(chave, keep=False)
    if duplicadas.any():
        raise ValueError(
            f"{table_id}: {duplicadas.sum()} linhas com chave {chave} repetida\n"
            f"{df[duplicadas].head()}"
        )

    write_parquet(df, table_id)
    print(f"{table_id}: linhas por ano {df.groupby('ano').size().to_dict()}")
    return df


def _write_strings(df: pd.DataFrame, path: Path) -> None:
    tabela = pa.Table.from_pandas(df, preserve_index=False)
    schema = pa.schema([(c, pa.string()) for c in tabela.column_names])
    pq.write_table(tabela.cast(schema), path, compression="snappy")


def write_parquet(
    df: pd.DataFrame, table_id: str, partition: str | None = "ano"
) -> Path:
    """Grava `output/<table_id>/[ano=<ano>/]data.parquet`, com todas as colunas texto.

    A staging é toda STRING (o modelo dbt faz `safe_cast`). A conversão é
    feita pelo arrow, e não por `astype(str)`, para que nulos sigam nulos e
    inteiros não virem "57100.0".
    """
    destino = OUTPUT / table_id
    shutil.rmtree(destino, ignore_errors=True)
    if partition is None:
        destino.mkdir(parents=True)
        _write_strings(df, destino / "data.parquet")
        return destino
    for valor, parte in df.groupby(partition):
        pasta = destino / f"{partition}={valor}"
        pasta.mkdir(parents=True)
        _write_strings(parte.drop(columns=partition), pasta / "data.parquet")
    return destino


def upload(table_id: str) -> int:
    """Sobe `output/<table_id>` para `basedosdados-dev.<dataset>_staging.<table_id>`."""
    import basedosdados as bd

    # O bucket é requester-pays.
    original = gcs.Client.bucket

    def bucket(self, bucket_name, user_project=None):
        return original(self, bucket_name, user_project=BILLING_PROJECT)

    gcs.Client.bucket = bucket

    # O projeto e o bucket da staging vêm do ~/.basedosdados/config.toml, não
    # de BILLING_PROJECT. Confere antes de apagar ou subir qualquer coisa.
    storage = bd.Storage(dataset_id=DATASET_ID, table_id=table_id)
    tabela = bd.Table(dataset_id=DATASET_ID, table_id=table_id)
    staging = tabela.table_full_name["staging"]
    if (
        not staging.startswith(f"{BILLING_PROJECT}.")
        or storage.bucket_name != BILLING_PROJECT
        or tabela.bucket_name != BILLING_PROJECT
    ):
        raise RuntimeError(
            f"a staging configurada é {staging} (bucket {storage.bucket_name}), "
            f"não {BILLING_PROJECT}; ajuste o ~/.basedosdados/config.toml"
        )

    storage.delete_table(mode="staging", not_found_ok=True)
    tabela.create(
        path=str(OUTPUT / table_id),
        source_format="parquet",
        if_table_exists="replace",
        if_storage_data_exists="replace",
        if_dataset_exists="pass",
    )
    n = int(
        bd.read_sql(
            f"select count(*) n from `{staging}`",
            billing_project_id=BILLING_PROJECT,
            from_file=True,
        )["n"].iloc[0]
    )
    print(f"{table_id}: {n} linhas em {staging}")
    return n
