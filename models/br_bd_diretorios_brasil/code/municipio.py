"""Atualiza a tabela `br_bd_diretorios_brasil.municipio` com a API de
Localidades do IBGE.

- atualiza `nome` dos municípios existentes com o nome do IBGE;
- acrescenta municípios que existem no IBGE e não existem na tabela, com as
  colunas que a API fornece (ids e nomes de UF, região, mesorregião,
  microrregião, região imediata e região intermediária);
- preenche `id_municipio_bcb` nulo a partir do arquivo ASPB008 do BCB,
  cruzando por nome normalizado + UF (ids já preenchidos não são alterados);
- NÃO altera nenhuma outra coluna dos municípios existentes. Ids que não vêm
  dessas fontes (`id_municipio_tse`, `id_municipio_rf`, `id_comarca`,
  `id_regiao_saude`, `centroide`, ...) continuam como estão.
"""

import re
import time
import unicodedata
from io import BytesIO
from pathlib import Path

import basedosdados as bd
import pandas as pd
import requests

DATASET_ID = "br_bd_diretorios_brasil"
TABLE_ID = "municipio"
BILLING_PROJECT_ID = "basedosdados-dev"

IBGE_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"
# Arquivo ASPB008 do BCB (mensageria do SPB): código, nome e UF dos municípios.
# Apesar da extensão `.xls`, o conteúdo é um xlsx.
BCB_URL = (
    "https://www.bcb.gov.br/content/estabilidadefinanceira/"
    "mensageria_spb/ASPB008%20(2).xls"
)

COLUMNS_IBGE = [
    "id_municipio",
    "id_municipio_6",
    "nome",
    "id_regiao_imediata",
    "nome_regiao_imediata",
    "id_regiao_intermediaria",
    "nome_regiao_intermediaria",
    "id_microrregiao",
    "nome_microrregiao",
    "id_mesorregiao",
    "nome_mesorregiao",
    "id_uf",
    "sigla_uf",
    "nome_uf",
    "nome_regiao",
]


def get_key_val(d: dict | None, *path):
    """Percorre dicionários aninhados; devolve None se faltar algum nível."""
    for key in path:
        if not isinstance(d, dict):
            return None
        d = d.get(key)
    return d


def download_ibge(retries: int = 3, timeout: int = 60) -> pd.DataFrame:
    """Baixa os municípios da API do IBGE e devolve com o esquema da BD."""
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(IBGE_URL, timeout=timeout)
            response.raise_for_status()
            break
        except requests.RequestException:
            if attempt == retries:
                raise
            time.sleep(2 * attempt)

    rows = []
    # pyrefly: ignore [unbound-name]
    for item in response.json():
        # Alguns municípios vêm sem microrregião/mesorregião; a UF e a região
        # podem então ser lidas pela região imediata.
        uf = get_key_val(
            item, "microrregiao", "mesorregiao", "UF"
        ) or get_key_val(item, "regiao-imediata", "regiao-intermediaria", "UF")
        rows.append(
            {
                "id_municipio": str(item["id"]),
                "id_municipio_6": str(item["id"])[:6],
                "nome": item["nome"],
                "id_regiao_imediata": get_key_val(
                    item, "regiao-imediata", "id"
                ),
                "nome_regiao_imediata": get_key_val(
                    item, "regiao-imediata", "nome"
                ),
                "id_regiao_intermediaria": get_key_val(
                    item, "regiao-imediata", "regiao-intermediaria", "id"
                ),
                "nome_regiao_intermediaria": get_key_val(
                    item, "regiao-imediata", "regiao-intermediaria", "nome"
                ),
                "id_microrregiao": get_key_val(item, "microrregiao", "id"),
                "nome_microrregiao": get_key_val(item, "microrregiao", "nome"),
                "id_mesorregiao": get_key_val(
                    item, "microrregiao", "mesorregiao", "id"
                ),
                "nome_mesorregiao": get_key_val(
                    item, "microrregiao", "mesorregiao", "nome"
                ),
                "id_uf": get_key_val(uf, "id"),
                "sigla_uf": get_key_val(uf, "sigla"),
                "nome_uf": get_key_val(uf, "nome"),
                "nome_regiao": get_key_val(uf, "regiao", "nome"),
            }
        )

    df = pd.DataFrame(rows, columns=COLUMNS_IBGE, dtype=str)
    for col in df.columns:
        df[col] = df[col].map(lambda v: None if pd.isna(v) else str(v))
    return df.drop_duplicates(subset=["id_municipio"])


def normalize_name(name: str) -> str:
    """Minúsculas, sem acentos e sem pontuação, para cruzar nomes."""
    ascii_name = (
        # pyrefly: ignore [unnecessary-type-conversion]
        unicodedata.normalize("NFKD", str(name))
        .encode("ascii", "ignore")
        .decode()
        .lower()
    )
    return re.sub(r"[^a-z0-9]+", " ", ascii_name).strip()


def download_bcb(retries: int = 3, timeout: int = 60) -> pd.DataFrame:
    """Baixa o arquivo de municípios do BCB e devolve `id_municipio_bcb`,
    `nome` e `sigla_uf`, mais a chave `nome_normalizado`."""
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(BCB_URL, timeout=timeout)
            response.raise_for_status()
            break
        except requests.RequestException:
            if attempt == retries:
                raise
            time.sleep(2 * attempt)

    # O cabeçalho do arquivo é `<CodMun>`, `<NomeMun>`, `<UF>`.
    # pyrefly: ignore [unbound-name]
    df = pd.read_excel(BytesIO(response.content), dtype=str, engine="openpyxl")
    df.columns = ["id_municipio_bcb", "nome", "sigla_uf"]
    df = df.dropna(subset=["id_municipio_bcb", "nome", "sigla_uf"])
    df["id_municipio_bcb"] = df["id_municipio_bcb"].str.strip()
    df["sigla_uf"] = df["sigla_uf"].str.strip().str.upper()
    df["nome_normalizado"] = df["nome"].map(normalize_name)
    return df.drop_duplicates(subset=["nome_normalizado", "sigla_uf"])


def fill_id_bcb(df: pd.DataFrame, df_bcb: pd.DataFrame) -> pd.DataFrame:
    """Preenche `id_municipio_bcb` nulo cruzando por nome normalizado + UF.

    Só toca em linhas sem id; ids já preenchidos nunca são sobrescritos.
    """
    df = df.copy()
    missing = df["id_municipio_bcb"].isna()
    if not missing.any():
        return df

    chave = pd.MultiIndex.from_arrays(
        [df["nome"].map(normalize_name), df["sigla_uf"]]
    )
    df_map = df_bcb.set_index(["nome_normalizado", "sigla_uf"])[
        "id_municipio_bcb"
    ]
    found = pd.Series(df_map.reindex(chave).to_numpy(), index=df.index)

    df.loc[missing, "id_municipio_bcb"] = found[missing]

    filled = missing & found.notna()
    if filled.any():
        print(f"id_municipio_bcb preenchido para {filled.sum()}:")
        print(
            df.loc[
                filled,
                ["id_municipio", "sigla_uf", "nome", "id_municipio_bcb"],
            ].to_string(index=False)
        )
    no_match = missing & found.isna()
    if no_match.any():
        print(f"Sem correspondência no BCB ({no_match.sum()}):")
        print(
            df.loc[no_match, ["id_municipio", "sigla_uf", "nome"]].to_string(
                index=False
            )
        )
    return df


def read_existing(billing_project_id: str) -> pd.DataFrame:
    """Lê a tabela atual em produção, tudo como string."""
    df = bd.read_sql(
        f"select * from `basedosdados.{DATASET_ID}.{TABLE_ID}`",
        billing_project_id=billing_project_id,
    )
    df["id_municipio"] = df["id_municipio"].astype(str).str.strip()
    return df


def build_final(
    df_existing: pd.DataFrame,
    df_ibge: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Atualiza `nome` e acrescenta municípios novos. Nada mais é alterado.

    Devolve a tabela final e o dicionário de nomes antigos e novos.
    """
    df_final = df_existing.copy()
    nome_ibge = df_ibge.set_index("id_municipio")["nome"]

    ids_existentes = df_final["id_municipio"]
    novo_nome = ids_existentes.map(nome_ibge)
    mudou = novo_nome.notna() & (novo_nome != df_final["nome"])

    diff = pd.DataFrame(
        {
            "id_municipio": ids_existentes[mudou],
            "sigla_uf": df_final.loc[mudou, "sigla_uf"],
            "nome_antigo": df_final.loc[mudou, "nome"],
            "nome_novo": novo_nome[mudou],
        }
    ).sort_values(["sigla_uf", "id_municipio"])
    if not diff.empty:
        print(diff.to_string(index=False))

    df_final.loc[mudou, "nome"] = novo_nome[mudou]

    novos = df_ibge[~df_ibge["id_municipio"].isin(df_final["id_municipio"])]
    if not novos.empty:
        print(f"Municípios novos no IBGE ({len(novos)}):")
        print(
            novos[["id_municipio", "sigla_uf", "nome"]].to_string(index=False)
        )
        df_final = pd.concat([df_final, novos], ignore_index=True)[
            list(df_existing.columns)
        ]

    ausentes = df_existing[
        ~df_existing["id_municipio"].isin(df_ibge["id_municipio"])
    ]
    if not ausentes.empty:
        print(
            f"Aviso: {len(ausentes)} município(s) da BD não estão no IBGE "
            "(mantidos):"
        )
        print(
            ausentes[["id_municipio", "sigla_uf", "nome"]].to_string(
                index=False
            )
        )

    sem_ids = df_final[
        df_final["id_municipio_tse"].isna()
        | df_final["id_municipio_bcb"].isna()
    ]
    if not sem_ids.empty:
        print(
            f"Pendente: {len(sem_ids)} município(s) sem id_municipio_tse ou "
            "id_municipio_bcb (preencher manualmente):"
        )
        print(
            sem_ids[
                [
                    "id_municipio",
                    "sigla_uf",
                    "nome",
                    "id_municipio_tse",
                    "id_municipio_bcb",
                ]
            ].to_string(index=False)
        )

    return df_final.sort_values("id_municipio").reset_index(drop=True), diff


if __name__ == "__main__":
    billing_project_id = BILLING_PROJECT_ID
    upload = True

    root_dir = Path(__file__).parent.parent.parent.parent
    output_dir = root_dir / "tmp" / DATASET_ID / TABLE_ID / "output"
    output_dir.mkdir(exist_ok=True, parents=True)

    df_existing = read_existing(billing_project_id)
    df_ibge = download_ibge()
    df_final, dicionario = build_final(df_existing, df_ibge)
    df_final = fill_id_bcb(df_final, download_bcb())

    output_path = output_dir / "municipio.csv"
    df_final.to_csv(output_path, index=False, encoding="utf-8")
    print(f"Arquivo salvo em {output_path}")

    dicionario_path = (
        root_dir
        / "tmp"
        / DATASET_ID
        / TABLE_ID
        / "municipio_nomes_antigos_novos.csv"
    )
    dicionario.to_csv(dicionario_path, index=False, encoding="utf-8")
    print(f"Dicionário de nomes salvo em {dicionario_path}")

    if upload:
        from pipelines.utils.tasks import _upload_to_gcs

        _upload_to_gcs(
            data_path=output_path,
            dataset_id=DATASET_ID,
            table_id=TABLE_ID,
            bucket_name="basedosdados-dev",
        )
