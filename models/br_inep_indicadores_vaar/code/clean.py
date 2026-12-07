"""Limpa os Indicadores da Complementação-VAAR (Inep) em CSV para o staging.

Uso:
    uv run python models/br_inep_indicadores_vaar/code/clean.py [--upload] [tabela ...]

Com ``--upload``, cada tabela limpa é enviada ao staging de ``basedosdados-dev``
(``br_inep_indicadores_vaar_staging.<tabela>``) pelo pacote ``basedosdados``.
As tabelas de produção são materializadas pelo merge do PR, nunca por este
script.

Lê ``input/`` (ao lado deste script), baixado de
https://www.gov.br/inep/pt-br/areas-de-atuacao/pesquisas-estatisticas-e-indicadores/fundeb/bases-de-dados/indicadores-da-complementacao-vaar
e escreve um CSV por tabela em ``output/<tabela>/<tabela>.csv``. As duas pastas
são ignoradas pelo git (``models/**/input/`` e ``models/**/output/``).

Nenhuma tabela é particionada: a maior (``aluno_saeb``) tem ~0,5 GB por ano,
abaixo do limiar de 1 GB por partição adotado para particionar.

A arquitetura (``architecture/*.csv``) é a fonte da verdade: dá a ordem das
colunas, o tipo e, em ``original_name``, a coluna de origem de cada exercício
(``2025=X | 2026=Y``). Todas as colunas saem como texto; o modelo dbt faz o
``safe_cast``. Transformações aplicadas:

* ``sigla_uf``, ``id_municipio`` e ``rede`` derivam do código do ente
  (2 dígitos = rede estadual da UF; 7 dígitos = rede municipal);
* marcadores de ausência do Inep (``-``, ``*``, ``.``, ``Menos de 10
  estudantes``, ``Ausência de dados do Saeb``) viram nulo;
* condicionalidade III de 2025: proporções publicadas como desempenho
  *inadequado* viram adequado (``1 - x``) e os índices de desigualdade trocam
  de sinal, para manter o sentido dos exercícios seguintes. A conversão é
  conferida contra o exercício de 2026, que usa os mesmos dados do Saeb;
* ``resultado_melhoria_aprendizagem`` é codificada (ver ``DICIONARIO``).

O script falha com qualquer valor fora do domínio esperado.
"""

import csv
import re
import shutil
import sys
import zipfile
from collections import Counter
from pathlib import Path

import basedosdados as bd
import pandas as pd

DATA_DIR = Path(__file__).parent
INPUT = DATA_DIR / "input"
OUTPUT = DATA_DIR / "output"
ARCH_DIR = DATA_DIR / "architecture"

DATASET_ID = "br_inep_indicadores_vaar"
BILLING_PROJECT = "basedosdados-dev"

SOURCES = {
    "condicionalidade_iii": {
        2025: "2025/cond3/RESULTADOS_CONDICIONALIDADE_III_VAAR_FUNDEB_FINANCEIRO_2025_V1.xlsx",
        2026: "2026/tabela_publica_condicionalidade_III_VAAR_fundeb_2026.xlsx",
        2027: "2027/tabela_publica_condicionalidade_iii_vaar_fundeb_financeiro_2027_v1.xlsx",
    },
    "atendimento": {
        2025: "2025/resultados_indicador_atendimento_vaar_fundeb_financeiro_2025_v2.xlsx",
        2026: "2026/tabela_publica_vaar_atendimento_fundeb_financeiro_2026_v2_1.xlsx",
        2027: "2027/tabela_publica_vaar_atendimento_fundeb_financeiro_2027_v1.xlsx",
    },
    "aprendizagem": {
        2025: "2025/resultados_indicador_aprendizagem_vaar_fundeb_financeiro_2025_v5.xlsx",
        2026: "2026/tabela_publica_vaar_aprendizagem_fundeb_financeiro_2026_v2_1.xlsx",
        2027: "2027/tabela_publica_vaar_aprendizagem_fundeb_financeiro_2027_v1.xlsx",
    },
    "coeficiente_distribuicao": {
        2023: "2025/coeficientes_vaar_exercicio_2023_v2_para_fnde.xls",
        2024: "2025/coeficientes_vaar_exercicio_2024_v3_para_fnde.xls",
    },
    "aluno_saeb": {
        2019: "2025/base_dados_saeb_2019_VAAR.zip",
        2023: "2025/base_dados_saeb_2023_VAAR.zip",
    },
}

# Anos de referência (inicial, final) comparados em cada exercício.
ANOS_SAEB = {2025: (2019, 2023), 2026: (2019, 2023), 2027: (2023, 2025)}
ANOS_CENSO = {2025: (2022, 2023), 2026: (2023, 2024), 2027: (2024, 2025)}
ANOS_REFERENCIA = {
    "condicionalidade_iii": ("ano_saeb", ANOS_SAEB),
    "aprendizagem": ("ano_saeb", ANOS_SAEB),
    "atendimento": ("ano_censo", ANOS_CENSO),
}

EXPECTED_ROWS = {
    "condicionalidade_iii": {2025: 5595, 2026: 5596, 2027: 5596},
    "atendimento": {2025: 5595, 2026: 5596, 2027: 5596},
    "aprendizagem": {2025: 5595, 2026: 5596, 2027: 5596},
    "coeficiente_distribuicao": {2023: 2204, 2024: 3054},
    "aluno_saeb": {2019: 5_507_559, 2023: 5_536_107},
}

UF = {
    "11": "RO", "12": "AC", "13": "AM", "14": "RR", "15": "PA", "16": "AP",
    "17": "TO", "21": "MA", "22": "PI", "23": "CE", "24": "RN", "25": "PB",
    "26": "PE", "27": "AL", "28": "SE", "29": "BA", "31": "MG", "32": "ES",
    "33": "RJ", "35": "SP", "41": "PR", "42": "SC", "43": "RS", "50": "MS",
    "51": "MT", "52": "GO", "53": "DF",
}  # fmt: skip

NULL_TOKENS = {
    "",
    "-",
    "*",
    ".",
    "Menos que 10 estudantes",
    "Menos de 10 estudantes",
    "Ausência de dados do Saeb",
}
SIM_NAO = {"Sim", "Não"}

# Colunas de texto com domínio fechado, conferido na limpeza.
DOMINIOS = {
    "faixa_flutuacao_desigualdade_racial": SIM_NAO,
    "faixa_flutuacao_desigualdade_socioeconomica": SIM_NAO,
    "habilitado_condicionalidade_iii": SIM_NAO,
    "faixa_flutuacao_avanco_desempenho": SIM_NAO,
    "faixa_flutuacao_delta": SIM_NAO,
    "melhorou_atendimento": SIM_NAO,
    "habilitado_cinco_condicionalidades": SIM_NAO,
    "recebe_vaar_atendimento": SIM_NAO,
    "recebe_vaar_aprendizagem": SIM_NAO,
    "apresentou_evolucao_atendimento": SIM_NAO,
    "apresentou_evolucao_aprendizagem": SIM_NAO | {"Não há resultado do Saeb"},
    "apresentou_evolucao_ambos": SIM_NAO,
}

# Categorias publicadas pelo Inep -> chave do dicionário.
MELHORIA_APRENDIZAGEM = {
    "Não": "0",
    "Sim": "1",
    "Sim****": "2",
    "Sim*****": "3",
    "Não foi possível avaliar*": "4",
    "Não foi possível avaliar**": "5",
    "Não foi possível avaliar***": "6",
}

# (id_tabela, nome_coluna, chave, cobertura_temporal, valor)
DICIONARIO = [
    ("aprendizagem", "resultado_melhoria_aprendizagem", "0", "", "Não"),
    ("aprendizagem", "resultado_melhoria_aprendizagem", "1", "", "Sim"),
    (
        "aprendizagem",
        "resultado_melhoria_aprendizagem",
        "2",
        "2025(1)2026",
        "Sim, com excepcionalidade (publicado como Sim****): o ente fez o Saeb "
        "final, mas a apuração dos resultados foi impossibilitada (Resolução "
        "nº 11/2024); usa-se o indicador do Saeb inicial na ponderação das "
        "matrículas",
    ),
    (
        "aprendizagem",
        "resultado_melhoria_aprendizagem",
        "3",
        "2026(1)2027",
        "Sim, município novo (publicado como Sim*****): Boa Esperança do "
        "Norte/MT, criado em 2025, recebe a média dos indicadores dos "
        "municípios de origem (Nota Técnica Conjunta nº 64/2025)",
    ),
    (
        "aprendizagem",
        "resultado_melhoria_aprendizagem",
        "4",
        "",
        "Não foi possível avaliar (publicado como *): o ente não participou do "
        "Saeb inicial ou há insuficiência de observações para o cálculo",
    ),
    (
        "aprendizagem",
        "resultado_melhoria_aprendizagem",
        "5",
        "",
        "Não foi possível avaliar (publicado como **): o ente não participou "
        "do Saeb final ou há insuficiência de observações para o cálculo",
    ),
    (
        "aprendizagem",
        "resultado_melhoria_aprendizagem",
        "6",
        "",
        "Não foi possível avaliar (publicado como ***): o ente não participou "
        "de nenhuma das duas edições do Saeb ou há insuficiência de "
        "observações nos dois ciclos",
    ),
    ("aluno_saeb", "serie", "5", "", "5º ano do ensino fundamental"),
    ("aluno_saeb", "serie", "9", "", "9º ano do ensino fundamental"),
    (
        "aluno_saeb",
        "serie",
        "12",
        "",
        "3ª ou 4ª série do ensino médio tradicional",
    ),
    (
        "aluno_saeb",
        "serie",
        "13",
        "",
        "3ª ou 4ª série do ensino médio integrado",
    ),
    ("aluno_saeb", "ppi", "0", "", "Branco ou amarelo"),
    ("aluno_saeb", "ppi", "1", "", "Preto, pardo ou indígena"),
    ("aluno_saeb", "ppi_imputado", "0", "", "Não imputado"),
    ("aluno_saeb", "ppi_imputado", "1", "", "Imputado"),
    (
        "aluno_saeb",
        "grupo_nivel_socioeconomico",
        "1",
        "",
        "Baixo nível socioeconômico",
    ),
    ("aluno_saeb", "grupo_nivel_socioeconomico", "2", "", "Outros"),
    (
        "aluno_saeb",
        "grupo_nivel_socioeconomico",
        "3",
        "",
        "Alto nível socioeconômico",
    ),
]


def norm(text: object) -> str:
    return " ".join(str(text).split())


def read_architecture(table: str) -> list[dict[str, str]]:
    with open(ARCH_DIR / f"{table}.csv", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def source_column(original_name: str, year: int) -> str | None:
    """Nome da coluna de origem de um ano: ``2025=X | 2026=Y`` ou um nome só."""
    if not original_name:
        return None
    parts = [p.strip() for p in original_name.split("|")]
    by_year = dict(p.split("=", 1) for p in parts if re.match(r"^\d{4}=", p))
    if not by_year:
        return norm(original_name)
    return by_year.get(str(year))


def to_null(series: pd.Series) -> pd.Series:
    series = series.str.strip()
    return series.where(~series.isin(NULL_TOKENS) & series.notna())


def check_numeric(series: pd.Series, column: str, bq_type: str) -> pd.Series:
    values = pd.to_numeric(series, errors="coerce")
    bad = series.notna() & values.isna()
    if bad.any():
        raise ValueError(
            f"{column}: valores não numéricos {series[bad].unique()[:5]}"
        )
    if bq_type == "INT64":
        if (values.dropna() % 1 != 0).any():
            raise ValueError(f"{column}: valores não inteiros")
        return values.map(lambda v: None if pd.isna(v) else str(int(v)))
    return series


def ente_columns(code: pd.Series) -> pd.DataFrame:
    if not code.str.fullmatch(r"\d{2}|\d{7}").all():
        raise ValueError(
            f"códigos de ente inválidos: {code[~code.str.fullmatch(r'\d{2}|\d{7}')].unique()}"
        )
    estadual = code.str.len() == 2
    sigla = code.str[:2].map(UF)
    if sigla.isna().any():
        raise ValueError(f"UF desconhecida: {code[sigla.isna()].unique()}")
    return pd.DataFrame(
        {
            "sigla_uf": sigla,
            "id_municipio": code.where(~estadual),
            "rede": estadual.map({True: "estadual", False: "municipal"}),
        }
    )


def read_results(path: Path) -> pd.DataFrame:
    """Planilha de resultados de 2025-2027: nomes de máquina na linha 9."""
    sheet = pd.ExcelFile(path).sheet_names[-1]
    df = pd.read_excel(path, sheet_name=sheet, header=8, dtype=str)
    df.columns = [norm(c) for c in df.columns]
    code = df.iloc[:, 0].str.strip()
    # descarta notas de rodapé abaixo da tabela
    return df[code.str.fullmatch(r"\d{2}|\d{7}", na=False)].reset_index(
        drop=True
    )


def read_coeficientes(path: Path) -> pd.DataFrame:
    df = pd.read_excel(path, header=0, dtype=str)
    df.columns = [norm(c) for c in df.columns]
    return df


def build_from_architecture(
    table: str, raw: pd.DataFrame, year: int, code_column: str
) -> pd.DataFrame:
    arch = read_architecture(table)
    code = raw[code_column].str.strip()
    out = pd.DataFrame(index=raw.index)
    ente = ente_columns(code)
    for row in arch:
        name, bq_type = row["name"], row["bigquery_type"]
        if name in ente:
            out[name] = ente[name]
            continue
        if table in ANOS_REFERENCIA and name.endswith(("_inicial", "_final")):
            prefix, anos = ANOS_REFERENCIA[table]
            if name == f"{prefix}_inicial":
                out[name] = str(anos[year][0])
                continue
            if name == f"{prefix}_final":
                out[name] = str(anos[year][1])
                continue
        src = source_column(row["original_name"], year)
        if src is None:
            out[name] = None
            continue
        if src not in raw.columns:
            raise KeyError(f"{table} {year}: coluna {src!r} ausente na fonte")
        values = to_null(raw[src].astype("string"))
        if bq_type in ("INT64", "FLOAT64"):
            values = check_numeric(values, f"{table}.{name} {year}", bq_type)
        if name in DOMINIOS:
            extra = set(values.dropna()) - DOMINIOS[name]
            if extra:
                raise ValueError(
                    f"{table}.{name} {year}: valores fora do domínio {extra}"
                )
        out[name] = values
    if not (out["ano"] == str(year)).all():
        raise ValueError(
            f"{table}: ano diferente de {year}: {out['ano'].unique()}"
        )
    return out[[row["name"] for row in arch]].astype("string")


def convert_cond_iii_2025(df: pd.DataFrame) -> pd.DataFrame:
    """2025 publica a proporção inadequada; passa para adequada e troca o sinal."""
    df = df.copy()

    def fmt(values: pd.Series) -> pd.Series:
        return values.map(
            lambda v: None if pd.isna(v) else repr(round(float(v), 12))
        )

    for col in [
        "proporcao_ppi_adequado_inicial",
        "proporcao_ppi_adequado_final",
        "proporcao_nse_baixo_adequado_inicial",
        "proporcao_nse_baixo_adequado_final",
    ]:
        df[col] = fmt(1 - pd.to_numeric(df[col]))
    for col in [
        "indice_desigualdade_racial",
        "indice_desigualdade_racial_ajustado",
        "indice_desigualdade_socioeconomica",
        "indice_desigualdade_socioeconomica_ajustado",
    ]:
        df[col] = fmt(-pd.to_numeric(df[col]))
    return df


def check_cond_iii_conversion(df25: pd.DataFrame, df26: pd.DataFrame) -> None:
    keys = ["sigla_uf", "id_municipio", "rede"]
    merged = df25.merge(df26, on=keys, suffixes=("_25", "_26"))
    for col in [
        "proporcao_ppi_adequado_inicial",
        "proporcao_ppi_adequado_final",
        "proporcao_nse_baixo_adequado_inicial",
        "proporcao_nse_baixo_adequado_final",
        "indice_desigualdade_racial",
        "indice_desigualdade_socioeconomica",
    ]:
        a = pd.to_numeric(merged[f"{col}_25"])
        b = pd.to_numeric(merged[f"{col}_26"])
        both = a.notna() & b.notna()
        diff = (a[both] - b[both]).abs().max()
        # as fontes arredondam na 6ª casa; o índice soma dois desses erros
        if diff > 3e-6:
            raise ValueError(
                f"condicionalidade_iii 2025 x 2026: {col} difere em {diff}"
            )
        print(
            f"  conversão 2025 conferida: {col} ({both.sum()} entes, dif. máx {diff:.1e})"
        )


def clean_resultados(table: str) -> pd.DataFrame:
    frames = {}
    for year, rel in SOURCES[table].items():
        raw = read_results(INPUT / rel)
        df = build_from_architecture(table, raw, year, raw.columns[0])
        if table == "condicionalidade_iii" and year == 2025:
            df = convert_cond_iii_2025(df)
        if table == "aprendizagem":
            col = "resultado_melhoria_aprendizagem"
            unknown = set(df[col].dropna()) - set(MELHORIA_APRENDIZAGEM)
            if unknown:
                raise ValueError(f"{col} {year}: categorias novas {unknown}")
            df[col] = df[col].map(MELHORIA_APRENDIZAGEM)
        frames[year] = df
    if table == "condicionalidade_iii":
        check_cond_iii_conversion(frames[2025], frames[2026])
    return pd.concat(frames.values(), ignore_index=True)


def clean_coeficiente_distribuicao() -> pd.DataFrame:
    table = "coeficiente_distribuicao"
    frames = []
    for year, rel in SOURCES[table].items():
        raw = read_coeficientes(INPUT / rel)
        df = build_from_architecture(table, raw, year, "Código IBGE")
        if not (df["sigla_uf"] == raw["UF"].str.strip()).all():
            raise ValueError(f"{table} {year}: UF não bate com o código IBGE")
        df["data_registro"] = pd.to_datetime(
            df["data_registro"], format="%d/%m/%Y"
        ).dt.strftime("%Y-%m-%d")
        for col, total in [
            ("coeficiente_distribuicao_atendimento", 0.5),
            ("coeficiente_distribuicao_aprendizagem", 0.5),
            ("coeficiente_distribuicao_total", 1.0),
        ]:
            soma = pd.to_numeric(df[col]).sum()
            if abs(soma - total) > 1e-4:
                raise ValueError(
                    f"{table} {year}: {col} soma {soma}, esperado {total}"
                )
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def clean_aluno_saeb(path: Path) -> dict[int, int]:
    """Escreve o CSV em blocos; os microdados têm ~5,5 milhões de linhas por ano."""
    table = "aluno_saeb"
    arch = read_architecture(table)
    columns = [row["name"] for row in arch]
    counts: dict[int, int] = {}
    first = True
    for year, rel in SOURCES[table].items():
        src = {
            r["name"]: source_column(r["original_name"], year) for r in arch
        }
        with zipfile.ZipFile(INPUT / rel) as zf:
            (member,) = zf.namelist()
            with zf.open(member) as fh:
                reader = pd.read_csv(
                    fh, sep=";", dtype=str, chunksize=1_000_000
                )
                counts[year] = 0
                for chunk in reader:
                    chunk = chunk.apply(lambda s: s.str.strip())
                    out = pd.DataFrame(index=chunk.index)
                    for name in columns:
                        out[name] = chunk[src[name]]
                    if not (out["ano"] == str(year)).all():
                        raise ValueError(
                            f"{table}: id_saeb diferente de {year}"
                        )
                    dep = out["rede"]
                    ente = chunk["co_ente"]
                    ok = ((dep == "2") & (ente == out["sigla_uf"])) | (
                        (dep == "3") & (ente == out["id_municipio"])
                    )
                    if not ok.all():
                        raise ValueError(
                            f"{table} {year}: co_ente não bate com a rede"
                        )
                    out["rede"] = dep.map({"2": "estadual", "3": "municipal"})
                    out["sigla_uf"] = out["sigla_uf"].map(UF)
                    for name in ["ppi", "grupo_nivel_socioeconomico"]:
                        out[name] = out[name].where(out[name] != ".")
                    for name, domain in [
                        ("sigla_uf", set(UF.values())),
                        ("rede", {"estadual", "municipal"}),
                        ("serie", {"5", "9", "12", "13"}),
                        ("ppi", {"0", "1"}),
                        ("ppi_imputado", {"0", "1"}),
                        ("grupo_nivel_socioeconomico", {"1", "2", "3"}),
                    ]:
                        extra = set(out[name].dropna()) - domain
                        if extra or (
                            name in ("sigla_uf", "rede", "serie")
                            and out[name].isna().any()
                        ):
                            raise ValueError(
                                f"{table}.{name} {year}: valores {extra or 'nulos'}"
                            )
                    for name in [
                        "proficiencia_matematica",
                        "proficiencia_lingua_portuguesa",
                        "peso_aluno",
                    ]:
                        check_numeric(
                            out[name], f"{table}.{name} {year}", "FLOAT64"
                        )
                    out.to_csv(
                        path,
                        mode="w" if first else "a",
                        header=first,
                        index=False,
                        lineterminator="\n",
                    )
                    first = False
                    counts[year] += len(out)
    return counts


def write(df: pd.DataFrame, table: str) -> Path:
    path = OUTPUT / table / f"{table}.csv"
    path.parent.mkdir(parents=True)
    df.to_csv(path, index=False, lineterminator="\n")
    return path


def check_counts(table: str, counts: dict[int, int]) -> None:
    if counts != EXPECTED_ROWS[table]:
        raise ValueError(
            f"{table}: linhas {counts}, esperado {EXPECTED_ROWS[table]}"
        )


def upload(table: str) -> None:
    """Sobe ``output/<tabela>/`` para o staging de dev"""

    bd.Table(dataset_id=DATASET_ID, table_id=table).create(
        path=OUTPUT / table,
        source_format="csv",
        if_table_exists="replace",
        if_storage_data_exists="replace",
        if_dataset_exists="pass",
    )


def main(tables: list[str], to_upload: bool = False) -> None:
    for table in tables:
        print(f"== {table}")
        shutil.rmtree(OUTPUT / table, ignore_errors=True)
        if table == "aluno_saeb":
            path = OUTPUT / table / f"{table}.csv"
            path.parent.mkdir(parents=True)
            counts = clean_aluno_saeb(path)
        elif table == "dicionario":
            columns = [row["name"] for row in read_architecture(table)]
            df = pd.DataFrame(DICIONARIO, columns=columns)
            path = write(df, table)
            counts = {}
        else:
            if table == "coeficiente_distribuicao":
                df = clean_coeficiente_distribuicao()
            else:
                df = clean_resultados(table)
            counts = dict(sorted(Counter(map(int, df["ano"])).items()))
            path = write(df, table)
        if table != "dicionario":
            check_counts(table, counts)
        if to_upload:
            # Para na primeira falha: não segue para as próximas tabelas.
            upload(table)


if __name__ == "__main__":
    ALL = [
        "condicionalidade_iii",
        "atendimento",
        "aprendizagem",
        "coeficiente_distribuicao",
        "dicionario",
        "aluno_saeb",
    ]
    args = sys.argv[1:]
    to_upload = "--upload" in args
    tables = [a for a in args if a != "--upload"]
    unknown = set(tables) - set(ALL)
    if unknown:
        sys.exit(f"tabelas desconhecidas: {sorted(unknown)}")
    main(tables or ALL, to_upload=to_upload)
