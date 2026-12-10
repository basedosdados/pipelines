"""
Utils for br_ibama_fiscalizacao.

Funções puras (sem prefect) de download e tratamento. Gera um parquet por tabela, com
todas as colunas STRING; o dbt faz o ``safe_cast`` e calcula o ``ano``.
"""

from __future__ import annotations

import csv
import logging
import re
import shutil
import zipfile
from collections import Counter
from datetime import date
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from pipelines.datasets.br_ibama_fiscalizacao.constants import (
    BLOB_BASE,
    SOURCE_FILES,
)

log = logging.getLogger("br_ibama_fiscalizacao")

csv.field_size_limit(10**9)

AUTO_COLS = [
    "sigla_uf",
    "id_municipio",
    "id_auto",
    "numero_auto_infracao",
    "serie_auto_infracao",
    "data_auto",
    "tipo_auto",
    "tipo_infracao",
    "gravidade",
    "valor_multa",
    "moeda",
    "situacao_debito",
    "situacao_auto",
    "situacao_auto_aie",
    "indicador_cancelado",
    "tipo_pessoa_infrator",
    "cpf_cnpj_infrator",
    "nome_infrator",
    "latitude",
    "longitude",
    "data_ultima_alteracao",
    "data_extracao",
]

EMBARGO_COLS = [
    "sigla_uf",
    "id_municipio",
    "id_embargo",
    "numero_tad",
    "serie_tad",
    "data_embargo",
    "id_auto",
    "numero_auto_infracao",
    "area_ha",
    "tipo_area",
    "nome_imovel",
    "tipo_pessoa_embargado",
    "cpf_cnpj_embargado",
    "nome_embargado",
    "latitude",
    "longitude",
    "geometria",
    "situacao_embargo",
    "situacao_embargo_aie",
    "indicador_cancelado",
    "indicador_desembargado",
    "data_desembargo",
    "data_ultima_alteracao",
    "data_extracao",
]


# ----------------------------------------------------------------------- download
def source_last_modified(names: list[str]) -> date:
    """maior Last-Modified dos arquivos, em data de brasília; só faz HEAD."""
    dates = []
    for name in names:
        remote, _ = SOURCE_FILES[name]
        r = requests.head(f"{BLOB_BASE}/{remote}", timeout=60)
        r.raise_for_status()
        stamp = parsedate_to_datetime(r.headers["Last-Modified"])
        dates.append(stamp.astimezone(ZoneInfo("America/Sao_Paulo")).date())
    return max(dates)


def download_files(input_dir: Path, names: list[str]) -> Path:
    """baixa os arquivos da fonte em `input_dir` e extrai os zips."""
    input_dir.mkdir(parents=True, exist_ok=True)
    for name in names:
        remote, local = SOURCE_FILES[name]
        target = input_dir / local
        log.info("downloading %s", remote)
        with requests.get(
            f"{BLOB_BASE}/{remote}", stream=True, timeout=600
        ) as r:
            r.raise_for_status()
            with open(target, "wb") as f:
                shutil.copyfileobj(r.raw, f, length=1 << 20)
            expected = r.headers.get("Content-Length")
        # download truncado sobrescreveria a tabela com dados parciais
        if expected and target.stat().st_size != int(expected):
            raise OSError(
                f"{remote}: {target.stat().st_size} de {expected} bytes"
            )
        # ai.zip -> ai/, mt.zip -> mt/
        if target.suffix == ".zip":
            out = input_dir / target.stem
            out.mkdir(exist_ok=True)
            with zipfile.ZipFile(target) as z:
                z.extractall(out)
            target.unlink()
    return input_dir


# ------------------------------------------------------------------------ helpers
def s(v: str | None) -> str | None:
    """Trim; empty becomes NULL. Never returns the string 'nan'."""
    if v is None:
        return None
    v = v.strip()
    return v or None


def num(v: str | None) -> str | None:
    """Normalise a Brazilian decimal ('-42,72785') to a dot decimal string."""
    v = s(v)
    if v is None:
        return None
    v = v.replace(" ", "")
    # thousands separator only appears with a comma decimal; IBAMA uses plain comma
    if "," in v and "." in v:
        v = v.replace(".", "").replace(",", ".")
    else:
        v = v.replace(",", ".")
    try:
        float(v)
    except ValueError:
        return None
    return v


def to_date(v: str | None) -> str | None:
    """Accept 'YYYY-MM-DD[ HH:MM:SS]' and 'DD/MM/YYYY[ HH:MM]'; return ISO date."""
    v = s(v)
    if v is None:
        return None
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", v)
    if m:
        y, mo, d = m.groups()
    else:
        m = re.match(r"^(\d{2})/(\d{2})/(\d{4})", v)
        if not m:
            return None
        d, mo, y = m.groups()
    try:
        date(int(y), int(mo), int(d))
    except ValueError:
        return None
    return f"{y}-{mo}-{d}"


# Placeholders the source uses where the municipality is unknown. They are
# 7 digits but identify nothing, and left in place they join silently to no row
# of the municipality directory.
MUNICIPIO_SENTINELA = {"9999999", "1400000"}


def municipio(v: str | None) -> str | None:
    """IBGE municipality codes are exactly 7 digits; anything else is unusable."""
    v = s(v)
    if not v or not re.fullmatch(r"\d{7}", v) or v in MUNICIPIO_SENTINELA:
        return None
    return v


def intlike(v: str | None) -> str | None:
    """Normalise an integer written as a decimal ('2126006.0000000000' -> '2126006').

    The embargo file prints its reference to the auto de infração with a decimal
    tail while auto_infracao prints the same id as a bare integer, so the two
    do not join until the tail is stripped.
    """
    v = s(v)
    if v is None:
        return None
    m = re.fullmatch(r"(-?\d+)(?:\.0*)?", v)
    return m.group(1) if m else v


def only_digits(v: str | None) -> str | None:
    v = s(v)
    if v is None:
        return None
    d = re.sub(r"\D", "", v)
    return d or None


def pessoa_from_doc(doc: str | None) -> str | None:
    """PF/PJ inferred from document length: 11 digits is a CPF, 14 a CNPJ."""
    if not doc:
        return None
    return {11: "PF", 14: "PJ"}.get(len(doc))


def write_parquet(
    rows: list[list[str | None]], cols: list[str], path: Path
) -> int:
    """grava as linhas num parquet só, todas as colunas STRING; devolve o total."""
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([(c, pa.string()) for c in cols])
    arrays = [
        pa.array([r[i] for r in rows], type=pa.string())
        for i in range(len(cols))
    ]
    pq.write_table(
        pa.Table.from_arrays(arrays, schema=schema), path, compression="snappy"
    )
    return len(rows)


# ----------------------------------------------------------------- multas (SICAFI)
def load_multas(
    input_dir: Path,
) -> dict[tuple[str, str], tuple[str | None, str | None]]:
    """situacao_debito and moeda, keyed by (numero, serie) of the auto de infração.

    The SICAFI series prints the key as '<numero> - <serie>'.
    """
    out: dict[tuple[str, str], tuple[str | None, str | None]] = {}
    for p in sorted((input_dir / "mt").glob("*.csv")):
        with open(p, newline="", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f, delimiter=";"):
                raw = (row.get("Nº AI") or "").strip()
                numero, _, serie = raw.partition(" -")
                out[(numero.strip(), serie.strip())] = (
                    s(row.get("Situação Débito")),
                    s(row.get("Moeda")),
                )
    return out


# ---------------------------------------------------------------- auto de infração
def clean_auto(
    input_dir: Path,
    out_path: Path,
    multas: dict[tuple[str, str], tuple[str | None, str | None]],
    diag: Counter,
) -> int:
    rows: list[list[str | None]] = []

    for path in sorted((input_dir / "ai").glob("auto_infracao_*.csv")):
        with open(path, newline="", encoding="utf-8-sig") as f:
            for r in csv.DictReader(f, delimiter=";"):
                diag["read"] += 1
                numero = s(r.get("NUM_AUTO_INFRACAO"))
                serie = s(r.get("SER_AUTO_INFRACAO"))
                sit_deb, moeda = multas.get(
                    (numero or "", serie or ""), (None, None)
                )
                if sit_deb:
                    diag["multas_hit"] += 1
                rows.append(
                    [
                        s(r.get("UF")),
                        municipio(r.get("COD_MUNICIPIO")),
                        intlike(r.get("SEQ_AUTO_INFRACAO")),
                        numero,
                        serie,
                        to_date(r.get("DAT_HORA_AUTO_INFRACAO")),
                        s(r.get("TIPO_AUTO")),
                        s(r.get("TIPO_INFRACAO")),
                        s(r.get("GRAVIDADE_INFRACAO")),
                        num(r.get("VAL_AUTO_INFRACAO")),
                        moeda,
                        sit_deb,
                        s(r.get("DES_STATUS_FORMULARIO")),
                        s(r.get("DS_SIT_AUTO_AIE")),
                        s(r.get("SIT_CANCELADO")),
                        s(r.get("TP_PESSOA_INFRATOR")),
                        only_digits(r.get("CPF_CNPJ_INFRATOR")),
                        s(r.get("NOME_INFRATOR")),
                        num(r.get("NUM_LATITUDE_AUTO")),
                        num(r.get("NUM_LONGITUDE_AUTO")),
                        to_date(r.get("DT_ULT_ALTERACAO")),
                        to_date(r.get("ULTIMA_ATUALIZACAO_RELATORIO")),
                    ]
                )

    return write_parquet(rows, AUTO_COLS, out_path)


# ---------------------------------------------------------------- termo de embargo
def clean_embargo(input_dir: Path, out_path: Path, diag: Counter) -> int:
    rows: list[list[str | None]] = []

    with open(
        input_dir / "termo_de_embargo.csv", newline="", encoding="utf-8-sig"
    ) as f:
        for r in csv.DictReader(f, delimiter=";"):
            diag["read"] += 1
            doc = only_digits(r.get("CPF_CNPJ_EMBARGADO"))
            rows.append(
                [
                    s(r.get("UF")),
                    municipio(r.get("COD_MUNICIPIO")),
                    intlike(r.get("SEQ_TAD")),
                    s(r.get("NUM_TAD")),
                    s(r.get("SER_TAD")),
                    to_date(r.get("DAT_EMBARGO")),
                    intlike(r.get("SEQ_AUTO_INFRACAO")),
                    s(r.get("NUM_AUTO_INFRACAO")),
                    num(r.get("QTD_AREA_EMBARGADA")),
                    s(r.get("TIPO_AREA")),
                    s(r.get("NOME_IMOVEL")),
                    pessoa_from_doc(doc),
                    doc,
                    s(r.get("NOME_EMBARGADO")),
                    num(r.get("NUM_LATITUDE_TAD")),
                    num(r.get("NUM_LONGITUDE_TAD")),
                    s(r.get("GEOM_AREA_EMBARGADA")),
                    s(r.get("DES_STATUS_FORMULARIO")),
                    s(r.get("DES_STATUS_FORMULARIO_AIE")),
                    s(r.get("SIT_CANCELADO")),
                    s(r.get("SIT_DESEMBARGO")),
                    to_date(r.get("DAT_DESEMBARGO")),
                    to_date(r.get("DAT_ULT_ALTERACAO")),
                    to_date(r.get("ULTIMA_ATUALIZACAO_RELATORIO")),
                ]
            )

    return write_parquet(rows, EMBARGO_COLS, out_path)


def clean_table(table: str, input_dir: Path, output_dir: Path) -> dict:
    """trata uma tabela e grava `output_dir/<table>/data.parquet`.

    devolve `path` (diretório da tabela), `rows_read` e `rows_written`.
    """
    diag: Counter = Counter()
    path = output_dir / table
    # não deixa arquivo de uma execução anterior
    shutil.rmtree(path, ignore_errors=True)
    out_path = path / "data.parquet"

    if table == "auto_infracao":
        multas = load_multas(input_dir)
        log.info("loaded %s SICAFI keys", f"{len(multas):,}")
        written = clean_auto(input_dir, out_path, multas, diag)
    elif table == "area_embargada":
        written = clean_embargo(input_dir, out_path, diag)
    else:
        raise ValueError(f"Tabela desconhecida: {table}.")

    log.info("%s: %s rows, %s", table, f"{written:,}", dict(diag))
    return {"path": path, "rows_read": diag["read"], "rows_written": written}
