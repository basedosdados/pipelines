#!/usr/bin/env python3
"""Register br_ibama_fiscalizacao metadata in the Data Basis backend.

Usage::

    uv run python -m models.br_ibama_fiscalizacao.code.register_metadata
    uv run python -m models.br_ibama_fiscalizacao.code.register_metadata --env prod

Idempotent by construction: every create_update_* call is given the id of the
record it is updating when that record already exists, because create_update_*
otherwise creates a duplicate rather than updating (see
reference_databasis_create_update_not_idempotent).
"""

from __future__ import annotations

import csv
import json
import sys
from datetime import datetime
from pathlib import Path

import databasis_mcp.tools.metadata as bd_mcp_metadata
import databasis_mcp.tools.write as bd_mcp_write
from databasis_mcp.gql import _gql, _strip_id

from models.br_ibama_fiscalizacao.code import translations as tr
from models.br_ibama_fiscalizacao.code.constants import DATASET_ID

# create_update_update.latest is a DateTime, not a Date.
NOW = datetime.now().replace(microsecond=0).isoformat()

ENV = "prod" if "--env" in sys.argv and "prod" in sys.argv else "staging"
GCP_PROJECT = "basedosdados" if ENV == "prod" else "basedosdados-dev"
SLUG = "fiscalizacao"  # bare slug; the org prefix is added by the backend
ARCH = Path(__file__).parent / "architecture"

TABLES = ["auto_infracao", "area_embargada", "dicionario"]

# Observation levels per table: entity slug -> the column(s) identifying it.
OBSERVATION_LEVELS = {
    "auto_infracao": {
        "year": ["ano"],
        "municipality": ["id_municipio"],
        "act": ["id_auto"],
    },
    "area_embargada": {
        "year": ["ano"],
        "municipality": ["id_municipio"],
        "act": ["id_embargo"],
    },
    "dicionario": {},
}

# Temporal column per fact table, marked with Column.coverage_entity = date. The
# backend derives the coverage spec from this mark plus the Coverage records:
# free + pro makes the table part_bdpro, read by register_table_materialization.
COVERAGE_COLUMN = {
    "auto_infracao": "data_auto",
    "area_embargada": "data_embargo",
}

COVERAGE = {
    "auto_infracao": (1977, 2026),
    "area_embargada": (1987, 2026),
    "dicionario": (1977, 2026),
}

# Same UUIDs on staging and prod; only the slug differs (PT on staging,
# EN on prod). Verified by id against the prod backend, not assumed.
TAGS = [
    "3ee4d3c4-0ee2-436b-bd7f-76293cbc0bf2",  # fiscalizacao
    "146a0144-71ef-4361-ab2a-8067000e22b6",  # infracao
    "b9c6eff2-eeb8-4dde-b8f1-115706ec7b69",  # multa
    "6039e044-9c41-41af-aabb-ca3d96578f67",  # embargo
    "c84df939-70a7-472e-9b45-eb3ddfa59064",  # desmatamento
    "f21a29fa-c06a-4185-af13-6ead88ef0825",  # sancao
    "37e4fb9e-1984-4b99-b2d6-414bbed49665",  # flora
    "dee3eca4-fec3-44f6-abe3-672d4d9b6431",  # fauna
]

BLOB = (
    "https://stibamadadosabertosprd.blob.core.windows.net/dados-abertos/dados"
)
RAW_SOURCES = {
    "auto_infracao": {
        "name_pt": "Fiscalização - auto de infração",
        "name_en": "Enforcement - infraction notice",
        "name_es": "Fiscalización - acta de infracción",
        "url": "https://dadosabertos.ibama.gov.br/dataset/fiscalizacao-auto-de-infracao",
        "description_pt": (
            "Autos de infração ambiental lavrados pelo Ibama, publicados diariamente "
            "no portal de dados abertos a partir do sistema Sifisc."
        ),
    },
    "area_embargada": {
        "name_pt": "Fiscalização - termo de embargo",
        "name_en": "Enforcement - embargo order",
        "name_es": "Fiscalización - acta de embargo",
        "url": "https://dadosabertos.ibama.gov.br/dataset/fiscalizacao-termo-de-embargo",
        "description_pt": (
            "Termos de embargo lavrados pelo Ibama, publicados diariamente no portal "
            "de dados abertos. O arquivo principal está em "
            f"{BLOB}/TERMOS_DE_EMBARGO/TERMO_EMBARGO/termo_de_embargo.csv; a URL "
            "registrada no CKAN aponta para um caminho que retorna 404."
        ),
    },
    # Secondary source for auto_infracao: situacao_debito and moeda come from here.
    # Deliberately NOT linked to a table — client._raw_source_id raises when a table
    # has two raw sources, which breaks any future recurring pipeline.
    "multas_bens_tutelados": {
        "name_pt": "Multas ambientais distribuídas por bens tutelados",
        "name_en": "Environmental fines by protected asset",
        "name_es": "Multas ambientales por bien tutelado",
        "url": (
            "https://dadosabertos.ibama.gov.br/dataset/"
            "multas-ambientais-distribuidas-por-bens-tutelados"
        ),
        "description_pt": (
            "Série Sicafi com a situação do débito e a moeda de cada auto de infração, "
            "publicada por unidade da federação. Fonte de situacao_debito e moeda em "
            "auto_infracao. Não vinculada a uma tabela porque o cliente do backend "
            "falha quando uma tabela tem mais de uma fonte bruta."
        ),
    },
}

IDS = {}


def log(msg: str) -> None:
    print(msg, flush=True)


# Reference ids, resolved one slug at a time. discover_ids is broken against the
# prod backend (`Cannot query field 'allEntityCategory'` - prod runs an older
# Graphene schema than staging), and lookup_id works on both. Never carry an id
# across environments: re-resolve per backend.
REFERENCES = {
    "status": ["under_review", "published"],
    "organization": ["ibama"],
    "theme": ["environment"],
    "entity": ["year", "municipality", "act", "day", "date"],
    "license": ["unknown"],
    "availability": ["online"],
}


def ids(*_keys):
    out = {}
    for category, slugs in REFERENCES.items():
        out[category] = {}
        for slug in slugs:
            r = bd_mcp_metadata.lookup_id(
                slug=slug, category=category, env=ENV
            )
            r = json.loads(r) if isinstance(r, str) else r
            if not r.get("id"):
                sys.exit(f"cannot resolve {category}.{slug} on {ENV}")
            out[category][slug] = r["id"]
    return out


def dataset_status(dataset_id: str) -> str | None:
    """Current status slug of an existing dataset (get_dataset omits it)."""
    q = "query($id: ID) { allDataset(id: $id) { edges { node { status { slug } } } } }"
    edges = _gql(q, {"id": dataset_id}, env=ENV)["allDataset"]["edges"]
    return edges[0]["node"]["status"]["slug"] if edges else None


def coverages_by_tier(table_id: str) -> dict[bool, list[dict]]:
    """A table's coverages grouped by is_closed (False = free, True = BD Pro).

    get_dataset returns coverages as a bare list with no is_closed and no stable
    order, and on prod a part_bdpro table may list its pro coverage first.
    Picking by position would write the free range over the BD Pro window.
    """
    q = """
    query($id: ID) { allTable(id: $id) { edges { node { coverages { edges {
        node { id isClosed datetimeRanges { edges { node { id } } } }
    } } } } } }
    """
    edges = _gql(q, {"id": table_id}, env=ENV)["allTable"]["edges"]
    out: dict[bool, list[dict]] = {False: [], True: []}
    for e in edges[0]["node"]["coverages"]["edges"] if edges else []:
        n = e["node"]
        out[bool(n["isClosed"])].append(
            {
                "id": _strip_id(n["id"]),
                "ranges": [
                    _strip_id(r["node"]["id"])
                    for r in n["datetimeRanges"]["edges"]
                ],
            }
        )
    return out


def mark_coverage_entity(
    column_id: str, column_name: str, table_id: str, entity_id: str
) -> None:
    """Set Column.coverage_entity; the MCP update_column does not expose it."""
    q = """
    mutation($input: CreateUpdateColumnInput!) {
      CreateUpdateColumn(input: $input) {
        errors { field messages }
        column { id coverageEntity { slug } }
      }
    }
    """
    res = _gql(
        q,
        {
            "input": {
                "id": column_id,
                "name": column_name,
                "table": table_id,
                "coverageEntity": entity_id,
            }
        },
        env=ENV,
    )["CreateUpdateColumn"]
    if res["errors"]:
        sys.exit(f"coverage_entity on {column_name} failed: {res['errors']}")


def arch_rows(table: str):
    return list(csv.DictReader(open(ARCH / f"{table}.csv", encoding="utf-8")))


def columns_payload(table: str):
    """Architecture rows -> the bulk_upsert_columns JSON shape, trilingual."""
    out = []
    for order, r in enumerate(arch_rows(table)):
        en, es = tr.COLUMNS[r["description"]]
        out.append(
            {
                "name": r["name"],
                "bigquery_type": r["bigquery_type"],
                "description": r["description"],
                "description_en": en,
                "description_es": es,
                "covered_by_dictionary": r["covered_by_dictionary"] == "yes",
                "directory_column": r["directory_column"] or None,
                "measurement_unit": r["measurement_unit"] or None,
                "has_sensitive_data": r["has_sensitive_data"] == "yes",
                "observations": r["observations"] or None,
                "is_partition": r["name"] == "ano" and table != "dicionario",
                "order": order,
            }
        )
    return out


def main() -> None:
    log(f"=== registering {DATASET_ID} in env={ENV} (gcp {GCP_PROJECT}) ===")
    ref = ids(
        "status", "organization", "theme", "entity", "license", "availability"
    )
    account = bd_mcp_metadata.get_authenticated_account(env=ENV)
    account_id = (
        json.loads(account)["id"]
        if isinstance(account, str)
        else account["id"]
    )
    log(f"  authenticated as account {account_id}")

    existing = bd_mcp_metadata.get_dataset(slug=SLUG, env=ENV)
    existing = json.loads(existing) if isinstance(existing, str) else existing
    dataset_id = existing.get("id") if existing.get("found") else None
    log(f"  existing dataset: {dataset_id or 'none, will create'}")

    res = bd_mcp_write.create_update_dataset(
        id=dataset_id,
        slug=SLUG,
        name_pt=tr.DATASET_NAME[0],
        name_en=tr.DATASET_NAME[1],
        name_es=tr.DATASET_NAME[2],
        description_pt=tr.DATASET_DESCRIPTION[0],
        description_en=tr.DATASET_DESCRIPTION[1],
        description_es=tr.DATASET_DESCRIPTION[2],
        organization_ids=[ref["organization"]["ibama"]],
        theme_ids=[ref["theme"]["environment"]],
        tag_ids=TAGS,
        # A new dataset starts under_review; an existing one keeps its status, so
        # a re-run after publication does not hide the dataset again.
        status_id=ref["status"][
            (dataset_id and dataset_status(dataset_id)) or "under_review"
        ],
        env=ENV,
    )
    dataset_id = res["id"]
    log(f"  dataset -> {dataset_id}")

    # --- raw data sources -------------------------------------------------
    existing_sources = bd_mcp_write.get_raw_data_sources(
        dataset_slug=SLUG, env=ENV
    )
    if isinstance(existing_sources, str):
        existing_sources = json.loads(existing_sources)
    by_name = {s.get("name"): s.get("id") for s in (existing_sources or [])}
    source_ids = {}
    for key, spec in RAW_SOURCES.items():
        out = bd_mcp_write.create_update_raw_data_source(
            id=by_name.get(spec["name_pt"]),
            dataset_id=dataset_id,
            name_pt=spec["name_pt"],
            name_en=spec["name_en"],
            name_es=spec["name_es"],
            description_pt=spec["description_pt"],
            url=spec["url"],
            availability_id=ref["availability"]["online"],
            license_id=ref["license"]["unknown"],
            env=ENV,
        )
        source_ids[key] = out["id"]
        log(f"  raw source {key} -> {out['id']}")

    # --- tables -----------------------------------------------------------
    snapshot = bd_mcp_metadata.get_dataset(slug=SLUG, env=ENV)
    snapshot = json.loads(snapshot) if isinstance(snapshot, str) else snapshot
    prior = snapshot.get("tables", {}) or {}

    for table in TABLES:
        log(f"\n--- {table}")
        names = tr.TABLE_NAMES[table]
        descs = tr.TABLE_DESCRIPTIONS[table]
        was = prior.get(table, {})
        t = bd_mcp_write.create_update_table(
            id=was.get("id"),
            slug=table,
            dataset_id=dataset_id,
            name_pt=names[0],
            name_en=names[1],
            name_es=names[2],
            description_pt=descs[0],
            description_en=descs[1],
            description_es=descs[2],
            status_id=ref["status"]["published"],
            published_by_ids=[account_id],
            data_cleaned_by_ids=[account_id],
            env=ENV,
        )
        table_id = t["id"]
        log(f"    table -> {table_id}")

        # observation levels
        ol_ids = {}
        prior_ol = {
            o["entity_slug"]: o["id"]
            for o in (was.get("observation_levels") or [])
        }
        for entity_slug in OBSERVATION_LEVELS[table]:
            ol = bd_mcp_write.create_update_observation_level(
                id=prior_ol.get(entity_slug),
                table_id=table_id,
                entity_id=ref["entity"][entity_slug],
                env=ENV,
            )
            ol_ids[entity_slug] = ol["id"]
            log(f"    observation level {entity_slug} -> {ol['id']}")

        # columns
        payload = columns_payload(table)
        bd_mcp_write.bulk_upsert_columns(
            table_id=table_id,
            columns_json=json.dumps(payload, ensure_ascii=False),
            env=ENV,
        )
        log(f"    columns -> {len(payload)} upserted")

        # Link each identifying column to its observation level. bulk_upsert_columns
        # does not do this, and without it the site renders the level's columns as
        # "Nao informado". update_column's booleans default to False, so is_partition
        # has to be re-passed on `ano` in the same call.
        cols = bd_mcp_metadata.get_dataset(slug=SLUG, env=ENV)
        cols = json.loads(cols) if isinstance(cols, str) else cols
        col_ids = {
            c["name"]: c["id"] for c in cols["tables"][table]["columns"]
        }
        for entity_slug, col_names in OBSERVATION_LEVELS[table].items():
            for col_name in col_names:
                if col_name not in col_ids:
                    log(
                        f"    WARNING: column {col_name} absent, cannot link OL"
                    )
                    continue
                bd_mcp_write.update_column(
                    column_id=col_ids[col_name],
                    column_name=col_name,
                    table_id=table_id,
                    observation_level_id=ol_ids[entity_slug],
                    is_partition=(col_name == "ano"),
                    env=ENV,
                )
                log(
                    f"    linked {col_name} -> observation level {entity_slug}"
                )

        # Marked after the OL links so no later column write can clear it.
        if table in COVERAGE_COLUMN:
            col_name = COVERAGE_COLUMN[table]
            mark_coverage_entity(
                col_ids[col_name], col_name, table_id, ref["entity"]["date"]
            )
            log(f"    coverage_entity date -> {col_name}")

        # cloud table
        prior_cloud = (was.get("cloud_tables") or [{}])[0].get("id")
        bd_mcp_write.create_update_cloud_table(
            id=prior_cloud,
            table_id=table_id,
            gcp_project_id=GCP_PROJECT,
            gcp_dataset_id=DATASET_ID,
            gcp_table_id=table,
            env=ENV,
        )
        log(f"    cloud table -> {GCP_PROJECT}.{DATASET_ID}.{table}")

        # coverage + temporal range
        area_id = bd_mcp_metadata.lookup_id(
            slug="br", category="area", env=ENV
        )
        area_id = (
            area_id["id"]
            if isinstance(area_id, dict)
            else json.loads(area_id)["id"]
        )
        tiers = coverages_by_tier(table_id)
        free = (tiers[False] or [{}])[0]
        cov = bd_mcp_write.create_update_coverage(
            id=free.get("id"),
            table_id=table_id,
            area_id=area_id,
            is_closed=False,
            env=ENV,
        )
        if table in COVERAGE_COLUMN:
            # The flow owns both ranges of a part_bdpro table: it recomputes the
            # free/pro boundary from the data on every run. A static range here
            # would move that boundary and release the paid window, so this only
            # makes sure the pro Coverage exists, which assert_coverage_topology
            # requires before the first run.
            if not tiers[True]:
                pro = bd_mcp_write.create_update_coverage(
                    table_id=table_id, area_id=area_id, is_closed=True, env=ENV
                )
                log(f"    pro coverage created -> {pro['id']}")
            log(
                f"    coverage free {cov['id']} + pro; ranges left to the flow"
            )
        else:
            start, end = COVERAGE[table]
            bd_mcp_write.create_update_datetime_range(
                id=(free.get("ranges") or [None])[0],
                coverage_id=cov["id"],
                start_year=start,
                end_year=end,
                interval=1,
                env=ENV,
            )
            log(f"    coverage {start}-{end} -> {cov['id']}")

        # Table-anchored Update: `latest` is when WE last refreshed the table,
        # not the max date in the data. The source republishes daily.
        prior_update = (was.get("updates") or [{}])[0].get("id")
        bd_mcp_write.create_update_update(
            id=prior_update,
            table_id=table_id,
            entity_id=ref["entity"]["day"],
            frequency=1,
            latest=NOW,
            env=ENV,
        )
        log("    update record -> daily")

        # Deferred raw-source link. create_update_table does no partial updates, so
        # every required field is re-passed or the table's names are blanked.
        if table in source_ids:
            bd_mcp_write.create_update_table(
                id=table_id,
                slug=table,
                dataset_id=dataset_id,
                name_pt=names[0],
                name_en=names[1],
                name_es=names[2],
                description_pt=descs[0],
                description_en=descs[1],
                description_es=descs[2],
                status_id=ref["status"]["published"],
                published_by_ids=[account_id],
                data_cleaned_by_ids=[account_id],
                raw_data_source_ids=[source_ids[table]],
                env=ENV,
            )
            log(f"    linked raw source {table}")

    log("\n=== done ===")


if __name__ == "__main__":
    main()
