{{
    config(
        schema="br_inep_indicadores_vaar",
        alias="aluno_saeb",
        materialized="table",
        cluster_by=["ano", "sigla_uf", "id_municipio"],
    )
}}


select
    safe_cast(ano as int64) ano,
    safe_cast(sigla_uf as string) sigla_uf,
    safe_cast(id_municipio as string) id_municipio,
    safe_cast(rede as string) rede,
    safe_cast(id_aluno as string) id_aluno,
    safe_cast(serie as string) serie,
    safe_cast(proficiencia_matematica as float64) proficiencia_matematica,
    safe_cast(proficiencia_lingua_portuguesa as float64) proficiencia_lingua_portuguesa,
    safe_cast(peso_aluno as float64) peso_aluno,
    safe_cast(ppi as string) ppi,
    safe_cast(ppi_imputado as string) ppi_imputado,
    safe_cast(grupo_nivel_socioeconomico as string) grupo_nivel_socioeconomico
from {{ set_datalake_project("br_inep_indicadores_vaar_staging.aluno_saeb") }} as t
