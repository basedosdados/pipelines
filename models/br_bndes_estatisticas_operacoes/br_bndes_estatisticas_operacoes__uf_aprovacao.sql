{{
    config(
        alias="uf_aprovacao",
        schema="br_bndes_estatisticas_operacoes",
        materialized="table",
        labels={"project_id": "basedosdados"},
    )
}}

select
    safe_cast(ano as int64) ano,
    safe_cast(mes as int64) mes,
    safe_cast(sigla_uf as string) sigla_uf,
    safe_cast(valor_aprovado as float64) valor_aprovado
from
    {{ set_datalake_project("br_bndes_estatisticas_operacoes_staging.uf_aprovacao") }}
    as t
