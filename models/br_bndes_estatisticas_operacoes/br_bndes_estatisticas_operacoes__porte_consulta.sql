{{
    config(
        alias="porte_consulta",
        schema="br_bndes_estatisticas_operacoes",
        materialized="table",
        labels={"project_id": "basedosdados"},
    )
}}

select
    safe_cast(ano as int64) ano,
    safe_cast(mes as int64) mes,
    safe_cast(porte_empresa as string) porte_empresa,
    safe_cast(valor_consulta as float64) valor_consulta
from
    {{ set_datalake_project("br_bndes_estatisticas_operacoes_staging.porte_consulta") }}
    as t
