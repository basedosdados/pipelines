{{
    config(
        alias="subsetor_cnae_agrupado",
        schema="br_bd_diretorios_brasil",
        materialized="table",
    )
}}

select
    safe_cast(subsetor_cnae_agrupado as string) subsetor_cnae_agrupado,
    safe_cast(setor_cnae as string) setor_cnae
from
    {{ set_datalake_project("br_bd_diretorios_brasil_staging.subsetor_cnae_agrupado") }}
    as t
