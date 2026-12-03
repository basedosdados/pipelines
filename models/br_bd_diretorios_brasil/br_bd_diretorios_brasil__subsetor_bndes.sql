{{
    config(
        alias="subsetor_bndes",
        schema="br_bd_diretorios_brasil",
        materialized="table",
    )
}}

select
    safe_cast(subsetor_bndes as string) subsetor_bndes,
    safe_cast(setor_bndes as string) setor_bndes
from {{ set_datalake_project("br_bd_diretorios_brasil_staging.subsetor_bndes") }} as t
