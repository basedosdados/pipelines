{{
    config(
        schema="br_tse_eleicoes",
        alias="receitas_candidato_doador_originario",
        materialized="table",
        partition_by={
            "field": "ano",
            "data_type": "int64",
            "range": {"start": 2018, "end": 2030, "interval": 2},
        },
    )
}}
-- One row per original donor behind a candidate receipt (TSE file
-- receitas_candidatos_doador_originario, 2018+). Links to receitas_candidato
-- on (ano, sequencial_prestador_contas, sequencial_receita).
select
    safe_cast(ano as int64) ano,
    safe_cast(turno as int64) turno,
    safe_cast(id_eleicao as string) id_eleicao,
    safe_cast(tipo_eleicao as string) tipo_eleicao,
    safe_cast(data_eleicao as date) data_eleicao,
    safe_cast(sigla_uf as string) sigla_uf,
    safe_cast(id_municipio as string) id_municipio,
    safe_cast(regexp_replace(id_municipio_tse, r'\.0$', '') as string) id_municipio_tse,
    safe_cast(titulo_eleitoral_candidato as string) titulo_eleitoral_candidato,
    safe_cast(sequencial_candidato as string) sequencial_candidato,
    safe_cast(numero_candidato as string) numero_candidato,
    safe_cast(numero_partido as string) numero_partido,
    safe_cast(sigla_partido as string) sigla_partido,
    safe_cast(cargo as string) cargo,
    safe_cast(tipo_prestacao_contas as string) tipo_prestacao_contas,
    safe_cast(data_prestacao_contas as date) data_prestacao_contas,
    safe_cast(sequencial_prestador_contas as string) sequencial_prestador_contas,
    safe_cast(sequencial_receita as string) sequencial_receita,
    {{ validate_date_range("data_receita", "1900-01-01", "2100-01-01") }}
    as data_receita,
    safe_cast(origem_receita as string) origem_receita,
    safe_cast(valor_receita as float64) valor_receita,
    safe_cast(cpf_cnpj_doador_orig as string) cpf_cnpj_doador_orig,
    safe_cast(nome_doador_orig as string) nome_doador_orig,
    safe_cast(nome_doador_orig_rf as string) nome_doador_orig_rf,
    safe_cast(tipo_doador_orig as string) tipo_doador_orig,
    safe_cast(cnae_2_doador_orig as string) cnae_2_doador_orig,
    safe_cast(descricao_cnae_2_doador_orig as string) descricao_cnae_2_doador_orig
from
    {{
        set_datalake_project(
            "br_tse_eleicoes_staging.receitas_candidato_doador_originario"
        )
    }} as t
