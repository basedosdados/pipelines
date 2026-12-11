{{
    config(
        schema="br_inep_indicadores_vaar",
        alias="condicionalidade_iii",
        materialized="table",
    )
}}


select
    safe_cast(ano as int64) ano,
    safe_cast(sigla_uf as string) sigla_uf,
    safe_cast(id_municipio as string) id_municipio,
    safe_cast(rede as string) rede,
    safe_cast(ano_saeb_inicial as int64) ano_saeb_inicial,
    safe_cast(ano_saeb_final as int64) ano_saeb_final,
    safe_cast(quantidade_estudantes_inicial as int64) quantidade_estudantes_inicial,
    safe_cast(quantidade_estudantes_final as int64) quantidade_estudantes_final,
    safe_cast(quantidade_media_estudantes as float64) quantidade_media_estudantes,
    safe_cast(
        quantidade_estudantes_ppi_inicial as int64
    ) quantidade_estudantes_ppi_inicial,
    safe_cast(quantidade_estudantes_ppi_final as int64) quantidade_estudantes_ppi_final,
    safe_cast(proporcao_ppi_adequado_inicial as float64) proporcao_ppi_adequado_inicial,
    safe_cast(proporcao_ppi_adequado_final as float64) proporcao_ppi_adequado_final,
    safe_cast(indice_desigualdade_racial as float64) indice_desigualdade_racial,
    safe_cast(
        indice_desigualdade_racial_ajustado as float64
    ) indice_desigualdade_racial_ajustado,
    safe_cast(
        faixa_flutuacao_desigualdade_racial as string
    ) faixa_flutuacao_desigualdade_racial,
    safe_cast(
        quantidade_estudantes_nse_baixo_inicial as int64
    ) quantidade_estudantes_nse_baixo_inicial,
    safe_cast(
        quantidade_estudantes_nse_baixo_final as int64
    ) quantidade_estudantes_nse_baixo_final,
    safe_cast(
        proporcao_nse_baixo_adequado_inicial as float64
    ) proporcao_nse_baixo_adequado_inicial,
    safe_cast(
        proporcao_nse_baixo_adequado_final as float64
    ) proporcao_nse_baixo_adequado_final,
    safe_cast(
        indice_desigualdade_socioeconomica as float64
    ) indice_desigualdade_socioeconomica,
    safe_cast(
        indice_desigualdade_socioeconomica_ajustado as float64
    ) indice_desigualdade_socioeconomica_ajustado,
    safe_cast(
        faixa_flutuacao_desigualdade_socioeconomica as string
    ) faixa_flutuacao_desigualdade_socioeconomica,
    safe_cast(
        habilitado_condicionalidade_iii as string
    ) habilitado_condicionalidade_iii,
    safe_cast(motivo as string) motivo
from
    {{ set_datalake_project("br_inep_indicadores_vaar_staging.condicionalidade_iii") }}
    as t
