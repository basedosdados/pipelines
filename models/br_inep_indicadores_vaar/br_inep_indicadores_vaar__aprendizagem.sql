{{
    config(
        schema="br_inep_indicadores_vaar",
        alias="aprendizagem",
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
    safe_cast(proporcao_adequado_inicial as float64) proporcao_adequado_inicial,
    safe_cast(proporcao_adequado_final as float64) proporcao_adequado_final,
    safe_cast(taxa_aprovacao_inicial as float64) taxa_aprovacao_inicial,
    safe_cast(taxa_aprovacao_final as float64) taxa_aprovacao_final,
    safe_cast(
        indicador_nivel_desempenho_inicial as float64
    ) indicador_nivel_desempenho_inicial,
    safe_cast(
        indicador_nivel_desempenho_final as float64
    ) indicador_nivel_desempenho_final,
    safe_cast(indicador_avanco_desempenho as float64) indicador_avanco_desempenho,
    safe_cast(
        indicador_avanco_desempenho_ajustado as float64
    ) indicador_avanco_desempenho_ajustado,
    safe_cast(
        faixa_flutuacao_avanco_desempenho as string
    ) faixa_flutuacao_avanco_desempenho,
    safe_cast(indice_nivel_avanco_desempenho as float64) indice_nivel_avanco_desempenho,
    safe_cast(
        indicador_participacao_saeb_inicial as float64
    ) indicador_participacao_saeb_inicial,
    safe_cast(
        indicador_participacao_saeb_final as float64
    ) indicador_participacao_saeb_final,
    safe_cast(
        indicador_equidade_socioeconomica_inicial as float64
    ) indicador_equidade_socioeconomica_inicial,
    safe_cast(
        indicador_equidade_racial_inicial as float64
    ) indicador_equidade_racial_inicial,
    safe_cast(indice_equidade_inicial as float64) indice_equidade_inicial,
    safe_cast(
        indicador_equidade_socioeconomica_final as float64
    ) indicador_equidade_socioeconomica_final,
    safe_cast(
        indicador_equidade_racial_final as float64
    ) indicador_equidade_racial_final,
    safe_cast(indice_equidade_final as float64) indice_equidade_final,
    safe_cast(indicador_vaar_aprendizagem as float64) indicador_vaar_aprendizagem,
    safe_cast(
        delta_indicador_vaar_aprendizagem as float64
    ) delta_indicador_vaar_aprendizagem,
    safe_cast(faixa_flutuacao_delta as string) faixa_flutuacao_delta,
    safe_cast(
        delta_indicador_vaar_aprendizagem_ajustado as float64
    ) delta_indicador_vaar_aprendizagem_ajustado,
    safe_cast(
        resultado_melhoria_aprendizagem as string
    ) resultado_melhoria_aprendizagem,
    safe_cast(
        habilitado_cinco_condicionalidades as string
    ) habilitado_cinco_condicionalidades,
    safe_cast(recebe_vaar_aprendizagem as string) recebe_vaar_aprendizagem,
    safe_cast(motivo as string) motivo
from {{ set_datalake_project("br_inep_indicadores_vaar_staging.aprendizagem") }} as t
