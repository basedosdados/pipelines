{{
    config(
        schema="br_inep_indicadores_vaar",
        alias="atendimento",
        materialized="table",
    )
}}


select
    safe_cast(ano as int64) ano,
    safe_cast(sigla_uf as string) sigla_uf,
    safe_cast(id_municipio as string) id_municipio,
    safe_cast(rede as string) rede,
    safe_cast(ano_censo_inicial as int64) ano_censo_inicial,
    safe_cast(ano_censo_final as int64) ano_censo_final,
    safe_cast(quantidade_estudantes_inicial as int64) quantidade_estudantes_inicial,
    safe_cast(quantidade_estudantes_final as int64) quantidade_estudantes_final,
    safe_cast(quantidade_media_estudantes as float64) quantidade_media_estudantes,
    safe_cast(
        quantidade_estudantes_abandono_inicial as int64
    ) quantidade_estudantes_abandono_inicial,
    safe_cast(
        quantidade_estudantes_abandono_final as int64
    ) quantidade_estudantes_abandono_final,
    safe_cast(
        quantidade_estudantes_sem_informacao_inicial as int64
    ) quantidade_estudantes_sem_informacao_inicial,
    safe_cast(
        quantidade_estudantes_sem_informacao_final as int64
    ) quantidade_estudantes_sem_informacao_final,
    safe_cast(proporcao_abandono_inicial as float64) proporcao_abandono_inicial,
    safe_cast(proporcao_abandono_final as float64) proporcao_abandono_final,
    safe_cast(
        proporcao_sem_informacao_inicial as float64
    ) proporcao_sem_informacao_inicial,
    safe_cast(proporcao_sem_informacao_final as float64) proporcao_sem_informacao_final,
    safe_cast(
        fator_penalizacao_abandono_inicial as float64
    ) fator_penalizacao_abandono_inicial,
    safe_cast(
        fator_penalizacao_abandono_final as float64
    ) fator_penalizacao_abandono_final,
    safe_cast(
        taxa_abandono_penalizada_inicial as float64
    ) taxa_abandono_penalizada_inicial,
    safe_cast(taxa_abandono_penalizada_final as float64) taxa_abandono_penalizada_final,
    safe_cast(delta_taxa_abandono_penalizada as float64) delta_taxa_abandono_penalizada,
    safe_cast(penalizador_inicial as float64) penalizador_inicial,
    safe_cast(penalizador_final as float64) penalizador_final,
    safe_cast(
        indicador_vaar_atendimento_inicial as float64
    ) indicador_vaar_atendimento_inicial,
    safe_cast(
        indicador_vaar_atendimento_final as float64
    ) indicador_vaar_atendimento_final,
    safe_cast(
        delta_indicador_vaar_atendimento as float64
    ) delta_indicador_vaar_atendimento,
    safe_cast(faixa_flutuacao_delta as string) faixa_flutuacao_delta,
    safe_cast(
        delta_indicador_vaar_atendimento_ajustado as float64
    ) delta_indicador_vaar_atendimento_ajustado,
    safe_cast(melhorou_atendimento as string) melhorou_atendimento,
    safe_cast(
        habilitado_cinco_condicionalidades as string
    ) habilitado_cinco_condicionalidades,
    safe_cast(recebe_vaar_atendimento as string) recebe_vaar_atendimento,
    safe_cast(motivo as string) motivo
from {{ set_datalake_project("br_inep_indicadores_vaar_staging.atendimento") }} as t
