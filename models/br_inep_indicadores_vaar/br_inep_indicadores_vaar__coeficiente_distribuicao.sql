{{
    config(
        schema="br_inep_indicadores_vaar",
        alias="coeficiente_distribuicao",
        materialized="table",
    )
}}


select
    safe_cast(ano as int64) ano,
    safe_cast(sigla_uf as string) sigla_uf,
    safe_cast(id_municipio as string) id_municipio,
    safe_cast(rede as string) rede,
    safe_cast(
        indice_melhoria_atendimento_2017_2018 as float64
    ) indice_melhoria_atendimento_2017_2018,
    safe_cast(
        indice_melhoria_atendimento_2018_2019 as float64
    ) indice_melhoria_atendimento_2018_2019,
    safe_cast(
        indice_melhoria_atendimento_2019_2020 as float64
    ) indice_melhoria_atendimento_2019_2020,
    safe_cast(evolucao_melhoria_atendimento as float64) evolucao_melhoria_atendimento,
    safe_cast(
        apresentou_evolucao_atendimento as string
    ) apresentou_evolucao_atendimento,
    safe_cast(indicador_vaar_atendimento as float64) indicador_vaar_atendimento,
    safe_cast(peso_matricula_atendimento as float64) peso_matricula_atendimento,
    safe_cast(
        coeficiente_distribuicao_atendimento as float64
    ) coeficiente_distribuicao_atendimento,
    safe_cast(
        indicador_aprendizagem_saeb_2017 as float64
    ) indicador_aprendizagem_saeb_2017,
    safe_cast(
        indicador_aprendizagem_saeb_2019 as float64
    ) indicador_aprendizagem_saeb_2019,
    safe_cast(evolucao_melhoria_aprendizagem as float64) evolucao_melhoria_aprendizagem,
    safe_cast(
        apresentou_evolucao_aprendizagem as string
    ) apresentou_evolucao_aprendizagem,
    safe_cast(indicador_vaar_aprendizagem as float64) indicador_vaar_aprendizagem,
    safe_cast(peso_matricula_aprendizagem as float64) peso_matricula_aprendizagem,
    safe_cast(
        coeficiente_distribuicao_aprendizagem as float64
    ) coeficiente_distribuicao_aprendizagem,
    safe_cast(apresentou_evolucao_ambos as string) apresentou_evolucao_ambos,
    safe_cast(coeficiente_distribuicao_total as float64) coeficiente_distribuicao_total,
    safe_cast(data_registro as date) data_registro
from
    {{
        set_datalake_project(
            "br_inep_indicadores_vaar_staging.coeficiente_distribuicao"
        )
    }} as t
