{{
    config(
        alias="microdados",
        schema="br_me_trabalho_domestico",
        materialized="incremental",
        incremental_strategy="insert_overwrite",
        partition_by={
            "field": "ano",
            "data_type": "int64",
            "range": {"start": 2015, "end": 2031, "interval": 1},
        },
        cluster_by=["sigla_uf", "id_municipio"],
        on_schema_change="sync_all_columns",
    )
}}
select
    safe_cast(ano as int64) ano,
    safe_cast(m.sigla_uf as string) sigla_uf,
    safe_cast(t.id_municipio as string) id_municipio,
    case
        when safe_cast(sexo as string) = '1'
        then 'Masculino'
        when safe_cast(sexo as string) = '2'
        then 'Feminino'
        when safe_cast(sexo as string) = '9'
        then 'Não Identificado'
    end sexo,
    case
        when safe_cast(raca_cor as string) = '1'
        then 'Branca'
        when safe_cast(raca_cor as string) = '2'
        then 'Preta'
        when safe_cast(raca_cor as string) = '3'
        then 'Parda'
        when safe_cast(raca_cor as string) = '4'
        then 'Amarela'
        when safe_cast(raca_cor as string) = '5'
        then 'Indígena'
        when safe_cast(raca_cor as string) = '6'
        then 'Não informado'
    end raca_cor,
    safe_cast(idade as int64) idade,
    case
        when safe_cast(grau_instrucao as string) = '1'
        then
            'Analfabeto, inclusive o que, embora tenha recebido instrução, não se alfabetizou'
        when safe_cast(grau_instrucao as string) = '2'
        then
            'Até o 5º ano incompleto do ensino fundamental (antiga 4ª série) ou que se tenha alfabetizado sem ter frequentado escola regular'
        when safe_cast(grau_instrucao as string) = '3'
        then '5º ano completo do ensino fundamental'
        when safe_cast(grau_instrucao as string) = '4'
        then 'Do 6º ao 9º ano do ensino fundamental incompleto (antiga 5ª a 8ª série)'
        when safe_cast(grau_instrucao as string) = '5'
        then 'Ensino fundamental completo'
        when safe_cast(grau_instrucao as string) = '6'
        then 'Ensino médio incompleto'
        when safe_cast(grau_instrucao as string) = '7'
        then 'Ensino médio completo'
        when safe_cast(grau_instrucao as string) = '8'
        then 'Educação superior incompleta'
        when safe_cast(grau_instrucao as string) = '9'
        then 'Educação superior completa'
        when safe_cast(grau_instrucao as string) = '10'
        then 'Pós-graduação completa'
        when safe_cast(grau_instrucao as string) = '11'
        then 'Mestrado completo'
        when safe_cast(grau_instrucao as string) = '12'
        then 'Doutorado completo'
    end grau_instrucao,
    safe_cast(cbo_2002 as string) cbo_2002,
    safe_cast(quantidade_horas_semanais as int64) quantidade_horas_semanais,
    case
        when safe_cast(tipo_jornada as string) = '1'
        then 'Jornada com horário diário e folga fixos'
        when safe_cast(tipo_jornada as string) = '2'
        then
            'Jornada 12 x 36 (12 horas de trabalho seguidas de 36 horas ininterruptas de descanso)'
        when safe_cast(tipo_jornada as string) = '3'
        then 'Jornada com horário diário fixo e folga variável'
        when safe_cast(tipo_jornada as string) = '4'
        then 'Jornada com horário diário fixo e folga fixa (no domingo)'
        when safe_cast(tipo_jornada as string) = '5'
        then 'Jornada com horário diário fixo e folga fixa (exceto no domingo)'
        when safe_cast(tipo_jornada as string) = '6'
        then
            'Jornada com horário diário fixo e folga fixa (em outro dia da semana), com folga adicional periódica no domingo'
        when safe_cast(tipo_jornada as string) = '7'
        then 'Turno ininterrupto de revezamento'
        when safe_cast(tipo_jornada as string) = '9'
        then 'Demais tipos de jornada'
    end tipo_jornada,
    safe.parse_date('%d/%m/%Y', data_admissao) data_admissao,
    safe.parse_date('%d/%m/%Y', data_desligamento) data_desligamento,
    case
        when safe_cast(motivo_desligamento as string) = '1'
        then 'Rescisão com justa causa, por iniciativa do empregador'
        when safe_cast(motivo_desligamento as string) = '2'
        then 'Rescisão sem justa causa, por iniciativa do empregador'
        when safe_cast(motivo_desligamento as string) = '3'
        then 'Rescisão antecipada do contrato a termo por iniciativa do empregador'
        when safe_cast(motivo_desligamento as string) = '4'
        then 'Rescisão antecipada do contrato a termo por iniciativa do empregado'
        when safe_cast(motivo_desligamento as string) = '5'
        then 'Rescisão por culpa recíproca'
        when safe_cast(motivo_desligamento as string) = '6'
        then 'Rescisão por término do contrato a termo'
        when safe_cast(motivo_desligamento as string) = '7'
        then 'Rescisão do contrato de trabalho por iniciativa do empregado'
        when safe_cast(motivo_desligamento as string) = '8'
        then
            'Rescisão do contrato de trabalho por interesse do(a) empregado(a), nas hipóteses previstas nos arts. 394 e 483, § 1º, da CLT'
        when safe_cast(motivo_desligamento as string) = '9'
        then
            'Rescisão por opção do empregado em virtude de falecimento do empregador individual ou empregador doméstico'
        when safe_cast(motivo_desligamento as string) = '10'
        then 'Rescisão por falecimento do empregado'
        when safe_cast(motivo_desligamento as string) = '14'
        then
            'Rescisão do contrato de trabalho por encerramento da empresa, de seus estabelecimentos ou supressão de parte de suas atividades ou falecimento do empregador individual ou empregador doméstico sem continuação da atividade'
        when safe_cast(motivo_desligamento as string) = '17'
        then 'Rescisão indireta do contrato de trabalho'
        when safe_cast(motivo_desligamento as string) = '27'
        then 'Rescisão por motivo de força maior'
        when safe_cast(motivo_desligamento as string) = '33'
        then 'Rescisão por acordo entre as partes (art. 484-A da CLT)'
        when safe_cast(motivo_desligamento as string) = '34'
        then
            'Transferência de titularidade do empregado doméstico para outro representante da mesma unidade familiar'
        when safe_cast(motivo_desligamento as string) = '36'
        then 'Mudança de CPF'
        when safe_cast(motivo_desligamento as string) = '44'
        then 'Agrupamento contratual'
        when safe_cast(motivo_desligamento as string) = '49'
        then 'Falecimento do empregador doméstico sem continuação da atividade'
    end motivo_desligamento,
    safe_cast(indicador_vinculo_ativo_3112 as bool) indicador_vinculo_ativo_3112,
    safe_cast(
        replace(valor_remuneracao_dezembro, ',', '.') as float64
    ) valor_remuneracao_dezembro,
    safe_cast(
        replace(valor_remuneracao_media, ',', '.') as float64
    ) valor_remuneracao_media,
    case
        when safe_cast(sexo_empregador as string) = '1'
        then 'Masculino'
        when safe_cast(sexo_empregador as string) = '2'
        then 'Feminino'
        when safe_cast(sexo_empregador as string) = '9'
        then 'Não Identificado'
    end sexo_empregador,
    safe_cast(idade_empregador as int64) idade_empregador,
    safe_cast(
        regexp_replace(id_municipio_empregador, r'\.0$', '') as string
    ) id_municipio_empregador
from {{ set_datalake_project("br_me_trabalho_domestico_staging.microdados") }} as t
left join
    `basedosdados.br_bd_diretorios_brasil.municipio` as m
    on t.id_municipio = m.id_municipio
