# br_inep_censo_escolar

## Contexto

Microdados do Censo Escolar da Educação Básica, publicados anualmente pelo
INEP. O conjunto publica cinco tabelas — `escola`, `turma`, `matricula`,
`docente` e `dicionario` —, das quais três têm modelo dbt aqui: `escola`, uma
linha por escola; `turma`, uma linha por turma; e `dicionario`.

A partir de 2025 o INEP passou a distribuir os microdados em arquivos
separados — Escola, Matrícula, Turma, Docente, Gestor Escolar e Curso Técnico —
onde antes havia um único arquivo largo (`microdados_ed_basica_2024.csv`, com
426 colunas). A tabela `escola` é montada juntando quatro desses arquivos por
`id_escola`.

## Estrutura do código

| Arquivo | Conteúdo |
|---|---|
| `code/constants.py` | Constantes da edição: caminhos, URL, arquivos do microdado |
| `code/utils.py` | Funções do tratamento, em cinco seções: fonte, arquitetura, leitura, montagem e saída |
| `code/run_local.py` | Orquestrador para execução local |
| `code/upload.py` | Carga do que está em `output/` para o staging de `basedosdados-dev` |
| `code/dicionario_staging.py` | Correção do CSV do `dicionario` na staging de `basedosdados-dev` |
| `code/turma_2024.py` | Tratamento da `turma`, edição 2024 |
| `code/main.py` | Tratamento da `turma` de 2021 a 2023, a partir do bucket |

Os dois últimos são de edições anteriores e tratam a `turma`, que segue em 2024.

As funções de `utils.py` não dependem de estado global: recebem o caminho do
arquivo e a arquitetura, e devolvem `DataFrame`. Servem tanto a um script de
edição quanto a uma task de flow.

Os dados intermediários ficam em `~/Downloads/br_inep_censo_escolar_data/`,
fora do repositório. A variável de ambiente `CENSO_DATA_DIR` altera esse
caminho.

## Como rodar

```bash
cd models/br_inep_censo_escolar/code

uv run run_local.py                  # trata
uv run run_local.py --output /tmp/x  # outro destino
```

O download e a extração acontecem só se os CSVs não estiverem em disco.

A saída é um CSV por unidade da federação, em
`<saída>/escola/ano=<ano>/sigla_uf=<uf>/escola.csv`. `run_local.py` não envia
nada ao BigQuery; o envio é feito por `upload.py`.

A carga sobrescreve arquivo por arquivo, e não o prefixo inteiro: os anos
ausentes de `output/` continuam no bucket como estão. Por isso o nome do arquivo
tem de bater com o que já está lá — a tabela externa lê tudo que houver no
prefixo, e um nome diferente duplicaria a partição em silêncio. Aqui é
`escola.csv`, nos 19 anos.

O schema da tabela publicada é lido pela API de metadados (`get_table`), que
não cria job no BigQuery e por isso funciona com a credencial de
desenvolvimento — ao contrário de `bd.read_sql`, que falha na máquina local.

## Particularidades da fonte

| Comportamento | Tratamento |
|---|---|
| A URL de 2025 termina em sublinhado (`microdados_censo_escolar_2025_.zip`), que é a republicação de julho de 2026 | `URL`, em `constants.py` |
| Os arquivos dessa republicação ganharam sufixo `_V2`, e no Gestor Escolar o sufixo veio minúsculo (`_v2`) | `find_csv` procura pelo começo do nome, sem diferenciar caixa |
| O zip tem 512 MB, e o download e a extração são demorados | `prepare_input` pula cada etapa que já está feita |
| `SG_UF` vem vazio em uma escola de 2025, com o código do município preenchido | `fill_sigla_uf` completa pelos dois primeiros dígitos do código, e a escrita falha se sobrar linha sem partição |
| As datas do ano letivo de 2024 e 2025 vêm como `05FEB2024:00:00:00`, e assim estão na staging; nos anos anteriores, a staging tem `2023-02-01` | `br_inep_censo_escolar__escola.sql` lê os dois formatos |

## A arquitetura descreve todos os anos

A tabela de arquitetura guarda também as colunas que a Base dos Dados já
publicou e aposentou, e algumas delas vêm da mesma coluna de origem que uma
coluna corrente. `IN_PODER_PUBLICO_PARCERIA` alimenta `poder_publico_parceria`,
que é a atual, e `conveniada_poder_publico`, publicada até 2023.

`colunas_da_edicao` descarta as linhas cuja cobertura temporal termina antes do
ano tratado, e `renames_da_fonte` levanta erro se, ainda assim, um nome de
origem mapear para dois nomes da Base dos Dados. Sem esse corte a coluna cai no
nome aposentado e a corrente sai inteiramente nula.

## Colunas preenchidas com nulo

Em 2025, 102 das 455 colunas da tabela saem nulas. Sessenta e quatro delas têm
cobertura temporal encerrada antes de 2025: são colunas que a tabela guarda de
anos anteriores.

As outras 38 estão com cobertura corrente e não têm coluna correspondente em
nenhum dos arquivos de 2025. Dividem-se em três grupos:

- **16 colunas de profissionais** (`profissional_psicologo`,
  `profissional_bibliotecario`, `profissional_tradutor_libras` e as demais
  `IN_PROF_*`). O dicionário de dados do INEP descreve essas colunas, mas
  nenhum dos arquivos publicados as traz. Estavam preenchidas em 2024.
- **17 colunas descontinuadas**, ausentes tanto do dicionário quanto dos
  arquivos: `diurno`, `noturno`, `ead`, as sete `etapa_ensino_*` de indicador
  (`IN_INF`, `IN_FUND`, `IN_PROF_TEC`, `IN_EJA_FUND`, `IN_EJA_MED`, `IN_ESP`,
  `IN_ESP_CC`, `IN_ESP_CE`) e as seis `quantidade_matricula_medio_tecnico*`.
- **5 colunas paradas há mais tempo**: `material_especifico_quilombola`,
  `material_especifico_indigena`, `material_especifico_nao_utiliza`,
  `programa_brasil_alfabetizado` e `final_semana`. A arquitetura declara coluna
  de origem para elas até 2022 e cobertura temporal corrente, mas o último ano
  com valor publicado é 2018.

`run_local.py` imprime a lista a cada execução, separada nesses dois grupos. É
por ela que se distingue o que a fonte deixou de trazer do que o tratamento
perdeu no caminho.

## Verificação de colunas

A comparação com a tabela do BigQuery é por conjunto, e não por quantidade. Com
`len(a) == len(b)`, uma coluna que entra compensa uma que sai e a verificação
passa com a tabela errada.

A ordem das colunas da tabela publicada é exatamente a da arquitetura, com uma
exceção: a arquitetura declara `id_distrito` (origem `CO_DISTRITO`, cobertura
corrente) e a tabela não a tem. O tratamento segue o schema da tabela, e não a
arquitetura, porque o staging é CSV e a tabela externa casa coluna por posição
— acrescentar uma coluna quebraria a leitura das partições de 2007 a 2024, que
já estão no bucket com o layout antigo. Publicar `id_distrito` exige recarregar
todos os anos.

## Testes

Os testes da `escola` (7 GB) e da `turma` (13,5 GB) leem só o ano mais recente
(`where: __most_recent_year__`), porque as duas tabelas passam de 5 GB. A
exceção é o `not_null` de `ano`, que roda sem filtro: com o filtro, uma linha
com `ano` nulo nunca seria lida. O `dicionario`, com 375 linhas, é testado
inteiro.

| Tabela | Chave única e `not_null` | Teste do dicionário |
|---|---|---|
| `escola` | `ano`, `id_escola` | 15 colunas |
| `turma` | `ano`, `id_turma` | 7 colunas |
| `dicionario` | `id_tabela`, `nome_coluna`, `chave`, `cobertura_temporal` | — |

O custo de cada teste se mede pelo tamanho da partição. A partição de 2025 da
`escola` tem 0,44 GB; a de 2024 da `turma` tinha 0,69 GB, e a de 2025 não foi
medida. O teste de preenchimento lê a partição inteira; os outros leem poucas
colunas. O `not_null` de `ano` e a consulta que acha o ano mais recente, feita
uma vez por teste, leem a coluna `ano` da tabela inteira.

### Preenchimento

O teste de preenchimento serve para pegar coluna que chega vazia. O `at_least`
é `0.0005` nas duas tabelas, abaixo da coluna menos preenchida de 2025:
`id_lingua_indigena_3` na `escola`, com 0,059% das escolas, e
`disciplina_pedagogicas` na `turma`, com 0,060% das turmas.

Ficam fora do teste (`ignore_values`) as colunas da chave, que já têm
`not_null`, e as colunas vazias em 2025:

- **`escola`, 102 colunas:** as de "Colunas preenchidas com nulo".
- **`turma`, 19 colunas:**
  - 15 de série encerrada: `tipo_turma`, as 11 de atendimento educacional
    especializado (`braille`, `sinais`, `soroban`…),
    `disciplina_atendimento_especiais` e `disciplina_diver_socio_cultural`
    terminam em 2018, e `educacao_indigena` termina em 2020;
  - `conveniada_poder_publico` e `tipo_convenio_poder_publico`: em 2022 o INEP
    trocou essas variáveis por `IN_PODER_PUBLICO_PARCERIA` e
    `TP_PODER_PUBLICO_PARCERIA`, que a tabela não traz;
  - `hora_inicial` e `minuto_inicial`: o arquivo de turmas de 2025 do INEP,
    incorporado na #2443, não traz mais `TX_HR_INICIAL` nem `TX_MI_INICIAL`, só
    o horário por dia da semana (`TX_HR_MI_*`), que a tabela não leva. Em 2024
    estavam preenchidas em 99% das turmas.

### Dicionário

O teste do dicionário cobre todas as colunas que o `dicionario` descreve: as 15
da `escola` e, na `turma`, todas menos `rede`. A `rede` da `turma` é gravada
como rótulo (`municipal`, `estadual`…), enquanto o `dicionario` tem o código, e
por isso é testada por `accepted_values`.

O `dicionario` não tem código no repositório: a staging é um CSV, corrigido por
`code/dicionario_staging.py`. O script tira o espaço do fim de `nome_coluna`,
que deixava sete colunas da `escola` sem casar com o teste, e grava as chaves
de `tipo_localizacao_diferenciada` com os rótulos do dicionário de dados do
INEP (`dicionário_dados_educação_básica.xlsx`, microdados de 2024, aba
`microdados_unidade_coleta`):

| Chave | Cobertura | Rótulo |
|---|---|---|
| 0 | (1) | A escola não está em área de localização diferenciada |
| 1 | (1) | Área de assentamento |
| 2 | (1) | Terra indígena |
| 3 | (1) | Área onde se localiza comunidade remanescente de quilombos |
| 4 | 2012(1)2018 | Unidade de uso sustentável |
| 5 | 2012(1)2018 | Unidade de uso sustentável em terra indígena |
| 6 | 2012(1)2018 | Unidade de uso sustentável em área remanescente de quilombos |
| 8 | 2023(1) | Área onde se localizam povos e comunidades tradicionais |

Na `escola`, os rótulos de 0 a 3 estavam cada um uma chave acima (o de 0 na
chave 1, e assim por diante). Os dados seguem o código do INEP em toda a série:
4, 5 e 6 só aparecem de 2012 a 2018, e 8 a partir de 2023, como nas notas do
dicionário do INEP. Na `turma`, a coluna já tinha as chaves de 0 a 6 e ganhou a
8. O INEP criou a categoria 8 em 2023; ela aparece em 766 escolas em 2023, 1.069
em 2024 e 1.503 em 2025, e em 6.477 turmas em 2024 e 10.385 em 2025.

### Diretórios

Na `escola`, o `custom_relationships` de `id_ies_ofertante` ignora
(`ignore_values`) os códigos de IES `18210`, `19333`, `21869`, `23890` e
`24378`, que não estão no diretório de instituições de ensino superior.
