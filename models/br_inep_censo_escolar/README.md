# br_inep_censo_escolar — Censo Escolar da Educação Básica (INEP)

Microdados do Censo Escolar da Educação Básica, publicados anualmente pelo INEP,
com uma linha por escola desde 2007 e uma linha por turma desde 2009.

| | |
|---|---|
| Fonte | [Microdados do Censo Escolar](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/censo-escolar) |
| Publicação | anual |
| Revisa dados já publicados? | sim; os zips de 2024 e de 2025 foram republicados em julho de 2026 |
| Atualização na BD | manual, uma vez por ano |
| BD Pro | não |
| Código | `models/br_inep_censo_escolar/` |

## Tabelas *

| Tabela | Uma linha é | Chave única | Partição | Desde | Atualização |
|---|---|---|---|---|---|
| `escola` | uma escola em um ano | `(ano, id_escola)` | `ano` | 2007 | manual |
| `turma` | uma turma em um ano | `(ano, id_turma)` | `ano` | 2009 | manual |
| `dicionario` | um código de uma coluna | `(id_tabela, nome_coluna, chave, cobertura_temporal)` | — | — | manual |

O conjunto publica também `matricula` (2007 a 2020) e `docente` (2009 a 2020),
que não têm modelo dbt neste repositório.

## Fonte *

O INEP publica um zip por ano, com CSVs separados por `;` em latin1 e o
dicionário de dados (`dicionário_dados_educação_básica.xlsx`).

| Arquivo | Edição | Tabela |
|---|---|---|
| `microdados_ed_basica_<ano>.csv`, um arquivo largo (426 colunas em 2024) | até 2024 | `escola` |
| `Tabela_Escola_2025_V2.csv`, `Tabela_Matricula_2025_V2.csv`, `Tabela_Turma_2025_V2.csv` e `Tabela_Docente_2025_V2.csv`, todos com uma linha por escola | 2025 | `escola` |
| `TURMAS_<ano>.CSV`, com uma linha por turma | 2021 a 2025 | `turma` |

O zip de 2025 traz também Gestor Escolar e Curso Técnico, que não entram no
conjunto.

- **Arquivos por turma:** não estão nos zips públicos de 2023 a 2025. Os de 2021
  a 2024 ficam em `gs://basedosdados-dev/raw/br_inep_censo_escolar/turma/`. A
  `turma` de 2025 é tratada na
  [#2443](https://github.com/basedosdados/pipelines/pull/2443).
- **Dado novo:** a resposta do zip traz a data de publicação no cabeçalho
  `Last-Modified`.
- **Nomes dos arquivos:** a URL de 2025 termina em sublinhado
  (`microdados_censo_escolar_2025_.zip`) e leva à republicação de julho de 2026.
  Os arquivos dela têm o sufixo `_V2`, que no Gestor Escolar vem minúsculo
  (`_v2`). Por isso `find_csv` procura pelo começo do nome, sem diferenciar
  maiúsculas de minúsculas.
- **Acesso:** o zip de 2025 tem 512 MB, e o servidor derruba a conexão com
  frequência. Ele também não envia o certificado intermediário, o que faz o
  Python recusar a conexão. Por isso `download_zip` usa `verify=False`.

## Como o pipeline funciona *

Sem pipeline: a carga é manual, ver Operação.

## Tratamento *

### `escola`

| O que | Onde | Por quê | Tipo |
|---|---|---|---|
| Os quatro arquivos de 2025 são juntados por `id_escola` em uma linha por escola | `build_escola`, em `utils.py` | até 2024 a fonte publicava um arquivo só | estrutura da tabela |
| `data_ano_letivo_inicio` e `data_ano_letivo_termino` são lidas em dois formatos, `2023-02-01` e `05FEB2024:00:00:00` | `.sql` | em 2024 e 2025 a staging tem o texto como o INEP publica; nos anos anteriores, já tem a data | correção de tipo e formato |
| `sigla_uf` vazia é preenchida pelos dois primeiros dígitos do código do município | `fill_sigla_uf`, em `utils.py` | `SG_UF` vem vazio em uma escola de 2025, e a linha se perderia na partição; a escrita falha se sobrar linha sem `sigla_uf` | exceção: valor vazio na fonte |
| Coluna da tabela sem origem na edição fica nula | `align_columns`, em `utils.py` | ver [Colunas preenchidas com nulo](#colunas-preenchidas-com-nulo) | estrutura da tabela |

#### A arquitetura descreve todos os anos

A tabela de arquitetura guarda também as colunas que a Base dos Dados já
publicou e aposentou, como `conveniada_poder_publico`, publicada até 2023.
`colunas_da_edicao` descarta as linhas cuja cobertura temporal termina antes do
ano tratado. `renames_da_fonte` levanta erro se, ainda assim, um nome de origem
mapear para dois nomes da Base dos Dados: escolher um deles em silêncio deixaria
a outra coluna toda nula.

#### Colunas preenchidas com nulo

Em 2025, 102 das 455 colunas da tabela saem nulas. Dessas, 97 têm cobertura
temporal encerrada antes de 2025 na arquitetura: 21 em 2020, 50 em 2023 e 26 em
2024. Entre as 97 estão:

- **16 colunas de profissionais** (`profissional_psicologo`,
  `profissional_bibliotecario`, `profissional_tradutor_libras` e as demais
  `IN_PROF_*`), ver [Problemas conhecidos da fonte](#problemas-conhecidos-da-fonte).
- **17 colunas descontinuadas**, ausentes tanto do dicionário do INEP quanto dos
  arquivos: `diurno`, `noturno`, `ead`, as oito `etapa_ensino_*` de indicador
  (`IN_INF`, `IN_FUND`, `IN_PROF_TEC`, `IN_EJA_FUND`, `IN_EJA_MED`, `IN_ESP`,
  `IN_ESP_CC`, `IN_ESP_CE`) e as seis `quantidade_matricula_medio_tecnico*`.

As outras 5 estão com cobertura corrente, mas o último ano com valor publicado é
2018: `material_especifico_quilombola`, `material_especifico_indigena`,
`material_especifico_nao_utiliza`, `programa_brasil_alfabetizado` e
`final_semana`.

`run_local.py` imprime as colunas com cobertura corrente que ficaram sem origem.
Essa lista serve para distinguir o que a fonte deixou de trazer do que o
tratamento perdeu.

#### Ordem e conjunto das colunas

A comparação com a tabela do BigQuery é pelo nome das colunas, e não pela
quantidade. Se uma coluna entra e outra sai, a quantidade continua igual, e uma
verificação com `len(a) == len(b)` passa com a tabela errada.

As colunas da tabela publicada são as da arquitetura, na mesma ordem, com uma
exceção: a arquitetura declara `id_distrito` (origem `CO_DISTRITO`, cobertura
corrente), e a tabela não a tem. O tratamento segue o schema da tabela, e não a
arquitetura, porque a staging é CSV e a tabela externa lê as colunas pela
posição. Acrescentar uma coluna quebraria a leitura das partições de 2007 a
2024, que estão no bucket sem ela. Publicar `id_distrito` exige recarregar todos
os anos.

### `turma`

| O que | Onde | Por quê | Tipo |
|---|---|---|---|
| O código da UF vira a sigla em `sigla_uf` | `main.py` e `turma_2024.py` | mesma chave dos outros conjuntos | padronização para cruzar bases |
| `rede` vira rótulo: `1` é `federal`, `2` é `estadual`, `3` é `municipal` e `4` é `privada` | `main.py` e `turma_2024.py` | motivo não registrado; na `escola`, a mesma coluna fica em código | exceção: código trocado por rótulo |
| Coluna da tabela ausente do arquivo fica nula | `main.py` e `turma_2024.py` | ver [Colunas vazias na `turma`](#colunas-vazias-na-turma) | estrutura da tabela |

## Dicionário

Os rótulos de `tipo_localizacao_diferenciada` vêm do dicionário de dados do INEP
(`dicionário_dados_educação_básica.xlsx`, microdados de 2024, aba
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

Os dados da `escola` seguem esses códigos em toda a série: 4, 5 e 6 só aparecem
de 2012 a 2018, e 8 a partir de 2023, como nas notas do dicionário do INEP. A
chave 8 aparece em 766 escolas em 2023, 1.069 em 2024 e 1.503 em 2025. Na
`turma`, aparece em 6.477 turmas em 2024 e 10.385 em 2025.

A origem dos rótulos das outras colunas não está registrada. O `dicionario` não
é gerado por código: a staging é um CSV, e `code/dicionario_staging.py` aplica as
correções nele (ver [Corrigir o `dicionario`](#corrigir-o-dicionario)).

## Problemas conhecidos da fonte

### Colunas de profissionais ausentes dos arquivos de 2025

O dicionário de dados do INEP descreve 16 colunas `IN_PROF_*`, mas nenhum dos
arquivos de 2025 as traz. Elas ficam nulas em 2025. Na arquitetura, a cobertura
de 15 delas termina em 2024 e a de `profissional_tradutor_libras`, em 2023.

## Testes *

| Tabela | Teste | Desvio do padrão | Motivo e medição |
|---|---|---|---|
| `escola` | `not_null_proportion_multiple_columns` | `at_least: 0.0005` e 102 colunas no `ignore_values` (sem contar as da chave) | a coluna menos preenchida de 2025, `id_lingua_indigena_3`, tem valor em 0,059% das escolas; as 102 são as de [Colunas preenchidas com nulo](#colunas-preenchidas-com-nulo) |
| `turma` | `not_null_proportion_multiple_columns` | `at_least: 0.0005` e 19 colunas no `ignore_values` (sem contar as da chave) | a coluna menos preenchida de 2025, `disciplina_pedagogicas`, tem valor em 0,060% das turmas; as 19 estão em [Colunas vazias na `turma`](#colunas-vazias-na-turma) |
| `escola` | `custom_relationships` em `id_ies_ofertante` | `ignore_values: [18210, 19333, 21869, 23890, 24378]` | códigos que não estão no diretório de instituições de ensino superior |
| `turma` | `custom_dictionary_coverage` | `rede` fora, testada por `accepted_values` | a `turma` grava o rótulo (`municipal`), e o `dicionario` tem o código |

### Colunas vazias na `turma`

Em 2025, 19 colunas da `turma` vêm vazias:

- 15 têm a série encerrada: `tipo_turma`, as 11 de atendimento educacional
  especializado (`braille`, `sinais`, `soroban` e outras),
  `disciplina_atendimento_especiais` e `disciplina_diver_socio_cultural`
  terminam em 2018, e `educacao_indigena` termina em 2020;
- `conveniada_poder_publico` e `tipo_convenio_poder_publico`: em 2022 o INEP
  trocou essas variáveis por `IN_PODER_PUBLICO_PARCERIA` e
  `TP_PODER_PUBLICO_PARCERIA`, que a tabela não traz;
- `hora_inicial` e `minuto_inicial`: o arquivo de turmas de 2025 do INEP,
  tratado na #2443, não traz `TX_HR_INICIAL` nem `TX_MI_INICIAL`, só o
  horário por dia da semana (`TX_HR_MI_*`), que a tabela não tem. Em 2024, as
  duas colunas estão preenchidas em 99% das turmas.

### Custo

O teste de preenchimento lê a partição inteira: 0,44 GB na `escola` (2025) e
0,69 GB na `turma` (2024). Os outros leem poucas colunas. O `not_null` de `ano` e
a consulta que acha o ano mais recente, feita uma vez por teste, leem a coluna
`ano` da tabela inteira.

## Operação *

### Arquivos em `code/`

| Arquivo | Conteúdo |
|---|---|
| `constants.py` | Constantes da edição da `escola`: caminhos, URL, arquivos do microdado |
| `utils.py` | Funções do tratamento da `escola`, em cinco seções: fonte, arquitetura, leitura, montagem e saída |
| `run_local.py` | Tratamento da `escola`, na máquina local |
| `upload.py` | Envio da `escola` para a staging de `basedosdados-dev` |
| `main.py` | Tratamento e envio da `turma` de 2021 a 2023 |
| `turma_2024.py` | Tratamento e envio da `turma` de 2024 |
| `dicionario_staging.py` | Correção do CSV do `dicionario` na staging de `basedosdados-dev` |

O tratamento da `escola` de 2007 a 2024 e o da `turma` de 2009 a 2020 não estão
no repositório.

### Carregar um ano novo da `escola`

1. Ajuste `ANO` e `URL` em `constants.py` e, na planilha de arquitetura, a coluna
   `original_name` e a cobertura temporal das colunas que mudaram.
2. Trate os dados. O script só baixa e extrai o zip se os CSVs não estiverem em
   disco:

   ```bash
   cd models/br_inep_censo_escolar/code
   uv run run_local.py
   ```

   A saída é um CSV por UF, em
   `~/Downloads/br_inep_censo_escolar_data/output/escola/ano=<ano>/sigla_uf=<uf>/escola.csv`.
   A variável de ambiente `CENSO_DATA_DIR` troca a pasta base, e `--output`, só a
   saída.
3. Confira a contagem de linhas e a lista de colunas sem origem que o script
   imprime, e atualize `LINHAS_ESPERADAS` em `run_local.py`.
4. Envie para a staging de dev:

   ```bash
   uv run upload.py
   ```

   A carga sobrescreve arquivo por arquivo, e os anos ausentes de `output/`
   continuam no bucket como estão. O nome do arquivo tem de ser `escola.csv`, como
   nos outros anos: a tabela externa lê tudo que houver no prefixo, e outro nome
   duplicaria a partição sem erro nenhum.
5. Rode o dbt em dev, a partir da raiz do repositório:

   ```bash
   uv run dbt run --select br_inep_censo_escolar__escola
   uv run dbt test --select br_inep_censo_escolar__escola
   ```

6. Altere também o `br_inep_censo_escolar__escola.sql`, nem que seja no
   comentário, e abra a PR com o rótulo `table-approve`. No merge, ele copia a
   staging de dev para prod e roda o dbt, só para as tabelas cujo `.sql` mudou na
   PR.

### Corrigir o `dicionario`

1. Ajuste as linhas em `code/dicionario_staging.py` e apague, se existirem,
   `code/output/dicionario/` e `code/input/staging_dicionario/`. O script
   reaproveita o CSV que estiver nessa última, e uma cópia velha voltaria para a
   staging.
2. A partir da raiz do repositório:

   ```bash
   uv run python models/br_inep_censo_escolar/code/dicionario_staging.py
   uv run dbt run --select br_inep_censo_escolar__dicionario
   uv run dbt test --select br_inep_censo_escolar
   ```

3. Altere também o `br_inep_censo_escolar__dicionario.sql`, nem que seja no
   comentário, e abra a PR com o rótulo `table-approve`.
