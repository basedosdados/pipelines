# br_ms_sim — Sistema de Informações sobre Mortalidade (Ministério da Saúde / DATASUS)

Microdados de óbitos não fetais (CID-10) do SIM, uma linha por declaração de óbito, de 1996 em
diante, mais quatro tabelas agregadas por município calculadas a partir deles. O DATASUS publica
cada ano primeiro como preliminar e o substitui pelo definitivo cerca de um ano após o fechamento.

| | |
|---|---|
| Fonte | [FTP do DATASUS — SIM/CID10/DORES](ftp://ftp.datasus.gov.br/dissemin/publicos/SIM/CID10/DORES/) (definitivo) e [SIM/PRELIM/DORES](ftp://ftp.datasus.gov.br/dissemin/publicos/SIM/PRELIM/DORES/) (preliminar) |
| Publicação | anual, sem data fixa; o DATASUS republica o SIM cerca de duas vezes por ano |
| Revisa dados já publicados? | sim: o ano preliminar é revisto até virar definitivo |
| Atualização na BD | flow sem cron, disparado à mão (ver [Agendamento](#agendamento)) |
| BD Pro | não |
| Código | `pipelines/datasets/br_ms_sim/`, `models/br_ms_sim/` |

## Tabelas *

| Tabela | Uma linha é | Chave única | Partição | Desde | Atualização |
|---|---|---|---|---|---|
| `microdados` | uma declaração de óbito | `(ano, sigla_uf, sequencial_obito, id_municipio_residencia_datasus)` | `ano` (cluster `sigla_uf`) | 1996 | flow |
| `municipio` | óbitos de um município de residência num ano | `(ano, sigla_uf, id_municipio)` | `ano` | 1996 | flow, depois do `microdados` |
| `municipio_causa` | … por causa básica | `(ano, sigla_uf, id_municipio, causa_basica)` | `ano` | 1996 | flow |
| `municipio_causa_idade` | … por causa básica e idade | `(ano, sigla_uf, id_municipio, causa_basica, idade)` | `ano` | 1996 | flow |
| `municipio_causa_idade_sexo_raca` | … por causa básica, idade, sexo e raça/cor | `(ano, sigla_uf, id_municipio, causa_basica, idade, sexo, raca_cor)` | `ano` | 1996 | flow |
| `dicionario` | um código de uma coluna | `(id_tabela, nome_coluna, chave, cobertura_temporal)` | — | — | manual (ver [Dicionário](#dicionário)) |

As agregadas são tabelas, não views: só acompanham o `microdados` quando são rematerializadas,
e o flow faz isso a cada carga (`constants.AGGREGATE_TABLES`). Elas não excluem nenhum óbito:
sem município IBGE, `id_municipio` fica nulo.

## Fonte *

- Um arquivo `.dbc` (DBF comprimido) por UF e ano: `DO{UF}{ANO}.dbc`, encoding ISO-8859-1.
- O mesmo ano pode existir nos dois diretórios. `resolve_year_source` dá precedência ao
  definitivo; a coluna `dado_preliminar` marca a origem (`1` preliminar, `0` definitivo).
- Dado novo: `get_source_max_year` lista os dois diretórios do FTP e devolve o maior ano, sem
  baixar nenhum arquivo.
- Estrutura das colunas e tabelas de rótulos (`.CNV`), incluindo o de-para de municípios
  `MUNICBR.CNV`: [OBITOS_CID10_TAB.zip](ftp://ftp.datasus.gov.br/dissemin/publicos/SIM/CID10/TAB/OBITOS_CID10_TAB.zip).

## Como o pipeline funciona *

```text
check_update  ──▶  extract_and_load  ─────────────────────────────▶  (fim)
(maior ano no FTP)  baixa e limpa o ano → staging dev →
                    dbt microdados + 4 agregadas → prod
```

- `check_update` compara o maior ano do FTP com o fim da cobertura do `microdados` no backend.
  Se for maior, dispara o `extract_and_load` com `reference_date = <ano>-01-01`.
- `extract_and_load` usa `run_extract_and_load_with_derived_tables`: materializa e promove o
  `microdados` e as quatro agregadas na mesma execução, sem passar pelo `build_and_promote`
  genérico.
- Staging: CSV em `ano=<ano>/sigla_uf=<UF>/microdados.csv`, `dump_mode="append"`. Os caminhos são
  fixos, então reenviar um ano sobrescreve só aquele ano. `overwrite` apagaria a série inteira.
- O `microdados` é `materialized="table"`: cada `dbt run` reconstrói a tabela toda a partir da
  staging.

### Agendamento

Sem cron. O DATASUS não tem calendário fixo e o poll por ano não pegaria revisões dentro do ano
preliminar (ver [Operação](#operação)). O `check_update` aceita disparo manual.

## Tratamento *

### `microdados`

| O que | Onde | Por quê | Tipo |
|---|---|---|---|
| Município de 6 para 7 dígitos, pelo diretório `br_bd_diretorios_brasil.municipio` (`id_municipio_6`) | `utils.py` | padronização para cruzar com outras bases | padronização |
| Códigos inválidos de `sexo` (`0`, `6`, `7`, `9`) viram nulo | `utils.py` | não existem na documentação do SIM | correção de tipo e formato |
| `DTOBITO` vazio ou `00000000` vira nulo | `utils.py` | data inexistente | correção de tipo e formato |
| `id_municipio_residencia` corrigido pelo de-para `MUNICBR.CNV`; o original fica em `id_municipio_residencia_datasus` | `br_ms_sim__microdados.sql` | até 2005 a fonte usa códigos que não existem no IBGE (tabela abaixo) | padronização para cruzar bases, com o original preservado |
| 24 óbitos de residentes do TO gravados no arquivo de GO (10 em 1999, 14 em 2001) passam para TO; os 10 de 2001 que também estão no arquivo do TO são descartados | `br_ms_sim__microdados.sql`, lista fechada por `sequencial_obito` | são o mesmo óbito, com os mesmos dados | exceção: descarte de cópia; ver [Problemas conhecidos](#óbitos-do-to-no-arquivo-de-go) |
| `dado_preliminar` nulo vira `'0'` | `br_ms_sim__microdados.sql` | anos carregados antes da coluna existir vieram todos do definitivo | correção de tipo e formato |

| Código da fonte | Óbitos | Anos | `id_municipio_residencia` |
|---|---|---|---|
| 3345xxx (subdivisões do Rio de Janeiro) | 149.940 | 1996–1998 | 3304557 |
| 3580xxx (subdivisões de São Paulo) | 26 | 1996–1998 | 3550308 |
| 4314530 (Pinto Bandeira) | 37 | 2001–2002 | 4314548 |
| XX00000 (município ignorado, só a UF) | 68.489 | 1996–2005 | nulo |
| 5306006 (não existe no de-para) | 1 | 2003 | nulo |

### Agregadas

Diferenças em relação às versões anteriores (até 2019):

- `municipio_causa_idade_sexo_raca`: `sexo` e `raca_cor` em texto (`masculino`, `branca`), como no
  `microdados`, e não mais em código.
- `municipio_causa_idade`: `ano` em INT64, como nas demais.
- Óbitos sem município de residência, que ficavam de fora a partir de 2006, entram com
  `id_municipio` nulo.

## Dicionário

Vem de uma staging própria, alimentada por `models/br_ms_sim/code/update_dicionario.py`, e não é
atualizado pelo flow. Os rótulos de `dado_preliminar` precisam ser acrescentados por lá.

## Problemas conhecidos da fonte

### Datas de óbito vazias em 1996–2005

3.628 óbitos sem `data_obito` (796 em 1996, 852 em 1997, 1.088 em 1998, 392 em 1999, 497 em 2000,
1 em cada ano de 2002, 2004 e 2005). Conferido em jun/2026 contra os `.dbc` de 1996 de MA, MG, GO e
SP: o número de `DTOBITO` vazio ou `00000000` na fonte é igual ao de nulos na tabela. Mantido como
a fonte publica.

### Códigos de sexo inválidos

10.771 óbitos com `sexo` nulo em 1996–2024 (medido em jun/2026): de 0,08% a 0,25% por ano em
1996–2001, quase zero em 2002–2019 e cerca de 0,04% a partir de 2020. Em 2023, AC e SP, o número de
códigos inválidos no `.dbc` é igual ao de nulos na tabela.

### Um óbito sem causa básica (PB, 2005)

Uma linha de 2005, PB, com `causa_basica`, `sequencial_obito`, `data_obito` e `sexo` nulos.
Mantida.

### Óbitos do TO no arquivo de GO

Ver [Tratamento](#microdados). A correção é uma lista fechada: um caso novo de óbito na UF errada
precisa ser investigado e acrescentado à lista, não é corrigido por regra.

## Como ler as tabelas

- `id_municipio_residencia` é o município IBGE; para reproduzir o dado como o DATASUS publica, use
  `id_municipio_residencia_datasus`.
- `dado_preliminar = '1'` marca anos que o DATASUS ainda pode revisar.

## Testes *

| Tabela | Teste | Desvio do padrão | Motivo e medição |
|---|---|---|---|
| `microdados` | `unique_combination_of_columns` | inclui `id_municipio_residencia_datasus` na chave | `sequencial_obito` é numerado por arquivo; os óbitos movidos de GO para TO repetem sequenciais do TO |
| `microdados` | `not_null_proportion` em `causa_basica`, `data_obito`, `sexo` | `at_least: 0.99` por coluna | nulos da fonte (ver [Problemas conhecidos](#problemas-conhecidos-da-fonte)); a migração para o padrão novo de testes de preenchimento ainda não foi feita (ver [Pendências](#pendências)) |

## Operação *

### Testar uma mudança em dev

1. PR com a label `deploy-flow` e mudança em `flows.py` (sem ela, nada é implantado).
2. Disparar o `dev-` do `check_update`. Se a cobertura já está em dia, ele encerra sem carregar
   nada; para forçar um ano, disparar o `dev-` do `extract_and_load` com
   `{"reference_date": "<ano>-01-01"}`.
3. Em dev nada é promovido para prod.

### Reprocessar um ano

Disparar o `extract_and_load` de prod com `{"reference_date": "<ano>-01-01"}`. É o caminho para
trazer revisões de um ano preliminar e para a virada preliminar → definitivo, que troca o dado e
muda `dado_preliminar` de `1` para `0`.

### Carga sem Prefect

`utils.py` não importa Prefect:

```python
from pipelines.datasets.br_ms_sim import utils

source = utils.resolve_year_source(2025)
utils.download_table("microdados", 2025, source)
utils.clean_table("microdados", 2025, source)
```

Os scripts em `models/br_ms_sim/code/microdados/` são a carga anterior: não conhecem
`dado_preliminar` e gravam uma coluna a menos. Não usar.

## Pendências

- Série 1996–2024 na staging foi gravada pela limpeza anterior, que anulava o código `6` de
  `local_ocorrencia` (aldeia indígena). O dado não está na staging; só reprocessar os `.dbc`
  recupera. O README anterior citava um `reprocess_br_ms_sim.py` que não existe no repositório.
  (abrir issue)
- Migrar os testes de preenchimento para o padrão novo (manual-equipe-dados#37). (abrir issue)
