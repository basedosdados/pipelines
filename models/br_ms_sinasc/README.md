# br_ms_sinasc — Sistema de Informações sobre Nascidos Vivos (Ministério da Saúde / DATASUS)

Microdados de nascidos vivos do SINASC, uma linha por Declaração de Nascido Vivo (DN), de 1994 em
diante. A DN é preenchida em papel e digitada nos estabelecimentos de saúde, o que explica boa
parte das inconsistências descritas abaixo. O DATASUS publica cada ano primeiro como preliminar e
depois como definitivo, e revisa anos já fechados.

| | |
|---|---|
| Fonte | [FTP do DATASUS — SINASC/1996_/Dados/DNRES](ftp://ftp.datasus.gov.br/dissemin/publicos/SINASC/1996_/Dados/DNRES/) (definitivo) e [SINASC/PRELIM/DNRES](ftp://ftp.datasus.gov.br/dissemin/publicos/SINASC/PRELIM/DNRES/) (preliminar) |
| Publicação | anual, sem data fixa |
| Revisa dados já publicados? | sim, inclusive anos já fechados |
| Atualização na BD | flow sem cron, disparado à mão (ver [Agendamento](#agendamento)) |
| BD Pro | não |
| Código | `pipelines/datasets/br_ms_sinasc/`, `models/br_ms_sinasc/` |

## Tabelas *

| Tabela | Uma linha é | Chave única | Partição | Desde | Atualização |
|---|---|---|---|---|---|
| `microdados` | uma Declaração de Nascido Vivo | não há (ver [Testes](#testes)) | `ano` (cluster `sigla_uf`) | 1994 | flow (1994–1995: carga antiga, ver [Operação](#1994-e-1995)) |
| `dicionario` | um código de uma coluna | `(id_tabela, nome_coluna, chave, cobertura_temporal)` | — | — | manual, staging própria |

## Fonte *

- Um arquivo `.dbc` por UF e ano no diretório `DNRES` (nascimentos por residência da mãe).
- O mesmo ano pode existir nos dois diretórios. `resolve_year_source` segue a ordem de
  `constants.SOURCES`, com precedência do definitivo; `dado_preliminar` marca a origem.
- 1994 e 1995 estão num terceiro diretório (`SINASC/1994_1995/Dados/DNRES/`, arquivos
  `DNR<UF><ANO>`) que o flow não lê.
- Dado novo: `get_source_max_year` lista os diretórios do FTP e devolve o maior ano.
- Documentação: estrutura do SINASC e tabelas `.CNV` (`NATURAL.CNV`, `PAISES.CNV`, `PAIS.CNV`) no
  FTP do DATASUS; manual de preenchimento da DN.

## Como o pipeline funciona *

```text
check_update  ──▶  extract_and_load  ──▶  build_and_promote
(maior ano no FTP)  (baixa e limpa o ano,   (dbt dev → prod, cobertura)
                     staging dev)
```

- `check_update` compara o maior ano do FTP (contando os dois diretórios, o que na prática é o
  preliminar) com o fim da cobertura no backend.
- Staging: CSV em `ano=<ano>/sigla_uf=<UF>/data.csv`, `dump_mode="append"`. Reenviar um ano
  substitui os arquivos de mesmo nome e preserva o resto da série. `overwrite` apagaria a série.
- O modelo é `materialized="table"`: cada `dbt run` reconstrói a tabela inteira.

### Agendamento

Sem cron. O DATASUS não tem calendário fixo e revisa anos já fechados, o que o poll por ano não
detecta (ver [Operação](#reprocessar-um-ano)).

## Tratamento *

### `microdados`

| O que | Onde | Por quê | Tipo |
|---|---|---|---|
| `id_municipio_mae` de 6 para 7 dígitos, por valor (o de 7 passa intacto) | `utils.py` | padronização para cruzar bases | padronização |
| Datas de `DDMMAAAA` para ISO, inclusive `data_registro_cartorio` | `utils.py` | o `safe_cast(... as date)` anulava o formato da fonte | correção de tipo e formato |
| Data com ano acima de 2100 (`MAX_YEAR`) vira nula, em todas as colunas de data | `utils.py` | erros de digitação (`25069202`, ano 9202) que caem fora do diretório de tempo | exceção: anulação de valor da fonte |
| Município no formato `<UF>00000` vira nulo em `id_municipio_nascimento`, `id_municipio_mae` e `id_municipio_residencia` | `br_ms_sinasc__microdados.sql` | a UF foi digitada no lugar do município; não identifica município nenhum | exceção: anulação de valor da fonte |
| Município que não existe em `br_bd_diretorios_brasil.municipio` vira nulo, nas mesmas três colunas | `br_ms_sinasc__microdados.sql` | código malformado | exceção: anulação de valor da fonte; ver [Problemas conhecidos](#municípios-extintos) |
| `id_pais_mae`: naturalidade `8` + UF válida, ou `800`, vira `800` (Brasil); `8xx` sem UF válida vira nulo; código estrangeiro mantido | `br_ms_sinasc__microdados.sql` | `NATURALMAE` mistura UF de naturalidade e país; a coluna passa a ser o país de nascimento para toda mãe (#2267) | estrutura da tabela |
| `id_uf_mae`: mantém `CODUFNATU` válido; senão usa os dígitos 2–3 de `NATURALMAE`; senão nulo | `br_ms_sinasc__microdados.sql` | preenche com outro campo da própria fonte, sem imputação (#2267) | estrutura da tabela |
| `dado_preliminar` nulo vira `'0'` | `br_ms_sinasc__microdados.sql` | anos carregados antes da coluna existir são todos definitivos | correção de tipo e formato |

Efeito do tratamento da naturalidade da mãe, simulado sobre a produção em 2026-11:

| Caso | Linhas | Anos |
|---|---|---|
| `id_pais_mae` `8xx` → `800` | 40.293.582 | 2011–2026 |
| `id_pais_mae` `830`/`899` → nulo | 5 | 2020–2023 |
| `id_uf_mae` nulo, preenchido pela naturalidade | 4.283.929 | 2011–2012 (fonte sem `CODUFNATU`) |
| `id_uf_mae` inválido (`nu`, `85`, `81`…), preenchido pela naturalidade | 1.470 | 2019–2026 |
| `id_uf_mae` inválido, sem naturalidade → nulo | 334 | 2018–2025 |

`id_uf_mae` válido nunca é sobrescrito: em 80 linhas (2015–2019) ele diverge de `NATURALMAE`, mas
concorda com `id_municipio_mae`.

## Dicionário

Staging própria, não alimentada pelo flow. Das chaves `8xx` de `id_pais_mae` só fica `800` = BRASIL.

## Problemas conhecidos da fonte

### Município digitado como `<UF>00000`

Quando o digitador não acha o município, a DN fica com o código da UF seguido de cinco zeros
(`3500000`, `2200000`). O valor tem 7 dígitos, mas não existe no IBGE. É anulado (ver
[Tratamento](#microdados)). Falta medir quantas linhas são afetadas.

### Municípios extintos

32.593 linhas de `id_municipio_residencia` com códigos que não estão no diretório atual:
cerca de 32.400 da faixa `3345xxx` (RJ) e cerca de 184 de `5306006` (GO). São municípios
que existiam na época do registro. O teste de relacionamento exclui uma lista fechada de 59 desses
códigos (RJ, SP, RS e GO/DF).

**Atenção: o modelo e a documentação anterior divergem.** O README anterior dizia que esses códigos
são mantidos. O modelo atual anula todo código fora do diretório (condição B da tabela de
Tratamento), inclusive esses, e então a exclusão no teste não tem efeito. Precisa decidir qual dos
dois vale (ver [Pendências](#pendências)).

### Linhas sem município de residência fora das partições antigas

As partições carregadas antes de 2024 não têm as linhas com `id_municipio_residencia` nulo; a
limpeza atual as inclui. Em 2018/RJ: 220.481 linhas em produção contra 220.499 na limpeza atual
sobre o `.dbc` (18 linhas a menos). Cada ano reprocessado pelo flow passa a incluí-las.

### Campos com muitos nulos por desenho da DN

| Campo | Motivo |
|---|---|
| `hora_nascimento` | não obrigatório nas versões antigas da DN |
| `apgar1`, `apgar5` | não se aplicam a parto domiciliar ou óbito precoce |
| `codigo_anomalia` | só preenchido quando há anomalia |
| `semana_gestacao` | calculado a partir de `data_ultima_menstruacao` |
| `data_nascimento_mae` | campo das versões mais recentes da DN |
| `cartorio`, `registro_cartorio`, `data_registro_cartorio` | só após o registro; o `DNRES` não traz o bloco de cartório em 2018 nem em 2024 |
| `serie_escolar_mae` | descontinuado no formulário de 2010 |
| `idade_pai` | não obrigatório |

### Valores mantidos como a fonte publica

Anos de três dígitos em `data_nascimento_mae` (978 por 1978) e a data sentinela 1899 em
`data_recebimento`.

## Como ler as tabelas

- `id_pais_mae` e `id_pais_residencia` usam tabelas de país diferentes do DATASUS: em
  `id_pais_mae` (`NATURAL.CNV`/`PAISES.CNV`) Brasil é `800` e `1` é Abu Dabi; em
  `id_pais_residencia` (`PAIS.CNV`) Brasil é `1`.
- Não há identificador único de nascimento: `sequencial_nascimento` reinicia por lote estadual e
  se repete entre reprocessamentos. Contagens devem usar linhas, não `count(distinct ...)`.
- `dado_preliminar = '1'` marca anos que o DATASUS ainda pode revisar.

## Testes *

| Tabela | Teste | Desvio do padrão | Motivo e medição |
|---|---|---|---|
| `microdados` | `unique_combination_of_columns` | ausente | não há combinação de colunas única: `sequencial_nascimento` se repete por lote e entre reprocessamentos |
| `microdados` | `not_null_proportion_multiple_columns` | ausente | falta incluir (ver [Pendências](#pendências)) |
| `microdados` | `relationships` em `id_municipio_residencia` | `where` exclui 59 códigos de municípios extintos | ver [Municípios extintos](#municípios-extintos) |

## Operação *

### Testar uma mudança em dev

1. PR com a label `deploy-flow` e mudança em `flows.py`.
2. Disparar o `dev-` do `check_update`, ou o `dev-` do `extract_and_load` com
   `{"reference_date": "<ano>-01-01"}` para um ano específico.
3. Em dev nada é promovido para prod.

### Reprocessar um ano

Disparar o `extract_and_load` de prod com `{"reference_date": "<ano>-01-01"}`. É o caminho para
trazer revisões de anos fechados e para a virada preliminar → definitivo.

### 1994 e 1995

Esses anos vêm do `microdados.csv` gravado pela carga antiga (de 1996 em diante o arquivo é
`data.csv`). Como `append` não apaga nada, recarregá-los sem apagar o arquivo antigo duplica o ano:

```bash
gcloud storage rm --billing-project=basedosdados-dev \
  "gs://basedosdados-dev/staging/br_ms_sinasc/microdados/ano=1994/sigla_uf=*/microdados.csv"
```

O flow não alcança esses anos: pedir 1994 falha em `resolve_year_source`
(`ano 1994 não está no FTP do DATASUS, nem definitivo nem preliminar`).

### Carga sem Prefect

```python
from pipelines.datasets.br_ms_sinasc import utils

source = utils.resolve_year_source(2024)
utils.download_table("microdados", 2024, source)
utils.clean_table("microdados", 2024, source)
```

`models/br_ms_sinasc/code/br_ms_sinasc_etl.py` é a carga anterior, substituída pelo flow.

## Pendências

- Decidir se códigos de municípios extintos são mantidos ou anulados, e alinhar o modelo e o teste
  (ver [Municípios extintos](#municípios-extintos)). (abrir issue)
- Medir as linhas afetadas pela anulação de `<UF>00000` e de códigos fora do diretório. (abrir issue)
- Incluir `not_null_proportion_multiple_columns` no `microdados` e `not_null` em `ano` e
  `sigla_uf`, no padrão novo (manual-equipe-dados#37). (abrir issue)
- A descrição do modelo no `schema.yml` diz "Sistema de Informações sobre Mortalidade (SIM)";
  deveria ser SINASC.
