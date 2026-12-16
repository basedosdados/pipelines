# br_ans_beneficiario — Beneficiários de Planos de Saúde (ANS)

Informações consolidadas de beneficiários de planos de saúde, publicadas pela ANS. Cada linha
é a quantidade de beneficiários de um plano de uma operadora, em um município, por sexo,
faixa etária e tipo de vínculo, em uma competência (mês). A fonte é mensal, e a tabela tem
dado desde mai/2014.

| | |
|---|---|
| Fonte | [Informações consolidadas de beneficiários (PDA 024)](https://dadosabertos.ans.gov.br/FTP/PDA/informacoes_consolidadas_de_beneficiarios-024/) |
| Publicação | mensal; a competência M sai no início do mês M+2 (`202610/` em 07/12/2026) |
| Revisa dados já publicados? | sim, sem aviso: competências de até cerca de cinco anos antes, ver Fonte |
| Atualização na BD | flow `check_update` diário às 21h |
| BD Pro | sim (`part_bdpro`), por `ano` e `mes` |
| Código | `pipelines/datasets/br_ans_beneficiario/`, `models/br_ans_beneficiario/` |

## Tabelas *

| Tabela | Uma linha é | Chave única | Partição | Desde | Atualização |
|---|---|---|---|---|---|
| `informacao_consolidada` | a quantidade de beneficiários de um plano, em um município, por perfil, em uma competência | 18 colunas, ver `schema.yml` | `ano` | 2014-05 | flow |

O modelo `br_ans_beneficiario__dicionario` existe em `models/`, mas não está em produção e
não compila (falta o `from`, linha 49).

## Fonte *

Uma pasta por competência (`aaaamm/`), com um zip por UF (`pda-024-icb-<UF>-aaaa_mm.zip`),
cada um com um CSV separado por `;`, em UTF-8. A pasta mais antiga disponível é a
`202105/`; de mai/2014 a abr/2021, a staging da BD é a única cópia dos dados. O dicionário
está em [`dicionario/`](https://dadosabertos.ans.gov.br/FTP/PDA/informacoes_consolidadas_de_beneficiarios-024/dicionario/).

A ANS republica competências já publicadas, sem aviso. Em cada publicação mensal, costuma
regravar uma competência de cerca de cinco anos antes; de tempos em tempos, regrava dezenas
de uma vez (em 07/12/2026, de `202111/` a `202610/`). No AC, a soma das 65 competências
republicadas tinha 0,30% de linhas a mais que a versão carregada na BD (dez/2026). Há
mudanças de cadastro: em `202604/`, a operadora `301949` (mesmo CNPJ) passou de
`ODONTOPREV S/A` para `BRADSAUDE S.A.` nas 2.622 linhas do AC.

Há quatro datas, e só duas indicam uma republicação:

| data | onde está | muda na republicação? | exemplo (`202605/`, em dez/2026) |
|---|---|---|---|
| competência | nome da pasta e `ID_CMPT_MOVEL` | não | 2026-05 |
| atualização da pasta | listagem da raiz | não | 06/07/2026 |
| modificação dos zips | listagem da pasta | sim | 07/12/2026 |
| `DT_CARGA` | coluna do CSV | sim | 2026-11-16 |

Uma republicação regrava a `DT_CARGA` de várias competências com o mesmo valor; por isso,
só a competência identifica o mês de um dado.

## Como o pipeline funciona *

- `check_update`: lê a data de modificação dos zips de cada pasta (`get_publications`) e
  compara com a última atualização da tabela (`compare_against="table_update"`). As pastas
  modificadas depois dela, novas ou republicadas, vão em `download_params["arquivos"]`.
- `extract_and_load`: baixa as pastas recebidas e grava
  `ano=/mes=/sigla_uf=/modalidade_operadora=/data.parquet` na staging, com
  `dump_mode="append"`. Os nomes dos arquivos são estáveis, então rodar de novo uma
  competência substitui a anterior na staging, que guarda uma versão de cada competência.
- Modelo dbt incremental: cada run insere da staging as linhas com `data_carga` maior que a
  maior `data_carga` da tabela, e lê a staging inteira (545 GB em dev, em 08/12/2026). Não
  substitui competências republicadas, ver Problemas conhecidos.
- Recursos do pod: o `extract_and_load` usa `memory_limit` de 4Gi. O pico medido é de cerca
  de 1,7 GB por competência; o `crawler_ans` processa uma competência e uma UF por vez.

### Agendamento

`0 21 * * *` (Brasília), o mesmo do flow monolítico anterior. A ANS não tem dia fixo de
publicação, então o flow verifica todo dia.

### Parâmetros

| Chave | O que é | Exemplo |
|---|---|---|
| `download_params.arquivos` | pastas (competências) que o `extract_and_load` baixa | `{"download_params": {"arquivos": ["202605"]}}` |

## Tratamento *

### Comum a todas as tabelas

- `parquet_partition` (`tasks.py`) lê a competência de `ID_CMPT_MOVEL`, nos formatos `%Y%m`
  ou `%Y-%m`, e cria `ano` e `mes` (estrutura da tabela). Tira os acentos de
  `MODALIDADE_OPERADORA`, que vira partição Hive (nomes de coluna e estrutura).
- No dbt, os textos perdem os acentos e passam por `initcap` (padronização); `id_municipio`
  vem do cruzamento de `CD_MUNICIPIO` (6 dígitos) com `id_municipio_6` em
  `br_bd_diretorios_brasil.municipio` (padronização para cruzar bases); `data_carga` é lida
  nos formatos `dd/mm/aaaa` (competências de 2014-05 a 2019-03) e `aaaa-mm-dd` (tipo e
  formato).

## Problemas conhecidos da fonte

### Competências republicadas são duplicadas na tabela

O filtro incremental só acrescenta linhas. Uma competência republicada entra com
`data_carga` nova ao lado da versão anterior, e a tabela passa a ter duas versões dela: é a
origem das cópias de 2024 na tabela de produção. Uma competência atrasada com `data_carga`
igual à maior da tabela é descartada (mai/2026, #2352). A estratégia de carga que substitui
as competências republicadas está em definição no #2352.

## Testes *

| Tabela | Teste | Desvio do padrão | Motivo e medição |
|---|---|---|---|
| `informacao_consolidada` | `custom_relationships` em `sigla_uf` | `ignore_values: [XX]` | a fonte publica um zip `XX` por competência, além das 27 UFs (`202610/`, dez/2026); o significado não está no dicionário da ANS |

## Operação *

Testar uma mudança em dev:

1. Pôr a label `deploy-flow` no PR (só publica se o PR muda `flows.py`).
2. Disparar o `dev-…extract_and_load` com as pastas em `download_params`. O `check_update`
   não serve: ele grava a data da fonte no backend de prod.
3. O `build_and_promote` roda o dbt da `main`, não o do PR; mudança no modelo se testa com
   `dbt run` local em dev.

Recuperar ou reprocessar uma competência:

1. Disparar o deployment do `extract_and_load` com
   `{"download_params": {"arquivos": ["202605"]}}`.
2. O run baixa só as pastas da lista e as grava na staging.

Custo: a tabela tem cerca de 3,3 bilhões de linhas e 976 GB. Consultas devem filtrar `ano`
e selecionar só as colunas necessárias.

## Pendências

- Estratégia de carga que substitui competências republicadas e recarga das 65 competências
  defasadas (#2352)
