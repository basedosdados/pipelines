# Beneficiários de Planos de Saúde (ANS)

Pipeline que mantém atualizada a tabela `informacao_consolidada` do conjunto
`br_ans_beneficiario`: quantidade de beneficiários de planos de saúde por competência
mensal, publicada pela ANS. Cada linha combina competência, município, operadora, plano
e perfil do beneficiário (sexo, faixa etária, tipo de vínculo), desde mai/2014.

## Fonte

A ANS publica os dados no [Portal de Dados Abertos](https://dadosabertos.ans.gov.br/FTP/PDA/informacoes_consolidadas_de_beneficiarios-024/),
em uma pasta por competência (`AAAAMM/`). Cada pasta traz um zip por UF
(`pda-024-icb-AC-2026_05.zip`), com um CSV separado por `;`.

A ANS publica uma pasta nova por mês, com a competência de dois meses antes: a
`202610/` saiu em 07/12/2026. A pasta mais antiga disponível é a `202105/`; de mai/2014
a abr/2021, a staging da BD é a única cópia dos dados.

A ANS também republica competências já publicadas, sem aviso. Em cada publicação
mensal, costuma regravar uma competência de cerca de cinco anos antes; de tempos em
tempos, regrava dezenas de uma vez (em 07/12/2026, de `202111/` a `202610/`). As
diferenças são pequenas: no AC, a soma das 65 competências republicadas tinha 0,30% de
linhas a mais que a versão carregada na BD. Há mudanças de cadastro, como a operadora
`301949` (mesmo CNPJ) passar de `ODONTOPREV S/A` para `BRADSAUDE S.A.` em `202604/`.

Há quatro datas, e só duas indicam uma republicação:

| data | onde está | muda na republicação? | exemplo (`202605/`, em dez/2026) |
|---|---|---|---|
| competência | nome da pasta e `ID_CMPT_MOVEL` | não | 2026-05 |
| atualização da pasta | listagem da raiz | não | 06/07/2026 |
| modificação dos zips | listagem da pasta | sim | 07/12/2026 |
| `DT_CARGA` | coluna do CSV | sim | 2026-11-16 |

Uma republicação regrava a `DT_CARGA` de várias competências com o mesmo valor, por isso
ela não identifica o mês de um dado; só a competência.

## Como a pipeline funciona

```text
check_update  ──▶  extract_and_load  ──▶  build_and_promote
(todo dia, 21h)    (pastas alteradas)     (dbt e publicação)
```

- **`check_update`**: `get_publications` lê a listagem de cada pasta e guarda a data de
  modificação mais recente dos zips. `changed_folders` seleciona as pastas modificadas
  depois da última carga da tabela (`Table.Update.latest`), sejam novas ou
  republicadas. O poll compara a modificação mais recente da fonte com a mesma data
  (`compare_against="table_update"`) e, se for maior, dispara o próximo estágio com as
  pastas em `download_params["arquivos"]`.
- **`extract_and_load`**: baixa os zips das pastas recebidas (`crawler_ans`), trata
  cada UF (`parquet_partition`) e grava
  `ano=/mes=/sigla_uf=/modalidade_operadora=/data.parquet` na staging, em modo
  `append`. O upload sobrescreve os arquivos de mesmo nome, então uma competência
  republicada substitui a anterior na staging. A staging guarda todas as competências,
  uma versão de cada.
- **`build_and_promote`**: estágio comum a todos os conjuntos
  (`pipelines/utils/metadata/flows.py`). Roda o dbt, publica em produção e atualiza a
  cobertura. A tabela é `part_bdpro`: os meses mais recentes ficam no BD Pro.

### Carga incremental

O modelo dbt é incremental, particionado por `ano` e clusterizado por `mes` e
`sigla_uf`. Em cada run, insere da staging as linhas com `data_carga` maior que a maior
`data_carga` da tabela.

Cada run lê a staging inteira: o BigQuery cobra a tabela externa pelo tamanho
descompactado, e o filtro não usa as partições da staging. Em 08/12/2026, a run em dev
custou 545 GB.

## Tratamento

- **`parquet_partition`** lê a competência de `ID_CMPT_MOVEL`, nos formatos `%Y%m` ou
  `%Y-%m`, e cria `ano` e `mes`. Tira os acentos de `MODALIDADE_OPERADORA` e lê as
  colunas de texto como `category` (`RAW_COLLUNS_TYPE`, `constants.py`). Processa uma
  UF por vez e libera a memória ao final de cada uma.
- **No dbt**, os textos perdem os acentos e passam por `initcap`; `id_municipio` vem
  do cruzamento de `CD_MUNICIPIO` (6 dígitos) com `id_municipio_6` em
  `br_bd_diretorios_brasil.municipio`; `data_carga` é lida nos formatos `dd/mm/aaaa` e
  `aaaa-mm-dd`.

## Problemas conhecidos

### Competências republicadas são duplicadas na tabela

O filtro incremental só acrescenta linhas. Uma competência republicada entra com
`data_carga` nova ao lado da versão anterior, e a tabela passa a ter duas versões dela.
É a origem das cópias de 2024 na tabela de produção. Uma competência atrasada com
`data_carga` igual à maior da tabela é descartada (mai/2026, #2352). A estratégia de
carga que substitui as competências republicadas ainda está em definição.

## Testes

Ficam em `models/br_ans_beneficiario/schema.yml` e rodam só na competência mais
recente (`where: __most_recent_year_month__`).

| teste | o que verifica |
|---|---|
| `dbt_utils.unique_combination_of_columns` | uma linha por combinação de competência, município, operadora, plano e perfil do beneficiário |
| `custom_relationships` | `sigla_uf` existe no diretório de UFs, exceto `XX` |
| `relationships` | `id_municipio` existe no diretório de municípios |
| `accepted_values` | `sexo`, `modalidade_operadora`, `cobertura_assistencia_beneficiario` e `tipo_vinculo` só com os valores esperados |

## Operação

- **Teste em dev:** com o label `deploy-flow` no PR, disparar o
  `dev-…extract_and_load` com as pastas em `download_params`. O `check_update`, mesmo
  em dev, grava em produção o registro de consulta à fonte. O `build_and_promote` usa
  os modelos dbt da `main`: mudanças nos modelos de um PR devem ser validadas com
  `dbt run` e `dbt test` locais.
- **Recuperar um mês:** disparar o deployment do `extract_and_load` com

  ```json
  {"download_params": {"arquivos": ["202605"]}}
  ```

  O run baixa só as pastas da lista e as grava na staging.
- **Custo:** a tabela tem cerca de 3,3 bilhões de linhas e 976 GB. Cada run do dbt lê
  toda a staging (545 GB em dev, em 08/12/2026). Consultas na tabela devem filtrar
  `ano` e selecionar só as colunas necessárias.
