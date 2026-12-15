# br_cgu_emendas_parlamentares — Emendas Parlamentares (CGU)

Emendas parlamentares ao orçamento federal, publicadas pela Controladoria-Geral da União (CGU) no
Portal da Transparência, com os valores empenhados, liquidados, pagos e inscritos em restos a pagar
de cada emenda, de 2014 em diante. A mesma emenda ocupa mais de uma linha quando o gasto se divide
por localidade, programa, ação ou plano orçamentário.

| | |
|---|---|
| Fonte | [Portal da Transparência — Emendas parlamentares](https://portaldatransparencia.gov.br/download-de-dados/emendas-parlamentares) |
| Publicação | sem calendário conhecido |
| Revisa dados já publicados? | sim, cada publicação substitui a base inteira |
| Atualização na BD | flow `check_update` diário às 19:30 |
| BD Pro | sim, o ano mais recente de `ano_emenda` é pago |
| Código | `pipelines/datasets/br_cgu_emendas_parlamentares/`, `models/br_cgu_emendas_parlamentares/` |

## Tabelas *

| Tabela | Uma linha é | Chave única | Partição | Desde | Atualização |
|---|---|---|---|---|---|
| `microdados` | o gasto de uma emenda em uma localidade e uma classificação orçamentária | `(ano_emenda, id_emenda, localidade, sigla_uf_gasto, id_municipio_gasto, tipo_emenda, nome_plano_orcamentario, id_programa, id_acao, nome_funcao, nome_subfuncao)` | — | 2014 | flow |

## Fonte *

O arquivo vem de `https://portaldatransparencia.gov.br/download-de-dados/emendas-parlamentares/UNICO`,
que redireciona para o zip em `dadosabertos-download.cgu.gov.br`. O zip traz a base inteira, em seis
CSVs. Só o primeiro entra no conjunto:

- `EmendasParlamentares.csv`, que alimenta a `microdados`
- `EmendasParlamentares_Convenios.csv`
- `EmendasParlamentares_Parcerias.csv`
- `EmendasParlamentares_PlanodeTrabalhoParcerias.csv`
- `EmendasParlamentares_PlanodeTrabalhoTransferenciasEspeciais.csv`
- `EmendasParlamentares_PorFavorecido.csv`

O CSV usa `;` como separador, codificação latin1 e vírgula decimal nas seis colunas de valor
(`Valor Empenhado`, `Valor Liquidado`, `Valor Pago`, `Valor Restos A Pagar Inscritos`,
`Valor Restos A Pagar Cancelados`, `Valor Restos A Pagar Pagos`).

- **Dado novo:** a resposta do zip traz a data de publicação no cabeçalho `Last-Modified`.
- **Dicionário de dados:** [página do Portal da Transparência](https://portaldatransparencia.gov.br/pagina-interna/603482-dicionario-de-dados-emendas-parlamentares).
  Ela só abre no navegador: uma requisição automatizada recebe HTTP 405 com uma página de
  verificação humana. O zip dos dados baixa normalmente por script.

## Como o pipeline funciona *

- `check_update`: lê o `Last-Modified` do zip com um `HEAD`, sem baixar o arquivo, e compara a data
  com a última atualização da tabela no backend (`compare_against="table_update"`). Há dado novo
  quando a data da fonte é posterior. Uma publicação que só muda valores, sem linha nova, também
  conta como dado novo.
- **Rodar de novo:** o arquivo na staging se chama sempre `microdados.csv`, e cada carga substitui o
  anterior.
- **Dependência:** o `.sql` cruza a `microdados` com `basedosdados.br_bd_diretorios_brasil.uf`.
- **Nome das colunas no CSV:** o `utils.py` limpa o nome de toda coluna da fonte. Troca por espaço o
  que não é letra, dígito, `_` ou espaço, junta espaços seguidos em um só e tira os das pontas.
  `Possui Apoiador/Solicitante? ` vira `Possui Apoiador Solicitante`, o nome que o `.sql` lê.
- **Ordem das colunas no CSV:** a staging é uma tabela externa sobre CSV e lê as colunas pela
  posição. A cada carga, o `utils.py` lê no BigQuery as colunas da staging de dev e grava o CSV nessa
  ordem, com as colunas novas no fim.
- **Checagem que faz o flow falhar:** coluna da staging que não vem na fonte (ver
  [Coluna que some ou muda de nome](#coluna-que-some-ou-muda-de-nome)).

### Agendamento

O `check_update` roda todo dia às 19:30, no horário de Brasília. A carga que termina depois das 18h
fica registrada no backend com a data do dia seguinte. Por isso, um arquivo publicado no dia seguinte
a uma carga empata com a data da tabela, e o check não o vê como novo. Os dados dele só entram quando
a fonte publicar de novo, em outro dia. Com publicação diária, a tabela é recarregada dia sim, dia
não.

## Tratamento *

### `microdados`

| O que | Onde | Por quê | Tipo |
|---|---|---|---|
| Vírgula decimal vira ponto nas seis colunas de valor, que ficam FLOAT64 | `utils.py` e `.sql` | número no formato da fonte não converte para FLOAT64 | correção de tipo e formato |
| `sigla_uf_gasto` é a sigla da UF cujo nome, em maiúsculas, é igual ao da coluna `UF`; sem par no diretório, como em `Sem informação`, fica nula | `.sql` | a fonte traz o nome do estado (`SÃO PAULO`) | padronização para cruzar bases |
| `S/I` vira `Sem informação` em `numero_emenda` e `id_autor_emenda` | `.sql` | a própria fonte escreve `Sem informação` por extenso em outras colunas, como `UF` | exceção: texto da fonte alterado |
| `localidade` mantém só `Nacional`, `Exterior` e as cinco regiões; o resto fica nulo | `.sql` | ver [Localidade](#localidade) | estrutura da tabela; anular `MÚLTIPLO` é exceção, porque o valor não está em outra coluna |
| `Município`, `Código UF IBGE` e `Região` ficam de fora | `.sql` | o município e a UF já estão em `id_municipio_gasto` e `sigla_uf_gasto` | estrutura da tabela |

`id_municipio_gasto` vem de `Código Município IBGE` sem tratamento, inclusive o texto
`Sem informação`.

### Localidade

Na fonte, `Localidade de aplicação do recurso` mistura cinco formatos:

| Valor na fonte | `localidade` |
|---|---|
| `Nacional`, `Exterior` | mantido |
| `Norte`, `Nordeste`, `Sudeste`, `Sul`, `Centro-Oeste` | mantido |
| estado, como `SÃO PAULO (UF)` | nulo; o estado está em `sigla_uf_gasto` |
| município, como `VITORINO - PR` | nulo; o município está em `id_municipio_gasto` |
| `MÚLTIPLO` | nulo |

## Testes *

| Tabela | Teste | Desvio do padrão | Motivo e medição |
|---|---|---|---|
| `microdados` | `not_null_proportion_multiple_columns` | ausente | falta incluir |
| `microdados` | `not_null` nas colunas da chave | ausente | `localidade` e `sigla_uf_gasto` ficam nulas pelo tratamento; nas outras, falta incluir |
| `microdados` | `unique_combination_of_columns` | a chave tem nomes (`nome_plano_orcamentario`, `nome_funcao`, `nome_subfuncao`) em vez dos códigos | falta medir se a chave só com códigos é única |
| `microdados` | `custom_relationships` em `id_municipio_gasto` | `ignore_values: [Sem informação]` | texto da fonte para gasto sem município |

## Operação *

### Coluna nova na fonte

A carga segue com um aviso de schema (`SchemaWarning`), e a coluna entra no fim da staging, qualquer
que seja a posição dela no arquivo. Para ela chegar à `microdados`, inclua a coluna no `.sql`, no
`schema.yml`, na arquitetura e nos metadados.

### Coluna que some ou muda de nome

A carga falha antes de alterar a staging. Isso acontece com qualquer coluna da staging, inclusive as
que o `.sql` não lê. O erro é `SchemaMismatchError`, ou `KeyError` quando falta uma das seis colunas
de valor, que o `utils.py` converte antes da checagem de schema. Uma coluna que muda de nome conta
como uma que some e uma nova. Para voltar a carregar:

1. Se for uma coluna de valor, ajuste a lista `VALUES_FLOAT`, no `constants.py`.
2. Ajuste o `.sql`, se ele lê a coluna.
3. Apague a staging de dev, que é recriada na carga seguinte com as colunas da fonte:

   ```bash
   bq rm -t basedosdados-dev:br_cgu_emendas_parlamentares_staging.microdados
   gcloud storage rm -r --billing-project=basedosdados-dev \
     gs://basedosdados-dev/staging/br_cgu_emendas_parlamentares/microdados/
   ```

4. Dispare o `extract_and_load`.

### Testar uma mudança em dev

1. Abra a PR com o rótulo `deploy-flow`.
2. Dispare o `dev-br_cgu_emendas_parlamentares_microdados_check_update`.
3. Se ele terminar sem disparar a carga, porque a tabela já está em dia, dispare o
   `dev-br_cgu_emendas_parlamentares_microdados_download` com
   `{"download_params": {"reference_date": "<AAAA-MM-DD>"}}`. A data não filtra o download.

Em dev, nada é promovido para prod.
