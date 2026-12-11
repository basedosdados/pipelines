# br_tse_eleicoes

Dados do Tribunal Superior Eleitoral (TSE) sobre eleições: candidaturas, bens
declarados, prestação de contas de campanha, resultados, perfil do eleitorado e
locais de votação.

O pipeline recorrente atualiza `candidatos`, `bens_candidato`, `despesas_candidato`
e `receitas_candidato` para o ano da constante `YEAR`, em `constants.py`, que é
trocada à mão a cada eleição.

## Fonte

ZIPs no CDN do TSE, sob `https://cdn.tse.jus.br/estatistica/sead/odsele/`:

| Tabela | ZIP | CSV |
| --- | --- | --- |
| `candidatos` | `consulta_cand/consulta_cand_{ano}.zip` | `consulta_cand_{ano}_BRASIL.csv` |
| `candidatos` | `consulta_cand_complementar/consulta_cand_complementar_{ano}.zip` | `consulta_cand_complementar_{ano}_BRASIL.csv` |
| `bens_candidato` | `bem_candidato/bem_candidato_{ano}.zip` | `bem_candidato_{ano}_BRASIL.csv` |
| `despesas_candidato` | `prestacao_contas/prestacao_de_contas_eleitorais_candidatos_{ano}.zip` | `despesas_contratadas_candidatos_{ano}_BRASIL.csv` |
| `receitas_candidato` | o mesmo de `despesas_candidato` | `receitas_candidatos_{ano}_BRASIL.csv` |

Cada ZIP traz um CSV por UF e um `*_BRASIL.csv`, que é o usado. Os CSVs usam `;`
como separador, codificação ISO-8859-1 e campos entre aspas.

### Bytes NUL no CSV de despesas de 2026

O campo `DS_DESPESA` da despesa de `SQ_DESPESA` 79947890 tem dois bytes NUL
(`\x00`), um no meio de "estratégica" e outro no meio de "política". São os únicos
NUL do arquivo.

| Leitor | Resultado na linha |
| --- | --- |
| `pd.read_csv`, engine C (padrão) | 53 colunas |
| módulo `csv` do Python | 53 colunas |
| polars | lê sem erro |
| `pd.read_csv(engine="pyarrow")` | 52 colunas, erro |
| `pyarrow.csv.read_csv` | 52 colunas, erro |

O leitor de CSV do Arrow conta 52 colunas nessa linha e para. O pandas levanta
`pandas.errors.ParserError` e o `pyarrow.csv.read_csv`, `pyarrow.lib.ArrowInvalid`,
os dois com a mesma mensagem:

```text
CSV parse error: Expected 53 columns, got 52
```

O `read_csv` do pipeline usa a engine C.

## Tratamento dos dados

### Comum

- Células iguais a `#NULO`, `#NULO#`, `#NE`, `NÃO DIVULGÁVEL`, `Não Divulgável`,
  `Não divulgável`, `-1`, `-4` ou `-3` ficam vazias, exceto em `bens_candidato`.
- Colunas de categoria ficam em minúsculas e sem acento.
- Datas `dd/mm/aaaa` viram `aaaa-mm-dd`; data inválida fica vazia.
- Linhas repetidas são removidas.
- Em `candidatos`, `despesas_candidato` e `receitas_candidato`, o `id_municipio`
  vem do diretório de municípios (`br_bd_diretorios_brasil.municipio`), casando
  `SG_UE`, sem zeros à esquerda, com `id_municipio_tse`. Em eleições estaduais e
  federais, `SG_UE` traz a sigla da UF, e a linha fica sem `id_municipio`.

### `candidatos`

- A consulta de candidaturas é unida ao arquivo complementar por `SQ_CANDIDATO`.
- `data_nascimento` fica vazia quando a idade (ano corrente menos ano de
  nascimento) está fora de 18 a 119 anos.
- `nome`, `nome_urna` e `municipio_nascimento` ficam com as iniciais maiúsculas.
- Em `nacionalidade`, `brasileira nata` vira `brasileira`.
- Em `instrucao`, valores com `superior` ganham o prefixo `ensino`.

### `bens_candidato`

- Só `tipo_eleicao` (minúsculas e sem acento) e `data_eleicao` (formato de data)
  são tratadas; valores como `#NULO` ficam como na fonte.
- O valor do bem é lido como número, com vírgula decimal.
- `titulo_eleitoral_candidato` fica vazia.

### `despesas_candidato` e `receitas_candidato`

- Os zeros à esquerda saem do código de município do fornecedor ou do doador.
- Em `tipo_eleicao`, `eleicoes municipais <ano>` vira `eleicao ordinaria`, exceto
  quando seguido de ` - `.
- A vírgula decimal do valor vira ponto.
- As colunas de `VAZIOS_DESPESA` e `VAZIOS_RECEITA` existem na tabela e ficam
  vazias, porque o CSV da fonte não as traz.

## Memória em `despesas_candidato`

Para caber no limite de memória do pod do `extract_and_load` (4Gi),
`despesas_candidato` é montada sem copiar a tabela inteira:

- lê só as 35 colunas do CSV que a tabela usa (`DespesasCandidato.source_columns()`);
  nas outras tabelas, `source_columns()` devolve `None` e todas as colunas são
  lidas;
- busca o `id_municipio` num dicionário `id_municipio_tse → id_municipio`, sem
  `merge`;
- monta a saída coluna a coluna e tira cada coluna de origem da tabela lida no seu
  último uso.

Com o CSV de 2026, o pico de memória fica em 3,11 GiB. Lendo todas as colunas e com
`merge`, chega a 4,10 GiB. O CSV gravado é o mesmo nos dois casos.

## Testes dbt (`models/br_tse_eleicoes/schema.yml`)

### Tabelas sem chave

| Tabela | Motivo |
| --- | --- |
| `receitas_candidato` | As linhas se repetem com o mesmo sequencial na própria fonte do TSE, inclusive linhas 100% idênticas. Não há chave natural. |
| `despesas_candidato` | O mesmo caso de `receitas_candidato`. |
| `bens_candidato` | Sem chave por enquanto. O CSV do TSE traz `NR_ORDEM_BEM_CANDIDATO` e `SQ_CANDIDATO` + ordem não se repete em 2024 nem em 2026, mas a coluna não está na tabela. Os itens "idênticos" só ficam iguais porque a construção descarta a ordem do bem. Ver #2356. |
| `receitas_comite` | Sem chave por enquanto. Nenhuma combinação de colunas foi validada contra os dados. |
| `receitas_orgao_partidario` | Sem chave por enquanto, pelo mesmo motivo de `receitas_comite`. |

### `numero_candidato` e não `sequencial_candidato`

Nas tabelas `resultados_candidato*`, a chave usa `numero_candidato`. Em 2026,
`sequencial_candidato` se repete em 216 casos, que são pares de candidatos com
números diferentes e o mesmo sequencial. O número é um identificador mais confiável.

### Testes de unicidade só de 2016 em diante

Os testes de unicidade de `candidatos`, `resultados_candidato_municipio`,
`resultados_candidato_municipio_zona` e `vagas` usam `where: ano >= 2016`. Nas
tabelas inteiras, as chaves repetem em anos antigos (medição de 24/11/2026 em
`basedosdados-dev`, grupos repetidos por ano):

| Tabela | Anos com grupos repetidos |
| --- | --- |
| `candidatos` | 1994 (1.135), 1996 (480), 2000 (1.962), 2002 (1.949), 2004 (1.279), 2006 (2.354), 2008 (61.704) |
| `resultados_candidato_municipio` | 1998 (5.587), 2000 (1.014), 2002 (89), 2004 (88), 2006 (72), 2014 (417) |
| `resultados_candidato_municipio_zona` | 1998 (7.640), 2000 (1.460), 2002 (260), 2004 (92), 2006 (243), 2014 (447) |
| `vagas` | 2008 (162) e 2012 (262), todos com `id_eleicao` nulo |

De 2016 em diante, nenhuma das quatro chaves repete. As duplicatas são do dado
histórico do TSE e não foram tratadas nesta etapa.

### Municípios do exterior e voto em trânsito

Os testes `custom_relationships` de `id_municipio_tse` ignoram as linhas com
`sigla_uf` igual a `ZZ` (exterior) ou `VT`, com `where` no próprio teste. Nessas
linhas, o código TSE não existe em `br_bd_diretorios_brasil.municipio`: são 294
códigos `ZZ` em `perfil_eleitorado_municipio_zona` e 276 `ZZ` mais 27 `VT` (todos
de 2010) em `resultados_candidato_municipio`. O código `73709` (Boa Esperança do
Norte, MT) segue no `ignore_values`. O código `91065`, de `MT` e só de 2002, também
não existe no diretório. Ele está no `ignore_values` de `perfil_eleitorado_municipio_zona`
e dos 6 modelos `resultados_*` com `id_municipio_tse` (de 48 a 179 linhas por tabela).

### Testes de preenchimento

Seguem o ADR-0004 do manual da equipe de dados (manual-equipe-dados#37): um teste
para as colunas que precisam estar sempre preenchidas e outro para as demais.

**`not_null`**, que exige 100% de preenchimento, vai em:

- `ano`, a coluna de partição, sem `where`. O `dicionario` não é particionado e
  fica sem `ano`;
- as colunas da chave única de cada tabela, com `where: __most_recent_year__`,
  porque uma chave nula passa no teste de unicidade (os nulos são agrupados). O
  manual pede `__most_recent_year_month__` para essas colunas, mas nenhuma tabela
  deste conjunto tem a coluna `mes`;
- as colunas centrais das tabelas sem chave, também com `where:
  __most_recent_year__`: `valor_item` em `bens_candidato`, `valor_despesa` em
  `despesas_candidato` e `valor_receita` em `receitas_candidato`,
  `receitas_comite` e `receitas_orgao_partidario`.

O `dicionario` testa `not_null` sem `where` nas colunas da chave, porque não tem
`ano`. Em `pesquisa_eleitoral*`, os `not_null` de `ano` e `id_pesquisa` já
existiam e também não têm `where`.

**`not_null_proportion_multiple_columns`** vai em todas as tabelas, com `at_least:
0.10`. Ele só garante que nenhuma coluna está quase vazia.

O `ignore_values` desse teste lista apenas as colunas que já têm `not_null`, para
não repetir a checagem. Nenhuma coluna pouco preenchida fica de fora do teste: se o
preenchimento de uma coluna cair abaixo de 10%, o teste falha.

Uma coluna central que a fonte entregue com nulos perde o `not_null` e volta para
o teste de proporção. Quando isso acontecer, registrar aqui a coluna e o motivo.
