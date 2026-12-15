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
- Nas duas tabelas `perfil_eleitorado_*`, aplica-se um `nullif` à coluna `situacao_biometria`, substituindo string vazia por nulo.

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
| `receitas_candidato_doador_originario` | Não há chave natural. Há linhas 100% idênticas, em todas as colunas, já no staging, e nenhuma combinação de colunas as separa. Medição de 15/12/2026 em `basedosdados-dev`, linhas repetidas por ano: 2018 (1.409 de 127.628), 2020 (1.085 de 145.148), 2022 (2.288 de 174.124) e 2024 (1.115 de 94.066), de 0,7% a 1,3%. |
| `bens_candidato` | Sem chave por enquanto. O CSV do TSE traz `NR_ORDEM_BEM_CANDIDATO` e `SQ_CANDIDATO` + ordem não se repete em 2024 nem em 2026, mas a coluna não está na tabela. Os itens "idênticos" só ficam iguais porque a construção descarta a ordem do bem. Ver #2356. |
| `receitas_comite` | Sem chave por enquanto. Nenhuma combinação de colunas foi validada contra os dados. |
| `receitas_orgao_partidario` | Sem chave por enquanto, pelo mesmo motivo de `receitas_comite`. |

### `numero_candidato` e não `sequencial_candidato`

Nas tabelas `resultados_candidato*`, a chave usa `numero_candidato`. Em 2026,
`sequencial_candidato` se repete em 216 casos, que são pares de candidatos com
números diferentes e o mesmo sequencial. O número é um identificador mais confiável.

### Escopo dos testes: ano mais recente

Os testes das tabelas particionadas por `ano` usam `where:
__most_recent_year__`, para rodar só na carga mais recente. As exceções são o
`not_null` de `ano` (o filtro já descarta as linhas com `ano` nulo, então o teste
não verificaria nada), o `not_null_proportion_multiple_columns` (ver "Testes de
preenchimento") e o `dicionario`, que não tem `ano`.

O padrão é testar só o ano mais recente. Antes de padronizar, os testes foram
rodados nas tabelas inteiras, para mapear problemas nos anos antigos. Esse
mapeamento só mostrou duplicatas em quatro tabelas, `candidatos`:

| Tabela | Anos com grupos repetidos |
| --- | --- |
| `candidatos` | 1994 (1.135), 1996 (480), 2000 (1.962), 2002 (1.949), 2004 (1.279), 2006 (2.354), 2008 (61.704) |
| `resultados_candidato_municipio` | 1998 (5.587), 2000 (1.014), 2002 (89), 2004 (88), 2006 (72), 2014 (417) |
| `resultados_candidato_municipio_zona` | 1998 (7.640), 2000 (1.460), 2002 (260), 2004 (92), 2006 (243), 2014 (447) |
| `vagas` | 2008 (162) e 2012 (262), todos com `id_eleicao` nulo |

De 2016 em diante, nenhuma das quatro chaves repete. As duplicatas são do dado
histórico do TSE e não foram tratadas nesta etapa. Como o teste cobre só o ano mais
recente, elas não são verificadas. Nas demais tabelas, o mapeamento na tabela inteira
não encontrou chaves repetidas.

### Municípios do exterior e voto em trânsito

Os testes `custom_relationships` de `id_municipio_tse` ignoram as linhas com
`sigla_uf` igual a `ZZ` (exterior) ou `VT`. O `where` desses testes combina esse
filtro com `__most_recent_year__`. Nessas linhas, o código TSE não existe em
`br_bd_diretorios_brasil.municipio`. Na medição da tabela inteira, são 294
códigos `ZZ` em `perfil_eleitorado_municipio_zona` e 276 `ZZ` mais 27 `VT` (todos
de 2010) em `resultados_candidato_municipio`. Como o teste roda só no ano mais
recente, os `VT` de 2010 ficam fora da partição testada e o filtro de `VT` hoje não
tem efeito. O código `73709` (Boa Esperança do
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
  `receitas_comite`, `receitas_orgao_partidario` e
  `receitas_candidato_doador_originario` (que também tem `not_null` nas colunas essenciais).

O `dicionario` testa `not_null` sem `where` nas colunas da chave, porque não tem
`ano`. Em `pesquisa_eleitoral*`, o `not_null` de `id_pesquisa` tem `where:
__most_recent_year__`, como os demais, e o de `ano` fica sem.

**`not_null_proportion_multiple_columns`** vai em todas as tabelas, com `at_least:
0.10` (`0.02` em `candidatos`, `partidos`, `receitas_candidato` e
`receitas_orgao_partidario`, e `0.05` em `receitas_candidato_doador_originario`), sem `where`, ou seja, na tabela inteira. É a única exceção ao escopo do ano
mais recente: há anos em que colunas ficam totalmente vazias (por exemplo,
`id_municipio` em ano de eleição federal), e testar um ano só obrigaria a ajustar o
limiar ou o `ignore_values` a cada carga. Na tabela inteira, o limiar é mais
universal. Ele só garante que nenhuma coluna está quase vazia.

O `ignore_values` desse teste lista as colunas que já têm `not_null`, para não
repetir a checagem, e as colunas totalmente vazias na tabela, descritas em "Colunas
totalmente vazias" abaixo.

Uma coluna central que a fonte entregue com nulos perde o `not_null` e volta para
o teste de proporção. Quando isso acontecer, registrar aqui a coluna e o motivo.

#### Colunas de chave sem `not_null`

Estas colunas fazem parte da chave única, mas têm nulos nos dados. Por isso ficam
sem `not_null` e passam pelo teste de proporção, sem `ignore_values`. A chave
continua única, porque o teste agrupa as linhas com valor nulo.

| Tabela | Coluna | Motivo |
| --- | --- | --- |
| `partidos` | `id_municipio_tse` | Tem linhas nulas na partição testada. Causa a confirmar. |
| `partidos` | `sigla_uf` | Tem linhas nulas nos anos de 2014, 2018, 2022 e 2026, anos de eleição federal. |
| `resultados_candidato` | `id_municipio_tse` | Eleição geral não tem município: cerca de 8% das linhas. |
| `resultados_candidato` | `sigla_uf` | Tem linhas nulas na partição testada. Causa a confirmar. |
| `vagas` | `id_municipio_tse` | Tem linhas nulas na partição testada. Causa a confirmar. |
| `dicionario` | `cobertura_temporal` | Vazia por construção. Fica no `ignore_values`. |

### Colunas totalmente vazias

Levantamento feito pelo Claude Code de 11/12/2026, a partir do código do pipeline, de consultas em
`basedosdados-dev.br_tse_eleicoes` (todos os anos) e dos CSVs de 2026 do TSE
(`prestacao_de_contas_eleitorais_candidatos_2026.zip` e
`prestacao_de_contas_eleitorais_orgaos_partidarios_2026.zip`). Os CSVs só cobrem
2026. Para os anos anteriores vale a tabela, e a fonte não foi conferida.

#### Vazias na fonte

| Tabela | Coluna | Evidência |
| --- | --- | --- |
| `despesas_candidato` | `esfera_partidaria_fornecedor` | `CD_ESFERA_PART_FORNECEDOR` e `DS_ESFERA_PART_FORNECEDOR` têm 0 de 1.809.975 linhas em 2026. |
| `receitas_candidato` | `descricao_cnae_2_doador_orig` | `DS_CNAE_DOADOR_ORIGINARIO` está vazia em 2026. Na tabela, só 2014 tem dados. |
| `receitas_orgao_partidario` | `descricao_cnae_2_doador_orig` | A mesma coluna do TSE está vazia em 2026. Na tabela, só 2014 tem dados. |

#### Vazias por construção

O pipeline cria estas colunas vazias (`VAZIOS_DESPESA` e `VAZIOS_RECEITA`, em
`constants.py`):

| Tabela | Coluna |
| --- | --- |
| `despesas_candidato` | `esfera_partidaria_fornecedor` |
| `receitas_candidato` | `descricao_cnae_2_doador_orig` |

`VAZIOS_RECEITA` tem outras 12 colunas além da citada: `cnpj_candidato`,
`titulo_eleitoral_candidato`, `situacao_receita`, `cpf_cnpj_doador_orig`,
`nome_doador_orig`, `nome_doador_orig_rf`, `tipo_doador_orig`, `nome_administrador`,
`cpf_administrador`, `numero_recibo_eleitoral`, `numero_documento` e
`entrega_conjunto`. Não há código no repositório para `receitas_comite` nem para
`receitas_orgao_partidario`.

#### Com possível erro de processamento

| Tabela | Coluna | Problema |
| --- | --- | --- |
| `local_secao` | `ibge_cnefe_local` | `pl_lat` e `pl_lon` chegam em graus, minutos e segundos (`14 02 0.5940 S`). O `safe_cast` para `float64` os anula: cerca de 8 mil seções por ano ficam sem coordenada. |
| `local_secao` | `ibge_cnefe_endereco` | O mesmo problema com `ad_lat` e `ad_lon`. Só 1 valor está preenchido na tabela bruta. |
| `despesas_candidato` | `esfera_partidaria_fornecedor` | O build mapeia a coluna para um nome que não existe no CSV e não lê `DS_ESFERA_PART_FORNECEDOR`, que o TSE traz (vazia em 2026). |
| `receitas_candidato` | `cpf_cnpj_doador_orig`, `nome_doador_orig`, `nome_doador_orig_rf`, `tipo_doador_orig` | O TSE as traz em `receitas_candidatos_doador_originario_*` (95% preenchido em 2026), que o pipeline não usa. |
| `receitas_orgao_partidario` | as mesmas quatro colunas | Em 2026 o TSE as traz em arquivo separado (84% preenchido). Na tabela, só 2014 e 2016 têm dados. |

`receitas_orgao_partidario` termina em 2022, e o TSE já publica as receitas de 2026
(24.020 linhas).

#### Vazias sem razão conhecida

| Tabela | Colunas | O que se sabe |
| --- | --- | --- |
| `receitas_comite` | `numero_candidato_doador`, `cnae_2_doador_classe` | Zero em todos os anos (2002 a 2014). |
| `receitas_comite` | `nome_membro`, `cpf_membro` | Dados só em 2008. |
| `receitas_comite` | `id_municipio`, `id_municipio_tse` | Dados só em 2004, 2008 e 2012. |
| `receitas_comite` | `numero_partido`, `situacao_receita` | Dados só de 2004 a 2008. |
| `receitas_orgao_partidario` | `tipo_diretorio`, `sequencial_diretorio`, `tipo_documento`, `cnae_2_doador_subclasse` | Dados só de 2010 a 2016 e zero de 2018 a 2022. O layout de 2026 do TSE não traz essas colunas. |
| `receitas_orgao_partidario` | `numero_recibo_eleitoral` | Só 2016 tem dados. |
| `receitas_orgao_partidario` | `numero_documento` | Dados de 2010 a 2016 e zero de 2018 a 2022. |
| `receitas_orgao_partidario` | `tipo_doador_orig`, `nome_doador_orig`, `nome_doador_orig_rf`, `cpf_cnpj_doador_orig` | Dados só em 2014 e 2016. |

#### Esparsas

- `despesas_candidato`: `cargo_fornecedor`, `sequencial_candidato_fornecedor`,
  `numero_candidato_fornecedor`, `numero_partido_fornecedor`,
  `sigla_partido_fornecedor`, `sigla_uf_fornecedor` e `id_municipio_tse_fornecedor`.
  Só existem quando o fornecedor é candidato ou partido: 0,18% das linhas em 2026
  no CSV do TSE, e a tabela confere.
- `local_secao`: `google_centro_geometrico` e `ibge_povoados`, entre 0,1% e 1% por
  ano, como vêm do Pindograma.

### Pontos a ajustar
- Investigar coluna da seção "Vazias sem razão conhecida" e "Com possível erro de processamento".
- Investigar tabelas sem chave única (causas e alternativas).