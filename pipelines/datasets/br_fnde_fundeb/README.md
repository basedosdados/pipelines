# Documentação do Conjunto de Dados: Indicadores do SIOPE (FNDE)

Indicadores legais e educacionais calculados pelo FNDE a partir das declarações
bimestrais de estados, Distrito Federal e municípios no SIOPE — Sistema de
Informações sobre Orçamentos Públicos em Educação. Cobrem a aplicação mínima em
MDE, os percentuais do FUNDEB, o investimento por aluno e o resultado do
exercício do ente.

---

## Sobre a fonte

Os dados são publicados na Plataforma Antonieta de Barros, em dois produtos:

| Produto | Conteúdo | Arquivo |
|---|---|---|
| 53 | 2021 a 2025 | `Indicadores_SIOPE_ate_2025.txt.gz` |
| 54 | exercício corrente | `Indicadores_SIOPE.txt.gz` |

Páginas: [produto 53](https://www.fnde.gov.br/plataforma-antonieta-de-barros/dados/produtos-de-dados/visualizar/53)
e [produto 54](https://www.fnde.gov.br/plataforma-antonieta-de-barros/dados/produtos-de-dados/visualizar/54).

O portal é uma SPA — a página não carrega link de download. O arquivo sai da API:

```text
GET https://www.fnde.gov.br/plataforma-antonieta-de-barros-api/products/data-products/{id}/artifact
```

O metadado do produto vem em `/products/data-products/{id}`, e o metadado do
arquivo em:

```text
GET https://www.fnde.gov.br/plataforma-antonieta-de-barros-api/products/data-products/{id}/artifact-metadata

{"size":2647140,"name":"Indicadores_SIOPE.txt.gz",
 "lastUpdated":"2026-08-17T16:14:16Z","path":"exports/SIOPE/"}
```

O `lastUpdated` é a gravação do arquivo, e é o que a página do produto exibe em
"Arquivo atualizado em" — convertida para o horário de Brasília. É o campo que o
poll consulta.

Três restrições da API que condicionam o download e o poll:

- **`HEAD` responde 405** no endpoint do artefato, e a resposta do `GET` não traz
  `Last-Modified` nem `Content-Length`.
- **`Range` é ignorado.** Download interrompido recomeça do zero.
- **Nenhuma das duas datas do registro do produto acompanha o arquivo.** O
  `updatedAt` do produto marca a edição do cadastro — mudou em 26/08/2026 porque
  a descrição foi reescrita — e o `artifact.updatedAt` marcava 28/04/2026
  enquanto o arquivo já era de 17/08/2026. Um poll que leia qualquer uma das
  duas erra em uma das direções.

O `DT_ATUALIZACAO` de dentro do arquivo também não indica atualização: registra
a extração do SIOPE, não a gravação do arquivo, e as duas divergem — na
regravação de 17/08/2026 as linhas continuaram carimbadas 07/07/2026.

O produto 54 comprimido tem cerca de 2,6 MB e baixa em segundos; o 53 tem 51 MB
comprimidos e mais de 1 GB expandido. O 53 deve ser mantido comprimido e
descomprimido em stream na limpeza.

## O produto 54 traz só o exercício corrente

Apesar de a descrição do produto 54 anunciar um intervalo, ele publica apenas o
exercício corrente: um download feito enquanto 2025 corria trouxe 2025 e não
2026; hoje o mesmo endpoint traz 2026 e não 2025. O ano que fecha migra para o
produto 53, que na regravação de 17/08/2026 passou a ir de 2021 a 2025.

Os anos anteriores da série vieram do 53 e de uma cópia do 54 baixada quando
2025 era o exercício corrente, ambos carregados à mão. O flow lê apenas o
produto do exercício corrente.

## Estrutura do arquivo

Texto separado por `;`, UTF-8, 14 colunas declaradas no cabeçalho:

```text
TIPO;NUM_ANO;NUM_PERI;COD_UF;SIG_UF;COD_MUNI;NOM_MUNI;COD_INDI;COD_EXIB;NOM_INDI;COD_GRUP;NOM_GRUP_INDI;VAL_INDI;DT_ATUALIZACAO
```

O cabeçalho é idêntico nos dois produtos, e as particularidades abaixo valem
para os dois — uma função de limpeza serve para ambos.

### Linha estadual tem 12 campos, não 14

Em linha `TIPO=Estadual` os campos `COD_MUNI` e `NOM_MUNI` são **omitidos**, não
enviados vazios. O leitor tem que tratar o número de campos, não confiar no
cabeçalho: com 12 campos, o que vem depois de `SIG_UF` é `COD_INDI`.

```text
Estadual;2024;6;52;GO;42;1.2;Percentual de aplicação…;3;Indicadores…;70.69;2026-07-07 11:20:48.93005
Municipal;2024;6;52;GO;520870.000…;Goiânia;42;3.5;Percentual das despesas…;3;Indicadores…;…
```

### `COD_MUNI` tem 6 dígitos e vem como float

`520870.000000000000000000` para Goiânia, cujo código IBGE é `5208707`. Falta o
dígito verificador. Os 6 dígitos são exatamente o prefixo do código de 7, então
o `id_municipio` sai de join contra `br_bd_diretorios_brasil.municipio` — não de
cálculo do dígito.

### `COD_GRUP` e `NOM_GRUP_INDI` não carregam informação

`COD_GRUP` é `3` e `NOM_GRUP_INDI` é `Indicadores de Dispêndio com Pessoal` em
todas as linhas, inclusive nas de "Superávit/Déficit do ente federado" e "Valor
exigido de aplicação de impostos em MDE".

O agrupamento temático real está no prefixo do `COD_EXIB`: grupo 1 são as
aplicações mínimas legais, 2 despesas por etapa de ensino, 3 pessoal, 4
investimento por aluno, 5 IDEB, 6 receitas, 7 resultado do exercício, 8 valores
de MDE.

### `DT_ATUALIZACAO` é metadado do arquivo

Valor único por arquivo — a data em que o FNDE gerou a exportação, não a data do
registro.

## Grão e chave

Uma linha por ente, bimestre e indicador. `NUM_PERI` vai de 1 a 6 (bimestres).

A chave `TIPO + NUM_ANO + NUM_PERI + COD_UF + COD_MUNI + COD_INDI` é única em
toda a série, sem duplicata. O `dbt_utils.unique_combination_of_columns` de cada
modelo é o que verifica isso a cada carga.

Cobertura geográfica: 27 UFs e os municípios que declararam. O Distrito Federal
aparece somente como `Estadual`.

O exercício corrente é alvo móvel: o bimestre em coleta tem uma fração das linhas
de um bimestre fechado. Bimestre revisado reescreve linha já publicada.

## O catálogo de indicadores

São 70 códigos distintos e 99 pares esfera/indicador — 48 no Estadual, 51 no
Municipal.

### `COD_INDI` não identifica o indicador sozinho

27 códigos existem nas duas esferas, e **nos 27 o indicador é diferente**.
Nenhum código designa o mesmo indicador nas duas.

| `COD_INDI` | Estadual | Municipal |
|---|---|---|
| 42 | aplicação do FUNDEB na remuneração dos profissionais (1.2) | despesas com professores sobre a despesa com MDE (3.5) |
| 44 | receitas do FUNDEB não aplicadas (1.4) | investimento por aluno da educação infantil (4.1) |
| 65 | investimento por aluno da educação infantil (4.1) | IDEB séries iniciais (5.1) |
| 69 | investimento por aluno da EJA (4.5) | superávit/déficit do ente (7.1) |
| 94 | recursos do FUNDEB não utilizados (7.3) | valor aplicado em MDE (8.2) |

Dentro de uma esfera, `COD_INDI` e `COD_EXIB` são biunívocos em todos os anos —
nenhum código de exibição serve dois `COD_INDI` e vice-versa. A correspondência
não é monótona (`COD_INDI` 5 é o item 1.5; 40 é o 1.1).

### Os nomes mudam de ano para ano

Nove dos 99 pares esfera/indicador têm mais de um nome na série; os outros 90
mantêm o mesmo texto em todos os anos. As mudanças são de redação — citação da
Portaria Conjunta MGI/MF/CGU 33/2023, espaçamento, referência cruzada a outro
indicador — e nenhuma altera o que é medido.

**2022 é o ano divergente em todos os oito casos que mudam entre anos.** Em
quatro deles (Estadual 5, 40 e 42, e Municipal 24) o texto de 2022 é isolado: o
de 2021 volta idêntico em 2023 e segue até 2026. Nos outros quatro (Estadual 93,
Municipal 67, 89 e 90) há três textos — 2021, 2022, e 2023 em diante.

Um nome que vale, some e volta não é um intervalo contínuo, e a notação de
cobertura temporal da BD não expressa hiato.

### O Estadual 43 tem dois nomes dentro de 2024

Único caso de nome ambíguo no mesmo ano. O bimestre 1 de 2024 diz "máximo de
30%" e os bimestres 2 a 6 dizem "máximo de 40%", que é também o texto de 2021 a
2023 e de 2026. O limite legal não mudou nesse intervalo, então
o bimestre 1 registra um texto que a fonte corrigiu na exportação seguinte.

O `dicionario` da BD data seus valores por ano, então o bimestre isolado não é
representável: as duas linhas coexistem, ambas cobrindo 2024. A alternativa
seria descartar o texto do bimestre 1, que existe no dado publicado.

Por isso o nome vive no `dicionario`, cuja coluna `cobertura_temporal` data cada
valor, e não numa coluna da tabela de fato.

### O `dicionario` é fixo

As 116 linhas estão em `constants.DICTIONARY_ROWS` e são mantidas à mão, como em
`us_bls_qcew`, `us_fec_campaign_finance` e `br_sfb_sicar`. A tabela não é
particionada, então derivá-la de um produto só apagaria as linhas do outro.

A notação com ponta em branco significa "até onde a tabela vai", então `(1)` e
`2023(1)` seguem válidas quando um ano novo entra. A lista muda quando a fonte
reescreve um nome ou cria um indicador; nesse caso a limpeza registra um WARNING
com o par indicador/nome que não consta dela.

### O que 2026 acrescenta

Três indicadores novos, nenhum de 2024 desapareceu:

| Indicador | Unidade | Estadual | Municipal |
|---|---|---|---|
| 1.9, "Percentual de aplicação FUNDEB vinculadas à Fomento ETI (mínimo de 4%)", art. 212-A, XV da CF | percentual | 99 | 95 |
| 2.15, "Investimento do FUNDEB em ações de educação para pessoas privadas de liberdade" | reais | 100 | 96 |
| 2.16, "Percentual dos recursos do FUNDEB aplicados em ações de educação para pessoas privadas de liberdade" | percentual | 101 | 97 |

O 2.15 e o 2.16 entraram no produto 54 entre 26/10 e 02/11/2026 (o `extract_and_load` passou a
falhar com `KeyError` em `INDICATOR_UNITS` a partir de 02/11). Na extração de 07/12/2026 eles
têm 1 linha cada no Estadual (PB) e 128 linhas cada no Municipal.

## Tabelas

Duas tabelas de fato, uma por esfera, mais o dicionário. Os modelos e os testes
estão em `models/br_fnde_fundeb/`.

**`indicador_estadual`**

```text
ano, bimestre, sigla_uf, id_indicador, codigo_indicador,
valor_percentual, valor_real
```

**`indicador_municipal`**

```text
ano, bimestre, sigla_uf, id_municipio, id_indicador, codigo_indicador,
valor_percentual, valor_real
```

Mapeamento das colunas:

| coluna | origem | derivação |
|---|---|---|
| `ano` | `NUM_ANO` | direto, partição |
| `bimestre` | `NUM_PERI` | direto, 1–6 |
| `sigla_uf` | `SIG_UF` | direto |
| `id_municipio` | `COD_MUNI` | 6 → 7 dígitos, join no diretório |
| `id_indicador` | `COD_INDI` | float → inteiro → string |
| `codigo_indicador` | `COD_EXIB` | direto |
| `valor_percentual` | `VAL_INDI` | quando o indicador é percentual |
| `valor_real` | `VAL_INDI` | quando o indicador é em reais |

Sete colunas da origem não sobem: `TIPO` (virou a tabela), `COD_UF` (redundante
com `sigla_uf`), `NOM_MUNI` (mora no diretório), `NOM_INDI` (vai para o
`dicionario`), `COD_GRUP` e `NOM_GRUP_INDI` (constantes), `DT_ATUALIZACAO`
(metadado do arquivo).

---

## Decisões

### 1. Duas tabelas, uma por esfera

O `COD_INDI` significa indicadores diferentes em cada esfera nos 27 códigos que
aparecem nas duas. Com uma tabela só, a chave do indicador passaria a ser o par
`(esfera, id_indicador)`, e o `dicionario` da BD não tem chave composta — o
schema é `id_tabela, nome_coluna, chave, cobertura_temporal, valor`, com `chave`
única. Separando por esfera, o `id_tabela` do dicionário resolve: o código 42
ganha uma linha em `indicador_estadual` e outra em `indicador_municipal`.

A tabela estadual também não carrega `id_municipio`, que seria nulo em todas as
suas linhas.

Consultas que abrangem as duas esferas exigem `union` das duas tabelas.

### 2. `valor_percentual` e `valor_real`, não uma coluna `valor`

A unidade varia por indicador — percentual em 57 dos 95 pares esfera/indicador e
reais em 36. Uma coluna `valor` única não teria `measurement_unit`, que a BD
exige em coluna numérica.

Fora as duas linhas do grupo 5, tratadas na decisão 3, cada linha preenche
exatamente uma das duas colunas — então nenhuma das duas chega perto de ser
integralmente não-nula. Por isso as duas entram em `ignore_values` no
`not_null_proportion_multiple_columns`, que exige 95% nas demais colunas.

### 3. Não existe coluna `valor_indice`

Os indicadores do grupo 5 (IDEB séries iniciais e finais) são a terceira
unidade, mas somam **duas linhas** no conjunto inteiro — Rio Branco, 2023,
bimestre 1, valor zero nas duas. Não há linha de IDEB em 2025 nem em 2026.

Uma coluna dedicada seria duas células não-nulas na série inteira. Essas duas
linhas sobem com `valor_percentual` e `valor_real` nulos, e o grupo 5 fica
registrado no `dicionario`.

### 4. O `id_municipio` sai de join, não de cálculo

O dígito verificador do código IBGE é calculável, mas a resolução contra
`br_bd_diretorios_brasil.municipio` acontece no dbt — padrão do repo — e o teste
`relationships` acende se algum código não casar.

O diretório tem a coluna `id_municipio_6`, então o join é por igualdade e não
por prefixo:

```sql
left join `basedosdados.br_bd_diretorios_brasil.municipio` as bd
    on t.id_municipio = bd.id_municipio_6
```

A staging carrega os 6 dígitos crus; o `id_municipio` de 7 dígitos nasce no
modelo. Todo código publicado casou com o diretório, e o teste `relationships`
acende se algum deixar de casar.

### 5. `id_indicador` e `codigo_indicador` convivem

São biunívocos dentro de cada tabela, logo redundantes. O `COD_INDI` é a chave
da fonte e o que o `dicionario` indexa; o `COD_EXIB` é o número usado para
identificar o indicador nos relatórios do FNDE.

---

## Carga e atualização

A série é carregada por dois caminhos — a máquina local e o worker —, com
partições disjuntas:

| | fonte | quem escreve |
|---|---|---|
| 2021–2024 | produto 53 | máquina local, chamando as tasks por `.fn()` |
| 2025 | cópia do produto 54 de quando 2025 era o exercício corrente | máquina local, idem |
| exercício corrente | produto 54 | worker, flow agendado |

O upload local escreve em `basedosdados-dev`; prod é materializado no merge pela
action `table-approve`. O prefixo de staging de dev **é** o histórico da série —
apagá-lo apaga o dado em prod no merge seguinte.

**Os dois caminhos compartilham o prefixo de staging, e a convivência depende de
`dump_mode="append"`.** O `if_exists="replace"` do upload age por blob, e o
`write_partitioned` grava sempre um `ano=<ano>/data.parquet` por partição: subir
o exercício corrente substitui a partição daquele ano e preserva as de 2021 a
2024. Bimestre revisado sobrescreve a partição em vez de duplicar linha.

`dump_mode="overwrite"` recria a tabela de staging e removeria o histórico.

O `dicionario` não entra no flow. As 112 linhas são fixas e mudam quando a fonte
reescreve o nome de um indicador, caso em que a limpeza registra um WARNING.

### Os módulos

| arquivo | o que faz |
|---|---|
| `constants.py` | identificadores, endpoints, mapas de índice e de unidade, e as 112 linhas do `dicionario` |
| `utils.py` | consulta de metadados, download e limpeza, sem Prefect: `source_update_date`, `download_product`, `clean_all` e o que elas usam |
| `tasks.py` | as `@task` que envolvem as funções do `utils.py` |
| `flows.py` | o flow do exercício corrente, agendado nos dias 5, 12, 19 e 26 |

## Anomalias da fonte

Entram documentadas; não há como corrigir sem inventar dado.

### Percentual acima de 100

Vários indicadores percentuais passam de 100 legitimamente — aplicação acima do
mínimo exigido. Dois casos, os dois no Municipal, não são percentuais numa
fração isolada das suas linhas: o 2.8, despesas em educação sobre todas as
áreas, e o 6.3, receitas de transferências constitucionais, que nessas linhas
chegam à casa dos bilhões.

Nas demais linhas os dois se comportam como percentual. É valor em reais
vazando para um campo percentual.

### Percentual negativo

Parte das linhas municipais tem `valor_percentual` negativo, chegando a milhares
de pontos abaixo de zero. São quase todas do grupo 1, as aplicações mínimas
legais: o 1.3, aplicação do FUNDEB em MDE que não remuneração; o 1.1, aplicação
em MDE; e o 1.4, receitas do FUNDEB não aplicadas.

O valor vem negativo da fonte, não do parsing. A ocorrência cai a quase zero no
bimestre 6, o que aponta para declaração em aberto que é corrigida até o
fechamento do exercício.

### Indicadores integralmente zerados

Sete pares esfera/indicador têm zero em todas as linhas. Os dois maiores:

- Municipal 2.3, percentual do FUNDEB aplicado no ensino médio — município não
  mantém ensino médio;
- Municipal 4.13, investimento por aluno sobre o PIB per capita.

Os outros cinco: Estadual 4.13, Estadual 1.7, Estadual 1.6, e os dois do IDEB.
