# Fiscalização Ambiental (Ibama)

Pipeline que mantém atualizadas as tabelas `auto_infracao` e `area_embargada` do
conjunto `br_ibama_fiscalizacao`: autos de infração e termos de embargo lavrados pelo
Ibama, desde 1977 e 1987.

## Fonte

O [portal de dados abertos do Ibama](https://dadosabertos.ibama.gov.br) publica os
arquivos num blob do Azure (`stibamadadosabertosprd`). Todos trazem o histórico
completo e são regerados toda madrugada.

| Tabela | Arquivos |
|---|---|
| `auto_infracao` | `auto_infracao_csv.zip` (um CSV por ano) e `multas_ambientais_distribuidas_por_bens_tutelados_csv.zip` (SICAFI, fonte de `situacao_debito` e `moeda`) |
| `area_embargada` | `termo_de_embargo.csv` |

Particularidades:

- o registro do termo de embargo no CKAN aponta para `TERMOS/TERMO_EMBARGO/`, que dá
  404; o caminho que funciona é `TERMOS_DE_EMBARGO/TERMO_EMBARGO/`;
- o arquivo de multas é o último a ser regerado, por volta de 06h10.

### Dois sistemas: Sicafi e AIe

O Ibama registra os documentos em dois sistemas (dicionários nas páginas do
[auto de infração](https://dadosabertos.ibama.gov.br/dataset/fiscalizacao-auto-de-infracao)
e do [termo de embargo](https://dadosabertos.ibama.gov.br/dataset/fiscalizacao-termo-de-embargo)):

- **Sicafi**, o sistema antigo. A chave é o `SEQ_*` da fonte, que vira `id_auto` e
  `id_embargo`;
- **AIe** (Auto de Infração Eletrônico), que emite os documentos desde 08/10/2019, com
  número alfanumérico e sem série. Enquanto o documento não entra no Sicafi, fica sem
  `id_auto`/`id_embargo` (7.438 autos e 3.295 embargos na extração de 26/11/2026).

Por isso a chave única das tabelas é o par id + número (ver "Testes").

## Como ler as tabelas

- **A tabela é uma fotografia.** O Ibama publica a série inteira a cada extração e a
  carga substitui a tabela: ela mostra o estado na data de `data_extracao`, e o estado
  anterior não fica guardado. Um auto pode mudar de situação na carga seguinte, e um
  registro do AIe ganha `id_auto` quando entra no Sicafi.
- **Documentos com mais de uma linha.** Na extração de 26/11/2026:
  - 223 autos e 92 embargos do AIe têm dois registros no Sicafi, com ids diferentes, em
    geral com a mesma data, valor e UF, às vezes um deles cancelado ou excluído. Ex.:
    `0DN8V45R` tem `id_auto` 2068187 ("Lavrado") e 2134167 ("Cancelado");
  - 5 autos aparecem ao mesmo tempo no Sicafi e no AIe (`GZSPGKD1`, `X1HD4G5I`,
    `V8CBS3KJ`, `NSA1EUW6`, `IHLQP9H6`), o que pode ser um estado passageiro da migração.

  Para contar autos ou somar `valor_multa`, filtrar pela situação ou contar números
  distintos; somar todas as linhas conta esses documentos duas vezes.
- **Documentos cancelados, excluídos ou substituídos ficam na tabela.** Para ficar só
  com os válidos, filtrar `indicador_cancelado = 'N'`, preenchido em todas as linhas das
  duas tabelas. As colunas de situação dizem o motivo:
  - `situacao_auto` e `situacao_embargo`: situação no Sicafi (Lavrado, Cancelado,
    Excluído, Substituído por outro). Vazias nos documentos do AIe que ainda não entraram
    no Sicafi;
  - `situacao_auto_aie` e `situacao_embargo_aie`: situação no AIe (Impresso, Excluído e,
    nos embargos, Em execução). Preenchidas só nos documentos que passaram pelo AIe.

  Na extração de 26/11/2026, 26.215 autos e 6.395 embargos têm `indicador_cancelado =
  'S'`. A fonte traz algumas combinações contraditórias, que ficam como publicadas: 421
  autos e 2 embargos "Lavrado" com `S`; 29 autos "Lavrado" no Sicafi e "Excluído" no AIe
  com `N`; 6 autos do AIe "Excluído" com `N`.

### Nulos

Preenchimento das colunas incompletas na extração de 26/11/2026:

| Tabela | Coluna | Preenchimento | Motivo |
|---|---|---|---|
| `auto_infracao` | `situacao_auto_aie` | 13,0% | só nos autos que passaram pelo AIe |
| `auto_infracao` | `gravidade` | 6,1% | quase vazia antes de 2010; 37% nos autos do AIe |
| `auto_infracao` | `latitude`, `longitude`, `indicador_coordenada_valida` | ~42% | 1% antes de 2000, 13% nos anos 2000, 96% depois de 2010 |
| `auto_infracao` | `tipo_infracao` | 60,4% | 14% antes de 2000, 49% nos anos 2000, completa depois de 2010 |
| `auto_infracao` | `serie_auto_infracao` | 86,7% | o AIe não tem série |
| `auto_infracao` | `situacao_debito`, `moeda` | 97,0% | auto sem registro no arquivo de multas |
| `auto_infracao` | `tipo_pessoa_infrator`, `cpf_cnpj_infrator` | 95,4% | a fonte não traz o documento do autuado |
| `auto_infracao` | `id_auto`, `situacao_auto` | 99,0% | auto do AIe que ainda não entrou no Sicafi |
| `area_embargada` | `situacao_embargo_aie` | 25,8% | só nos embargos que passaram pelo AIe |
| `area_embargada` | `nome_imovel` | 14,3% | preenchida sobretudo nos anos 2000; 1% no AIe |
| `area_embargada` | `indicador_desembargado`, `data_desembargo` | 16,9% | só existem para embargo desembargado (`S`) |
| `area_embargada` | `tipo_area` | 38,7% | 4% nos anos 2000, 88% no AIe |
| `area_embargada` | `geometria` | 51,4% | 33% nos anos 2000, 72% no AIe |
| `area_embargada` | `area_ha` | 62,1% | 50% nos anos 2000, 73% no AIe |
| `area_embargada` | `serie_tad` | 72,4% | o AIe não tem série |
| `area_embargada` | `id_auto`, `numero_auto_infracao` | 82,4%, 85,7% | embargo sem auto de infração associado na fonte |
| `area_embargada` | `latitude`, `longitude`, `indicador_coordenada_valida` | ~86% | a fonte não traz a coordenada |
| `area_embargada` | `tipo_pessoa_embargado`, `cpf_cnpj_embargado` | 91,1% | a fonte não traz o documento do embargado |
| `area_embargada` | `id_embargo`, `situacao_embargo`, `data_ultima_alteracao` | 97,2% | embargo do AIe que ainda não entrou no Sicafi |

### Valores da fonte que viram nulo

Contagens na extração de 26/11/2026:

- `id_municipio` `9999999` ("Município provisório") e `1400000` ("Roraima"), que não
  identificam município (`MUNICIPIO_SENTINELA` em `utils.py`): 182 autos (170 e 12) e 9
  embargos. Códigos que não têm 7 dígitos também viram nulo: 36 autos e 2 embargos;
- `data_auto` e `data_embargo` posteriores a `data_extracao` viram nulo no dbt, porque
  uma data no futuro desmontaria a janela de 6 meses do BD Pro, calculada pela maior data.
  Hoje são 4 embargos (2063-06-20, 2080, 2090 e 2925-09-25) e nenhum auto;
- `ano` é calculado da data no dbt e fica nulo quando a data é nula ou foi anulada (os 4
  embargos acima).

Ficam como a fonte publica, sem anular:

- `data_ultima_alteracao` posterior à extração em 27 autos (de 2028-04-08 a 2081-06-23);
- `data_embargo` 1667-05-31 em 1 embargo (`ano` = 1667);
- `data_desembargo` 0026-03-11 em 1 embargo.

### Os 11 `id_municipio` fora do diretório

O `custom_relationships` de `id_municipio` ignora 11 códigos que a fonte publica e que
não existem no IBGE. A maioria é o código de um município real com algum dígito trocado:

| Código na fonte | Município na fonte | Código IBGE do município |
|---|---|---|
| `1400505` | São Luiz do Anauá (RR) | `1400605` (São Luiz) |
| `2104551` | Governador Edson Lobão (MA) | `2104552` |
| `2401450` | Baraúna (RN) | `2401453` |
| `2503055` | Cacimbas (PB) | `2503555` |
| `2614887` | Tamandaré (PE) | `2614857` |
| `3172203` | Justinópolis (MG) | distrito de Ribeirão das Neves (`3154606`), não é município |
| `4219854` | Passos de Torres (SC) | `4212254` (Passo de Torres) |
| `4311753` | Manoel Viana (RS) | `4311759` |
| `4314530` | Pinto Bandeira (RS) | `4314548` |
| `5205505` | Colinas de Goiás (GO) | sem correspondente certo |
| `5217906` | Ponte Alta do Norte (GO) | Ponte Alta do Norte é de SC (`4213351`) |

Os códigos ficam como a fonte publica.

As dúvidas sobre a chave, os documentos com mais de uma linha e as datas impossíveis
foram enviadas ao Ibama via LAI (#2425).

## Como a pipeline funciona

```text
check_update  ──▶  extract_and_load  ──▶  build_and_promote
(quarta, 7h)       (histórico inteiro)     (dbt e publicação)
```

- **`check_update`**: faz HEAD nos arquivos da tabela e compara o maior
  `Last-Modified` com a última atualização da tabela (`compare_against="table_update"`).
  Se for mais novo, dispara o próximo estágio. Como o Ibama regera os arquivos todo
  dia, a carga roda toda quarta: mesmo sem ato novo, campos como `situacao_debito`
  mudam sem alterar a data do ato (21.754 autos entre as extrações de 23/09 e 26/11).
  Se o Ibama parar de regerar, o `check_update` registra que não há novidade.
- **`extract_and_load`**: baixa só os arquivos da tabela, trata (`utils.py`) e grava
  um `data.parquet`, todas as colunas STRING, com `dump_mode="overwrite"`. Nenhuma
  linha é descartada: `check_rows_written` compara as linhas lidas da fonte com as
  gravadas e falha se forem diferentes.
- **`build_and_promote`**: estágio comum a todos os conjuntos
  (`pipelines/utils/build_and_promote/flows.py`). Roda o dbt e publica em produção.

Horários: `auto_infracao` às 7h29 e `area_embargada` às 7h41 de quarta.

## Cobertura e BD Pro

As duas tabelas são `part_bdpro`: os últimos 6 meses ficam no BD Pro. O tier vem do
backend (`coverage_entity = date` em `data_auto` e `data_embargo`, mais as coverages
free e pro); a materialização recalcula a janela e as Row Access Policies a cada run.

## Testes

- Chave única: `[id_auto, numero_auto_infracao]` e `[id_embargo, numero_tad]`. Fora do
  padrão, `id_auto` e `id_embargo` ficam sem `not_null`, porque vêm nulos da fonte nos
  documentos do AIe que ainda não entraram no Sicafi: 7.438 autos (1,04%) e 3.295 embargos
  (2,81%) na extração de 26/11/2026, sem nenhum par repetido. O `not_null` fica em
  `numero_auto_infracao` e `numero_tad`, sempre preenchidos, e garante que o par nunca
  fica todo nulo. O teste não acusa os documentos com mais de uma linha (ver "Como ler
  as tabelas"), porque os ids são diferentes.
- `ano` fica sem `not_null`, porque é nulo quando a data é nula ou foi anulada.
- Colunas centrais: `data_auto` (100% preenchida) tem `not_null`. `valor_multa` (98,43%)
  e `data_embargo` (99,997%) vêm com nulos da fonte e ficam sem `not_null`.
- `not_null_proportion_multiple_columns` só confere se alguma coluna chegou inteira
  vazia: `at_least: 0.05` em `auto_infracao` (a menos preenchida, `gravidade`, tem 6,07%)
  e `0.10` em `area_embargada` (`nome_imovel`, 14,28%), com as colunas que têm `not_null`
  no `ignore_values`.
- `area_embargada.id_auto` → `auto_infracao.id_auto` aceita até 0,5% de órfãos
  (`proportion_allowed_failures: 0.005`): embargos que citam um auto ausente do arquivo
  de autos. Medido em 02/12/2026: 61 de 96.925 embargos com `id_auto` (0,063%). Na
  carga de 26/11 eram 60 de 96.492 (0,062%); com ~47 embargos novos por semana, o pior
  caso estimado fica em torno de 0,11%.
- `dicionario` não tem `not_null_proportion_multiple_columns`: `id_tabela`,
  `nome_coluna`, `chave` e `valor` têm `not_null`, e `cobertura_temporal` é sempre nula,
  porque os rótulos valem para toda a série.

## Dicionário

`dicionario` é derivado no dbt das duas tabelas, com rótulos fixos, e fica fora da
pipeline. Um código novo na fonte faz falhar o teste `custom_dictionary_coverage` da
tabela de fatos.

## Arquitetura

A arquitetura das tabelas fica no Drive, em
[`br_ibama_fiscalizacao/extra/architecture/`](https://drive.google.com/drive/folders/1muSpB9kfsY_2YvH9Uhnk99iLqXHWxDdi)
(uma planilha por tabela); os metadados ficam no backend. Para recarregar o histórico,
basta disparar o `check_update`: cada execução já sobe a fonte inteira.
