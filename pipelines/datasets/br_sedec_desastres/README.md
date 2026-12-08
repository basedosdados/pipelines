# Documentação do Conjunto de Dados: br_sedec_desastres (reconhecimentos de desastres do S2ID)

## Sobre o Sistema

O **S2ID (Sistema Integrado de Informações sobre Desastres)** é a base administrativa do
Governo Federal para registro e gestão de desastres. É mantido pela **SEDEC (Secretaria
Nacional de Proteção e Defesa Civil)**, do **MIDR (Ministério da Integração e do
Desenvolvimento Regional)**.

Cada tabela vem de um relatório gerencial da página
`https://s2id.mi.gov.br/paginas/relatorios/`:

| Tabela | Relatório | Conteúdo |
| --- | --- | --- |
| `reconhecimentos_vigentes` | "Reconhecimentos vigentes" | Retratos diários dos reconhecimentos federais de situação de emergência e de estado de calamidade pública em vigor |
| `reconhecimentos_realizados` | "Reconhecimentos realizados" | Portarias de reconhecimento publicadas no DOU desde 2013 |

O conjunto `s2id_sedec` do portal de dados abertos do MDR
(`dadosabertos.mdr.gov.br/dataset/s2id_sedec`) é outro: CSVs anuais de "Danos Informados" de
2013 a 2022, sem os reconhecimentos.

## Estrutura no repositório

| Arquivo | Papel |
| --- | --- |
| `flows.py` | `check_update` e `extract_and_load` de cada tabela |
| `tasks.py` | Tasks sobre as funções do `utils.py`, com os retries |
| `utils.py` | Raspagem, leitura dos exports e gravação das partições, sem Prefect |
| `constants.py` | URLs, XPaths, timeouts e `COLUNAS` (o schema) de cada tabela |
| `run_local_reconhecimentos_vigentes.py` | Etapas da `reconhecimentos_vigentes` na máquina local |
| `run_local_reconhecimentos_realizados.py` | Carga inicial da `reconhecimentos_realizados` |
| `models/br_sedec_desastres/` | Modelos dbt e `schema.yml` |

A planilha de arquitetura não fica no repositório. O schema de cada tabela (ordem, tipos e
`original_name`) está no `COLUNAS` da classe da tabela, no `constants.py`, e toda alteração na
planilha precisa ser repetida lá.

## Deployments

| Tabela | `check_update` | Horário (`America/Sao_Paulo`) |
| --- | --- | --- |
| `reconhecimentos_vigentes` | `br_sedec_desastres_reconhecimentos_vigentes_check_update` | 02:10 (`10 2 * * *`) |
| `reconhecimentos_realizados` | `br_sedec_desastres_reconhecimentos_realizados_check_update` | 02:50 (`50 2 * * *`) |

O `extract_and_load` de cada tabela tem o mesmo nome, com `_extract_and_load` no lugar de
`_check_update`. O merge com o rótulo `deploy-flow` registra e arma os deployments em prod.
Para pausar um `check_update`, desmarcar `is_schedule_active` na linha dele em
`https://backend.basedosdados.org/admin/admin_data_tools/disabledflowschedule/`.

Os quatro deployments têm `memory_limit` de 4Gi e `memory_request` de 1Gi, definidos nos
`job_variables` do `flows.py`. O valor de 4Gi foi requisitado por conta do uso do Chrome no
processo de ingestão dos dados.

## Raspagem

O `/paginas/relatorios/` é uma aplicação **JSF/PrimeFaces**. O export não tem URL de
download: sai de um POST do formulário da página, com sessão e `ViewState`. A raspagem usa o
Chrome headless, pelo Selenium, que cuida do `ViewState`, da sessão e do postback.

### XPaths

Os ids dos componentes são gerados pelo framework e mudam quando a página muda, então os
XPaths de `XPATHS` não usam id fixo. Na `reconhecimentos_vigentes`:

- o painel, o checkbox de tipologias e o botão de export são ancorados pelo texto, sempre
  dentro do painel;
- o select oculto de estado é achado pelas opções que contém (`AC` e `SP`);
- o widget de estado e o item da lista usam o id do select sem o sufixo `_input`, lido da
  página a cada execução pelo `_base_do_estado`.

Os da `reconhecimentos_realizados` seguem o mesmo critério: ancorados no texto e restritos ao
painel. A página tem um botão "Exportar CSV" por relatório, e um seletor fora do painel certo
baixa o relatório errado, sem erro. Os XPaths dependem do HTML da fonte e precisam ser
revalidados quando a página mudar.

### Download

- `--disable-dev-shm-usage` é obrigatório no k8s, porque o `/dev/shm` do pod é pequeno.
- O `_wait_for_download` só aceita um `.csv` que ainda não esteja em `seen`, e só quando
  nenhum arquivo está em andamento. Contam como em andamento o `<nome>.crdownload` e os
  temporários ocultos `.com.google.Chrome.*` e `.org.chromium.*`, que o Chrome grava e depois
  renomeia. Um temporário tomado por pronto some antes de ser renomeado, e o export de verdade
  fica no diretório, onde é confundido com o do export seguinte. O `seen` existe porque os
  exports saem em laço: da segunda volta em diante, já há um arquivo pronto no diretório.
- Cada tentativa da task começa com o diretório de entrada vazio. O retry reaproveita o
  diretório com um `seen` novo, e um CSV que sobrou da tentativa anterior seria devolvido como
  o download novo.

### Pré-checagem da fonte

Antes de abrir o Chrome, o `_checar_fonte` faz um GET na raiz do site e na página dos
relatórios e registra status, tamanho e cabeçalhos. Ele nunca falha. Serve para ler um timeout
do Selenium:

| Pré-checagem | Quem é barrado |
| --- | --- |
| passa, e o Chrome não | o navegador |
| raiz e página dos relatórios com o mesmo erro | o IP de saída |
| só a página dos relatórios falha | o caminho dos relatórios: sessão, `Referer` ou ordem de navegação |

Resposta com menos de 2.000 bytes (`_HTML_MINIMO`) não é o relatório: a página passa de
250 KB, e a página de bloqueio recebida pelo pod tinha 165 bytes. Nesse caso o corpo inteiro
vai para o log, na pré-checagem e logo depois de o Chrome abrir a página.

### Proxy brasileiro e repasse local

O S2ID recusa IP estrangeiro: responde `403` com `Acesso bloqueado por localizacao
geografica`, e o cluster roda em `us-central1`. O download sai pelo Squid em
`southamerica-east1` (`iac#156`), com o endereço em `BRASIL_PROXY_URL`, lido pelos helpers
`brasil_proxy_url()`/`brasil_proxy_dict()`.

O Squid exige Basic Auth, e o Chrome só aceita proxy pelo `--proxy-server`, que não tem campo
para credencial. As formas de passar a credencial ao Chrome, testadas contra um Squid com
Basic Auth:

| Tentativa | Resultado |
| --- | --- |
| credencial na flag (`http://user:senha@host:porta`) | `net::ERR_NO_SUPPORTED_PROXIES`; a flag é rejeitada inteira e não sai pedido |
| flag sem credencial, com túnel TCP no meio (`socat`, `ssh -L`) | 12 × 407: o túnel não insere cabeçalho |
| extensão tratando `onAuthRequired` | 12 × 407: `--load-extension` está desativado desde o Chrome 137, e o pod roda o 153 |
| `selenium-wire` | ignora o proxy e vai direto; além disso, só importa com `setuptools<81`, `blinker==1.7` e `pyopenssl<23.3` |
| repasse local (`_proxy_local`) | 0 × 407, 23 pedidos autenticados, página carregada |

O Chrome aponta para o repasse local, em `127.0.0.1`, que não pede autenticação. O repasse
abre a conexão com o Squid acrescentando o `Proxy-Authorization` e, a partir da primeira
linha, só copia bytes. O `CONNECT` do HTTPS passa inteiro, então o TLS fica entre o Chrome e a
fonte: nem o repasse nem o Squid veem o conteúdo.

## A tabela `reconhecimentos_vigentes`

### Uma série de retratos

O relatório mostra só os reconhecimentos em vigor no momento da consulta: quando um vence, a
linha some da fonte. A tabela guarda um retrato por dia, com a data da extração:

| Aspecto | Valor |
| --- | --- |
| `dump_mode` | `append` |
| partição | `data_extracao` (DATE) |
| chave única | `data_extracao`, `sigla_uf`, `id_municipio`, `id_cobrade`, `data_ocorrencia` |
| volume | cerca de 1.200 linhas por retrato, uns 440 mil por ano |

A série começa em 2026-08-06. Os três primeiros retratos, de 2026-08-06, 2026-09-02 e
2026-09-25, têm intervalos irregulares. Retratos passados não se recuperam: um dia em que o
flow não roda, ou falha antes do upload, fica sem retrato.

A data de referência do `check_update` é a `data_extracao` do retrato, que é a data da
execução, e um segundo run no mesmo dia não grava outro retrato. O retrato é sempre o do dia:
a `reference_date` dos `download_params` não muda o que é baixado.

A fonte não tem frequência de publicação. O reconhecimento federal sai por portaria publicada
no DOU em qualquer dia útil, depois de o município decretar, registrar no S2ID e a SEDEC
analisar. Em 2026-08-05, Minas Gerais passou de 136 para 147 linhas em duas horas. A vigência é
de 180 dias a partir da publicação do decreto, prorrogável. Nas linhas medidas, o intervalo
entre ocorrência e vigência vai de 180 a 326 dias.

### O staging de prod guarda a série

Os retratos ficam no prefixo `staging/br_sedec_desastres/reconhecimentos_vigentes/` do bucket
`basedosdados`, o único com a série inteira. O prefixo de mesmo nome em `basedosdados-dev` não
é cópia dele: tem retratos de teste e não tem todos os de prod.

Por isso a tabela não usa o `table-approve`. No merge de uma PR com esse rótulo,
`.github/workflows/scripts/prefect_run_dbt.py` dispara o `build_and_promote` de cada tabela
cujo `.sql` mudou, sem partições. Nesse caso, o `copy_staging_to_prod` do
`transfer_files_to_prod_flow` espelha o prefixo de staging de `basedosdados-dev` no
`basedosdados`: apaga o que havia em prod, com backup em `basedosdados-backup`, e copia o que
está em dev. Nesta tabela, o
espelhamento apaga os retratos que só existem em prod e publica os de teste. O backup guarda
uma versão só, porque cada espelhamento apaga o backup anterior.

Antes de uma PR com `table-approve` que altere
`models/br_sedec_desastres/br_sedec_desastres__reconhecimentos_vigentes.sql`, o prefixo de dev
precisa ter exatamente os mesmos arquivos que o de prod.

### Os exports por UF

São 27 exports, um por UF, que o `build_reconhecimentos_vigentes` junta numa tabela só. Cada
arquivo é um relatório, não uma tabela simples:

- quatro linhas de preâmbulo (ministério, secretaria, título do relatório e `UF: XX`) antes do
  cabeçalho, que começa com `UF;`;
- toda linha de dados termina com um `;` a mais, o que dá 7 campos contra 6 do cabeçalho. Sem
  tratamento, a leitura falha com `found more fields than defined in 'Schema'`, e por isso o
  `_parse_export` corta esse `;`;
- no fim, uma linha vazia e o rodapé `Total de reconhecimentos vigentes: ;N;`.

O `build_reconhecimentos_vigentes` confere as linhas lidas de cada arquivo com o `N` do
rodapé.

A UF sem nenhum reconhecimento vigente vem num arquivo de 263 bytes, só com o cabeçalho e o
rodapé `Total de reconhecimentos vigentes: ;0;`, como DF e ES em 2026-08-05. Por isso as
validações conferem que os 27 arquivos existem, e não que toda UF tem linha.

O `COBRADE` vem como `NNNNN - Rótulo` (`12300 - Alagamentos`), e o `splitn(" - ", 2)` depende
desse formato. Um valor sem `" - "` deixaria `nome_cobrade` nulo e `id_cobrade` com o texto
inteiro, e `id_cobrade` faz parte da chave.

### O município

A fonte traz o nome do município, sem o código. O staging fica com `nome_municipio`
(`STAGING_SUBSTITUICOES` troca `id_municipio` por `nome_municipio` na ordem das colunas do
parquet), e o `id_municipio` sai de um join no modelo dbt com
`basedosdados.br_bd_diretorios_brasil.municipio`, por `sigla_uf` e nome normalizado.

Os dois lados, `municipio` e `staging_norm`, normalizam o nome com as mesmas operações, nesta
ordem: trocar hífen por espaço, `upper` e
`regexp_replace(normalize(..., nfd), r'[^A-Z0-9 ]', '')`. A última tira acento e apóstrofo de
uma vez, porque depois do `nfd` o acento é um caractere à parte. Se as duas expressões
divergirem, não há erro: o `id_municipio` sai nulo.

As correções de grafia ficam só no `staging_norm`, num `case` aplicado antes da normalização,
cada uma presa à UF (`sigla_uf = ... and nome_municipio = ...`), para não reescrever um
homônimo de outro estado.

O join é `left`: o município que não casar fica com `id_municipio` nulo, e o `not_null` do
`schema.yml` acusa.

### `run_local_reconhecimentos_vigentes.py`

Roda as etapas do flow na máquina local, chamando as mesmas `@task` via `.fn()`, sem o runtime
do Prefect, e grava em `tmp/br_sedec_desastres/`. Sem `BRASIL_PROXY_URL` definida, o download
sai direto, o que exige IP brasileiro.

| Etapa | Onde escreve |
| --- | --- |
| `download`, `clean` (padrão) | só em `tmp/br_sedec_desastres/` |
| `upload` | prefixo de staging em `basedosdados-dev` |
| `dbt` | `dbt run` e `dbt test` em dev |
| `metadata` | backend de **prod**: Poll, Update da fonte, cobertura e Update da tabela |

Nenhuma etapa grava dado em prod. A etapa `metadata` só escreve se a data máxima da tabela de
prod for igual à do retrato local.

## A tabela `reconhecimentos_realizados`

A tabela vem do relatório **"Reconhecimentos realizados"**: as portarias federais de
reconhecimento de situação de emergência e de estado de calamidade pública, com o decreto, a
tipologia COBRADE e a publicação no DOU. Ao contrário da `reconhecimentos_vigentes`, é um
histórico: o relatório aceita qualquer período a partir de 01/01/2013.

### O painel

O painel tem três filtros obrigatórios: período, tipologias e estados. A raspagem marca
"Todas as tipologias de desastres" e "Todas os estados" (grafado assim na fonte), e cada export
cobre o país inteiro, em vez de um arquivo por UF.

Cada consulta aceita no máximo 365 dias. A raspagem pede um semestre por vez, de 01/01 a 30/06
e de 01/07 a 31/12, o que respeita o limite mesmo em ano bissexto. A última janela termina no
dia da execução, porque o calendário não aceita data futura.

Os dois campos de data são somente leitura e abrem um calendário. A raspagem escreve a data
direto no `value` do campo; como o export é um postback do formulário inteiro, o valor vai
junto. O botão "Exportar CSV" deste painel tem o id `btnExportarCsv`.

### O export

O arquivo tem três linhas de preâmbulo (a última traz o período consultado), o cabeçalho
`Nº;UF;Código IBGE;Município;...` e dois rodapés, `Total de municípios reconhecidos` e
`Total de reconhecimentos realizados`. O segundo serve para conferir a contagem de linhas de
cada arquivo.

O export já traz o código IBGE, então o `id_municipio` sai direto dele, sem join por nome.
Ficam fora da tabela o `Nº`, que numera as linhas do relatório, e o nome do município, que está
no diretório.

A coluna `Desastre` traz só o nome da tipologia, em maiúsculas e sem o código COBRADE. O código
sai de `reconhecimentos_realizados.COBRADE`, as 65 tipologias do filtro "Desastre" do próprio
painel, copiadas dos rótulos `código - nome`. Os dois lados são comparados em maiúsculas, sem
acento e só com letras e dígitos, o que absorve erros de grafia da fonte como
`ROMPIMENTO/COLAPSO DEBARRAGENS`. O `nome_cobrade` vem do painel; na
`reconhecimentos_vigentes`, vem do próprio export. Um nome sem código interrompe a limpeza; a correção é acrescentar a
entrada em `COBRADE`.

### Linhas repetidas e ausência de chave única

A fonte repete algumas linhas de forma idêntica. As cópias vêm do próprio relatório: cada
arquivo bate com o próprio rodapé, e as janelas de consulta não se sobrepõem. A tabela mantém
as cópias para bater com a fonte, e por isso o `schema.yml` não tem teste de chave única.

Cópias idênticas na carga inicial, de 2013 a 2025:

| ano | linhas | cópias idênticas |
| --- | --- | --- |
| 2013 | 684 | 1 |
| 2014 | 1.189 | 1 |
| 2017 | 2.898 | 1 |
| 2018 | 2.289 | 3 |
| 2019 | 2.470 | 295 |
| 2020 | 10.342 | 876 |
| 2021 | 8.552 | 331 |
| 2022 | 3.644 | 10 |
| 2023 | 3.195 | 38 |
| 2024 | 3.434 | 3 |
| **total (2013–2025)** | **44.853** | **1.559** |

Os anos fora da tabela (2015, 2016 e 2025) não têm cópias.

Fora as cópias, a combinação `ano`, `id_municipio`, `id_cobrade`, `numero_portaria`,
`numero_decreto` e `data_dou` identifica um reconhecimento, com uma exceção: duas linhas
distintas de 2023 têm a mesma combinação. A `data_dou` entra porque o `numero_decreto` e o
`numero_portaria` podem vir nulos, como nas linhas conferidas de 2013, e aí um município
reconhecido duas vezes no mesmo ano pela mesma tipologia só se distingue pela publicação. Sem
ela, 262 linhas distintas colidiam: 49 em 2013, 210 em 2014, 2 em 2015 e 1 em 2023.

### Partição, carga e atualização

A partição é `ano`, o ano da janela de consulta. O relatório filtra o período pela data de
publicação da portaria no Diário Oficial da União, então `ano` é sempre o ano da `data_dou`; a
`data_portaria` pode cair no ano anterior. Cada ano vai para `ano=<ano>/data.parquet`.
Recarregar um ano sobrescreve esse arquivo no staging sem duplicar linhas: o `dump_mode` é
`"append"`, mas o nome do arquivo é o mesmo.

**Carga inicial.** O `run_local_reconhecimentos_realizados.py` baixa de 2013 a 2025, um ano
por vez, e pula os anos que já têm partição em
`tmp/br_sedec_desastres/reconhecimentos_realizados/`. Com `--upload`, sobe tudo para o staging
de `basedosdados-dev` ao final.

**Atualização.** O `check_update` baixa o ano corrente e compara a maior `data_dou` com o fim
da cobertura. Em janeiro, baixa também o ano anterior, para não perder as portarias publicadas
nos últimos dias de dezembro. O `extract_and_load` baixa os mesmos anos de novo.

**Backfill.** Disparar o deployment
`extract_and_load: br_sedec_desastres__reconhecimentos_realizados/br_sedec_desastres_reconhecimentos_realizados_extract_and_load`
com os anos nos parâmetros (no pool de dev, o nome do deployment leva o prefixo `dev-`):

```json
{"download_params": {"years": [2019, 2020]}}
```

Sem `years`, o run carrega os mesmos anos do run diário.

## BD Pro

As duas tabelas são livres, com uma Coverage só (`is_closed=False`) e nenhuma row access
policy. A `reconhecimentos_vigentes` é diária, mas fica fora da janela BD Pro: numa série de
retratos, a janela deixaria o estado atual dos reconhecimentos só para assinantes e liberaria
apenas os retratos com mais de seis meses.

## Referências

- Relatórios gerenciais do S2ID: <https://s2id.mi.gov.br/paginas/relatorios/>
- Issue de criação do conjunto: [#1747](https://github.com/basedosdados/pipelines/issues/1747)
