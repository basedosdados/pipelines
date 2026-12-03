# br_bd_diretorios_brasil

Diretórios da Base dos Dados para entidades brasileiras. Esta pasta tem os flows de três tabelas do
conjunto: `escola` e os dois diretórios de subsetor do BNDES. As outras não têm flow aqui.

## escola

Sai do Catálogo de Escolas do Inep, servido por um portal OBIEE (Oracle BI). O flow é o antigo, de
uma etapa só, e roda todo dia 5, às 6h27.

- O CSV vem da ação `Extract` do portal, com os cookies anônimos que o primeiro acesso devolve.
  O `Extract` entrega no máximo 100.000 linhas, então o Catálogo é baixado uma UF por vez e as partes
  são juntadas.
- O download usa `curl` por subprocesso: o servidor derruba a conexão TLS aberta pelo Python e
  aceita a do `curl`.
- O Catálogo só traz as escolas que estão no cadastro atual do Inep. Para não sumir com escolas que
  outros conjuntos ainda citam, a limpeza junta o Catálogo com o diretório publicado e com as escolas
  que só aparecem no Censo Escolar, e marca a origem em `situacao_catalogo`.

## subsetor_bndes e subsetor_cnae_agrupado

Os dois agrupamentos setoriais que o BNDES usa nas suas estatísticas:

| Tabela | Chave | Setor | Agrupamento |
|---|---|---|---|
| `subsetor_bndes` | `subsetor_bndes` | `setor_bndes` | pelos códigos CNAE e pelos produtos do BNDES |
| `subsetor_cnae_agrupado` | `subsetor_cnae_agrupado` | `setor_cnae` | pelos códigos CNAE |

### Fonte

O recurso "Mapeamento de BNDES para CNAE" do pacote `desembolsos-mensais` do
[Portal de Dados Abertos do BNDES](https://dadosabertos.bndes.gov.br/dataset/desembolsos-mensais).
O mesmo arquivo aparece nos pacotes `aprovacoes` e `consultas`. Cada linha do mapeamento liga um ou
mais códigos CNAE, com uma regra de produto, a um subsetor e a um setor de cada agrupamento.

O BNDES não publica código para setor nem para subsetor; o rótulo é a chave do diretório.

### Limpeza

A leitura e a padronização do mapeamento ficam em `pipelines/shared/bndes/`, porque o
`br_bndes_desembolsos.mapeamento_bndes_cnae` lê o mesmo arquivo:

- espaços repetidos saem;
- o rótulo fica com a inicial maiúscula e o resto minúsculo, como no `br_bndes_desembolsos.mensal`;
- os acentos que a fonte omite em "elétrico" e "eletrônico" são repostos.

O diretório é o conjunto de pares distintos de subsetor e setor. A limpeza para com erro quando um
subsetor ou setor vem vazio ou quando um subsetor cai em mais de um setor, porque aí o subsetor
deixaria de ser chave.

### Atualização

O mapeamento não tem data de referência. O `check_update` lê o `last_modified` do recurso no CKAN e
compara com a última atualização da tabela na BD (`compare_against="table_update"`). Os dois
diretórios saem do mesmo arquivo, mas cada um tem os seus flows: o `check_update` do `subsetor_bndes`
roda todo dia às 3h40 e o do `subsetor_cnae_agrupado` às 3h45, depois dos 28 do
`br_bndes_estatisticas_operacoes`. A tabela é reescrita inteira a cada carga (`dump_mode="overwrite"`).

O download passa pelo proxy brasileiro (`brasil_proxy_url()`), porque o portal recusa conexões do
cluster, e o arquivo é conferido pelo MD5 que o CKAN publica no campo `hash`.

### Quem usa

As tabelas por subsetor de `br_bndes_estatisticas_operacoes` apontam o subsetor para estes
diretórios e não trazem o setor; quem precisa dele faz o join.
