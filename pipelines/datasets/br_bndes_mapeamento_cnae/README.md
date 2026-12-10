# br_bndes_mapeamento_cnae

Correspondência entre os códigos da CNAE 2.2 do IBGE e as classificações setoriais que o BNDES usa nas suas estatísticas, publicada no Portal de Dados Abertos do BNDES (CKAN).

## Fonte

Recurso CSV "Mapeamento de BNDES para CNAE" (`94ca01fe-7554-49a2-9200-e9625a304b88`) do pacote CKAN [`desembolsos-mensais`](https://dadosabertos.bndes.gov.br/dataset/desembolsos-mensais), licença ODbL. O mesmo arquivo (mesmo MD5) é publicado também nos pacotes `aprovacoes` e `consultas` do CKAN.

## Tabela `mapeamento_bndes_cnae`

Diz em que setor e subsetor das classificações do BNDES cai cada código da CNAE 2.2 do IBGE. São as mesmas classificações das colunas `setor_cnae`, `subsetor_cnae_agrupado`, `setor_bndes` e `subsetor_bndes` da `br_bndes_desembolsos.mensal`.

Não tem coluna de data nem partição.

### Colunas

Contagens e ocorrências citadas abaixo se referem ao arquivo com `last_modified` em 05/05/2025: 62 linhas na fonte, 109 na tabela.

| Fonte | Tabela |
|---|---|
| `setor_cnae_classificacao_bndes` | `setor_cnae` |
| `subsetor_cnae_agrupado_classificacao_bndes` | `subsetor_cnae_agrupado` |
| `codigo_cnae_ibge` | `cnae_2_secao`, `cnae_2_divisao`, `cnae_2_grupo`, `cnae_2_classe`, `cnae_2_subclasse` |
| `produto_bndes` | `regra_produto` |

`setor_bndes` e `subsetor_bndes` mantêm o nome da fonte. `produto_bndes` vira `regra_produto` porque não traz um produto, e sim os produtos a que a linha se aplica (`Todos`, `Exceto BNDES Exim`, `Somente BNDES Finame, BNDES Máquinas e Serviços, Cartão BNDES e BNDES Exim`…). Ela não se junta com a coluna `produto` da `br_bndes_desembolsos.mensal`.

- Os quatro rótulos de setor e a `regra_produto` ficam com a inicial maiúscula e o resto minúsculo, como pede o manual de estilo da BD, inclusive nas siglas: `Exceto BNDES Exim` vira `Exceto bndes exim`. Com isso, `Comércio e serviços` e `Comércio e Serviços`, que a fonte escreve dos dois jeitos em `setor_cnae_classificacao_bndes`, viram um valor só. A `br_bndes_desembolsos.mensal` usa os mesmos rótulos (ver o de-para no README daquele conjunto). Espaços repetidos e quebras de linha dentro das células viram um espaço.
- Dois subsetores CNAE agrupados vêm da fonte sem acento, e a limpeza acentua as palavras, como pede o manual: `Máq, aparelho eletrico` vira `Máq, aparelho elétrico`, e `Equip info, eletronico, ótico` vira `Equip info, eletrônico, ótico`. O de-para fica em `constants.py`.
- Uma célula de `codigo_cnae_ibge` pode ter vários códigos, e a tabela tem uma linha por código:
  - listas (`D352 e D353`, `K64, K65 e K66`) viram um código por item;
  - faixas de divisões (`A01 a A03`) viram uma divisão por número;
  - cada código vai para a coluna do seu nível, com os níveis acima preenchidos: `C10` só tem seção e divisão, `D351` vai até o grupo e `H4912401` até a subclasse. Os formatos são os do diretório `br_bd_diretorios_brasil.cnae_2`.
- A fonte publica a classe `H4911` sem o dígito verificador. A limpeza grava `4911`, e o modelo dbt completa a classe com o diretório `cnae_2`, pela classe que começa com esses 4 dígitos.
- `H49 (restante)` vira a divisão 49, com a regra `Exceto BNDES Exim` e o subsetor `Outros transportes`. Com a mesma regra, a divisão 49 tem linhas mais específicas: os grupos 492 e 493, a classe 4911 e as subclasses 4912401 e 4912402. A linha da divisão vale para o resto da divisão 49, o que a fonte indica com `(restante)`.
- O código `U99` com a regra `Todos` aparece em duas linhas da fonte, uma com o subsetor CNAE agrupado `Organismos internacionais` e outra com `Outros`; o resto é igual. As duas ficam na tabela, e por isso o teste de unicidade inclui `subsetor_cnae_agrupado`.

### Valores ausentes

`cnae_2_grupo`, `cnae_2_classe` e `cnae_2_subclasse` ficam nulas quando o código da fonte é de um nível acima: 101, 106 e 107 das 109 linhas. A linha vale para o nível inteiro, então o nulo não é dado faltando. As três ficam sem `not_null`; o teste de nulos só confere que nenhuma delas está inteira vazia.

## Pipeline

A tabela tem um `check_update` e um `extract_and_load`; o `build_and_promote` é o genérico, compartilhado por todos os conjuntos. O `check_update` roda todo dia às 02:40 (America/Sao_Paulo).

### Detecção de novidade

O `check_update` lê o `last_modified` do recurso no CKAN, uma chamada só ao `resource_show`, e compara com a "Última atualização na Base dos Dados" (`Table.Update.latest`), via `compare_against="table_update"`. O `last_modified` muda quando o arquivo é substituído.

No primeiro registro de metadados, `Table.Update.latest` precisa ficar um dia antes do `last_modified` do CSV; do contrário, o primeiro poll não enxerga novidade.

### Carga

O `extract_and_load` baixa o CSV, confere o MD5 com o `hash` do recurso no CKAN, trata as colunas como descrito em [Colunas](#colunas) e grava um parquet só, todo em texto, sempre como `data.parquet`. Como cada versão traz o arquivo inteiro, o upload substitui esse arquivo na staging (`dump_mode="append"`).
