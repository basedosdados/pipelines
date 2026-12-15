# br_cgu_cartao_pagamento (Cartão de Pagamento do Governo Federal)

Dados mensais do Cartão de Pagamento do Governo Federal, publicados pela CGU no Portal da Transparência. Este README traz só o que é específico do conjunto. A lógica de checagem da fonte, de escolha do mês e de retry é comum aos conjuntos CGU e está em [`pipelines/shared/cgu/README.md`](../../shared/cgu/README.md). Leia esse antes de mexer no pipeline.

## Tabelas

Cada tabela baixa o próprio ZIP, de forma independente, e tem um par de flows (`check_update` e `extract_and_load`).

| Tabela | Fonte | Cron (America/Sao_Paulo) |
|--------|-------|--------------------------|
| `microdados_governo_federal` | [`cpgf`](https://portaldatransparencia.gov.br/download-de-dados/cpgf/) | 20:00 |
| `microdados_defesa_civil` | [`cpdc`](https://portaldatransparencia.gov.br/download-de-dados/cpdc/) | 20:30 |
| `microdados_compras_centralizadas` | [`cpcc`](https://portaldatransparencia.gov.br/download-de-dados/cpcc/) | 21:00 |

## Particularidades

- **Um ZIP por mês e por tabela.** A URL é `{URL}{ano}{mes:02d}/`, montada por `build_urls`. Não há subsistemas, então a regra "tudo ou nada" entre subsistemas não se aplica: cada mês tem uma URL só.
- **Particionamento** por `ANO_EXTRATO` e `MES_EXTRATO` (`partition_data`, em formato CSV).
- **`dicionario` não faz parte do pipeline.** `br_cgu_cartao_pagamento__dicionario` é uma tabela estática, lida de `br_cgu_cartao_pagamento_staging.dicionario` no dbt. O teste `custom_dictionary_coverage` das três tabelas referencia ela via `ref()`, mas ela não tem entrada em `TABELAS` nem flows. Ver `constants.py`.
- **`RELATIVE_MONTH = 1`**: cada execução carrega um mês, em ordem.

## Onde mexer

| O quê | Onde |
|-------|------|
| IDs das tabelas e `RELATIVE_MONTH` | `constants.py` |
| URLs, pastas de entrada e saída | `TABELAS` em `pipelines/shared/cgu/constants.py` |
| Fiação dos flows e crons | `flows.py` |
| `get_latest_update` e `extract_load_data` | `tasks.py` |

## Mudanças no dicionário

Códigos que estavam sem rótulo na fonte, tiveram seu valor atualizado de acordo com a resposta do pedido LAI pertinente: Protocolo `00106.028186/2026-21`, issue [2370](https://github.com/orgs/basedosdados/projects/17/views/13?filterQuery=assignee%3Aluizavboas&pane=issue&itemId=319580496&issue=basedosdados%7Cpipelines%7C2370).

Com base na resposta, os valores ficaram assim:

| Tabela.coluna | Chave | Rótulo | Primeira competência | Linhas |
|---------------|-------|--------|----------------------|--------|
| `microdados_defesa_civil.transacao` | `PAGAMENTO DCC-LIQUIDACAO TOTAL ANTECIP.` | Pagamento débito em conta - liquidação total antecipada| 2025-09 | 221 |
| `microdados_defesa_civil.transacao` | `ESTORNO DE PAGAMENTO - LIQUID.ANT.SAQUE` | Estorno de pagamento - liquidação antecipada de saque | 2025-09 | 3 |
| `microdados_defesa_civil.transacao` | `COMPRA A/V - R$ - REVRS APRES` | Compra à vista - reversão da apresentação em real | 2025-09 | 3 |

Os três códigos aparecem só nos dados de setembro de 2025.

### Resposta do pedido LAI

Trecho da resposta do órgão ao pedido de protocolo `00106.028186/2026-21`, sobre o significado de cada um dos três valores e o tipo de operação financeira que representam e demais considerações:

> SITUAÇÃO: Concluída

> PROTOCOLO: 00106.028186/2026-21

> ÓRGÃO RESPONSÁVEL: CGU – Controladoria-Geral da União

> PRAZO DE RESPOSTA AO PEDIDO: 16/12/2026

> Decisão: Acesso Concedido

> Data da resposta: 14/12/2026 14:55

> Prazo para recurso: 28/12/2026 23:59

> Prezado(a) senhor(a), Em atenção ao pedido de acesso à informação de número 00106.028186/2026-21, inicialmente esclarecemos que por meio do Portal da Transparência do Governo Federal a sociedade pode encontrar informações sobre como o dinheiro público é utilizado, além de se informar sobre assuntos relacionados à gestão pública do Poder Executivo Federal. Mantido pela Controladoria-Geral da União (CGU), nos termos do Decreto nº 11.529/2023, o Portal oferece dados sobre despesas (incluídas as emendas parlamentares), orçamento, receitas, transferências de recursos, contratações públicas, gastos com cartões de pagamento, remunerações de agentes públicos, pagamentos de benefícios sociais, entre outros. Importante registrar que os dados divulgados a partir do Portal da Transparência são provenientes de diversas fontes de informação, entre as quais os grandes sistemas estruturantes do Executivo Federal. Os órgãos e as entidades responsáveis por cada fonte de informação disponibilizam seus dados para a Controladoria-Geral da União (CGU), que publica as informações na ferramenta, com a premissa de manter a integridade, ou seja, conforme recebidos das instituições responsáveis, refletindo assim os registros nos sistemas de origem. No que se refere ao Cartão de Pagamento da Defesa Civil (CPDC), os dados são oriundos do Banco do Brasil (BB), conforme detalhado na seção "Origem dos Dados", acessível em: https://portaldatransparencia.gov.br/origem-dos-dados Sobre os questionamentos pontuados, informamos o seguinte: 1. O significado de cada um dos três valores e o tipo de operação financeira que representam (por exemplo: compra, saque, estorno, liquidação antecipada), incluindo o sentido do lançamento. A transação "PAGAMENTO DCC-LIQUIDACAO TOTAL ANTECIP", é um "PAGAMENTO DEBITO EM CONTA - LIQUIDACAO TOTAL ANTECIPADA", referente a crédito por liquidação antecipada das transações do cartão efetuadas no dia. A transação "ESTORNO DE PAGAMENTO - LIQUID.ANT.SAQUE" é um "ESTORNO DE PAGAMENTO - LIQUIDACAO ANTECIPADA DE SAQUE", referente a um estorno de liquidação antecipada de saque, lançada como débito. Por sua vez, a transação "COMPRA A/V - R$ - REVRS APRES" é uma "COMPRA A VISTA - REVERSAO DA APRESENTACAO EM REAL", referente a uma reversão de compra não efetivada (quando a compra é efetivada, o caso é de estorno), lançada como crédito. 2. A indicação de como cada um deve ser tratado na análise do valor da transação. Em especial, se o valor é positivo ou negativo, se há reversão de lançamento anterior e se deve ser somado ou subtraído dos totais. As transações "PAGAMENTO DCC-LIQUIDACAO TOTAL ANTECIP" e "ESTORNO DE PAGAMENTO - LIQUID.ANT.SAQUE" são internas do Banco do Brasil e tratam de pagamento antecipado da fatura, uma vez ser o CPDC considerado como um cartão de débito. As respectivas transações originais com os estabelecimentos estão listadas na fatura como "COMPRA A/V - R$ - APRES". A indicação de reversão e tipo de saldo estão indicados acima. 3. A informação de por que esses valores aparecem só a partir de setembro de 2025, se houve mudança no sistema, no fornecedor do cartão ou na codificação. Houve uma falha operacional na publicação de transações "PAGAMENTO DCC-LIQUIDACAO TOTAL ANTECIP" e "ESTORNO DE PAGAMENTO - LIQUID.ANT.SAQUE", uma vez que são transações internas do Banco do Brasil e a transação com o estabelecimento final já é apresentada com descrição apropriada. Uma demanda técnica para correção foi aberta pela equipe do Portal da Transparência para que tais transações não apareçam no extrato, com objetivo de proporcionar maior clareza na apresentação das informações. A causa do problema está em investigação e, no momento, não foi identificada mudança no sistema de origem. 4. O dicionário de dados completo e atualizado do campo "TRANSAÇÃO", com todos os valores possíveis e seus significados. Conforme indicado acima, os dados são recebidos do Banco do Brasil e as transações com os estabelecimentos, objeto da consulta às informações do CPDC, são apresentadas no respectivo dicionário de dados no endereço: https://portaldatransparencia.gov.br/dicionario-de-dados/cpdc A transação "COMPRA A VISTA - REVERSAO DA APRESENTACAO EM REAL" foi inserida na relação. Atenciosamente, Controladoria-Geral da União Responsável pela resposta:/ Diretoria de Governo Aberto e Transparência. Autoridade a ser direcionado eventual recurso de 1ª instância: Secretária Nacional de Transparência e Acesso à Informação. Prazo para interposição de recurso de 1ª instância: 10 dias
