<!--
Template do README de conjunto. Copie para models/<dataset_id>/README.md (todo conjunto, com ou
sem pipeline; a pasta pipelines/datasets/<dataset_id>/ não tem README).
Padrão completo: https://basedosdados.github.io/manual-equipe-dados/dados/referencia/readme-do-conjunto/
Português; conjuntos internacionais podem usar inglês, mantendo a mesma estrutura de seções.

Regras:
- Mantenha os títulos das seções como estão, na mesma ordem. Assim dá para fazer grep no repositório, e quem
  revisa sabe onde procurar.
- Seção obrigatória (*) que não se aplica: deixe o título e escreva uma linha dizendo por quê
  ("Não há flow: a carga é manual, ver Operação").
- Seção condicional que não se aplica: apague.
- Escreva o estado atual, não a história. O que mudou e quando fica no git e no PR; aqui fica a decisão que
  resultou e a partir de quando ela vale.
- Toda afirmação sobre o dado traz número e data: "0,0013% das linhas de 2024", não "poucas linhas".
- Apague estes comentários.
-->

# <dataset_id> — <Nome por extenso> (<Órgão>)

<!-- * Um parágrafo: o que o conjunto traz, o que é uma linha, a periodicidade da fonte e desde quando há dado. -->

| | |
|---|---|
| Fonte | [<nome da página>](<url>) |
| Publicação | <mensal; o mês M sai entre os dias 27 e 30 do mês seguinte> |
| Revisa dados já publicados? | <sim, os 12 meses anteriores / não / não sabemos> |
| Atualização na BD | <flow `check_update` diário às 10h / manual, uma vez por ano> |
| BD Pro | <últimos 6 meses pagos, por `ano` e `mes` / não> |
| Código | `pipelines/datasets/<dataset_id>/`, `models/<dataset_id>/`<, `pipelines/shared/<x>/`> |

<!-- Se o conjunto usa código compartilhado (ex.: pipelines/shared/cgu), diga aqui em uma frase e
     linke o README dele. Não repita o que está lá. -->

## Tabelas *

| Tabela | Uma linha é | Chave única | Partição | Desde | Atualização |
|---|---|---|---|---|---|
| `<tabela>` | <um vínculo de emprego em um ano> | `(ano, id_vinculo)` | `ano` | 1985 | flow |
| `dicionario` | um código de uma coluna | `(id_tabela, nome_coluna, chave, cobertura_temporal)` | — | — | manual |

<!-- Tabelas que existem em models/ mas não têm flow, legadas ou descontinuadas: liste aqui, numa
     frase, com o motivo. -->

## Fonte *

<!-- O que um mantenedor precisa saber sobre a origem para entender o pipeline:
     - onde está e em que formato (arquivos, nomes, separador, encoding, tamanho);
     - qual arquivo alimenta qual tabela, se não for óbvio (tabela: arquivo | conteúdo | tabela);
     - como se descobre que há dado novo (data na página, lista de pastas, API);
     - calendário de publicação e revisões retroativas;
     - acesso: User-Agent, WAF, proxy brasileiro, captcha, autenticação;
     - documentos oficiais (manual, dicionário, nota técnica), com link. -->

## Como o pipeline funciona *

<!-- O fluxo é padrão (check_update → extract_and_load → build_and_promote) e não precisa ser
     descrito. Esta seção traz só o que é próprio do conjunto:

     - O que o check_update compara (obrigatório): qual data ele lê na fonte (competência, maior ano
       no FTP, Last-Modified do arquivo...) e com o que compara no backend (cobertura ou última
       atualização da tabela). Uma data de publicação do arquivo compara com a última atualização
       (compare_against="table_update"); uma competência compara com a cobertura.

     - O que foge do padrão, com o motivo. O padrão é: staging em CSV ou parquet com só as partições
       que mudaram, dump_mode="append", modelo dbt materialized="table" e o build_and_promote
       genérico. Exemplos de desvio:
       - dump_mode="overwrite": apaga todos os arquivos da staging e recria a tabela. Não é preciso
         só porque a fonte publica a série inteira: com append, um arquivo de mesmo nome já substitui
         o anterior, e coluna nova entra sozinha. É preciso quando arquivos antigos têm que sumir
         (os nomes mudam entre versões) ou o schema perde ou renomeia colunas;
       - tabelas derivadas materializadas no extract_and_load
         (run_extract_and_load_with_derived_tables);
       - modelo incremental: qual janela regrava e quando precisa de --full-refresh;
       - check_update que precisa baixar o arquivo para descobrir a data.

     - Também entram aqui, quando existem:
       - Recursos do pod: memória ou CPU acima do padrão (job_variables), quanto e por quê
         (por exemplo, o pico ao ler o arquivo).
       - Rodar de novo o mesmo período: substitui ou duplica? Depende de os nomes de arquivo na
         staging serem estáveis entre execuções.
       - Dependências de outros conjuntos: joins com diretórios ou tabelas de prod e efeitos em
         outras tabelas (por exemplo, um flow que também atualiza um diretório).
       - Tabelas fora do flow: dicionário com staging própria ou tabela carregada à mão, e o script
         que a alimenta.
       - Checagens que fazem o flow falhar: linhas lidas diferentes das gravadas, schema da fonte
         diferente do esperado etc.
       - Acesso à fonte que exige algo do pod: proxy, segredo, credencial, User-Agent, e onde está
         configurado no Prefect.

     Se o conjunto não tem pipeline, escreva só "Sem pipeline: a carga é manual, ver Operação." -->

- `check_update`: <lê o maior ano no FTP e compara com o fim da cobertura no backend>.

### Agendamento

<!-- Cron de cada flow (horário de Brasília) e por que esse horário/janela, ligado ao calendário da fonte.
     Se não há schedule, por quê. -->

### Parâmetros

<!-- Condicional: só se o flow aceita parâmetros num disparo manual. Tabela: chave | o que é | exemplo. -->

## Tratamento *

<!-- Uma entrada por transformação que muda o valor ou a forma do dado publicado pela fonte, no Python ou
     no .sql. Cada uma responde:
     - o que é feito e onde (função ou modelo);
     - por quê;
     - em qual dos quatro tipos de modificação cabe (padronização para cruzar bases; correção de tipo e
       formato; padronização de unidades; nomes de coluna e estrutura da tabela) ou por que é exceção;
     - alternativas descartadas, com o motivo;
     - a partir de quando vale, se não vale para a série inteira.
     Tratamento comum a todas as tabelas primeiro; o específico em "### <tabela>". -->

### Comum a todas as tabelas

### `<tabela>`

## Dicionário

<!-- Condicional: só se o conjunto tem tabela dicionario.
     - de onde vêm os rótulos e como o dicionário é atualizado (flow, script, manual);
     - códigos incluídos sem documento oficial ou com rótulo da BD: -->

| Coluna | Código | Rótulo vem de | Aparece desde |
|---|---|---|---|
| `<coluna>` | `83` | Portaria SAES/MS nº 1.234/2025 / LAI <protocolo>, #<issue> | 2025-08 |

## Problemas conhecidos da fonte

<!-- Condicional, mas quase todo conjunto tem. Uma "### " por problema:
     - o que é, com medição (quantas linhas, quais anos, % do total);
     - o que fizemos: mantido como a fonte publicou (regra) ou corrigido/descartado (exceção, com
       justificativa);
     - pedido via LAI: protocolo, prazo, issue `pedido-lai`; quando a resposta chegar, o que o órgão disse
       e a data. -->

## Como ler as tabelas

<!-- Condicional. O que quem usa o dado precisa saber para não errar uma conta: moeda nominal, categorias
     contidas em outras (dupla contagem), quebras de série, mudanças de metodologia, colunas que mudam de
     significado entre tabelas. Este texto é a base da descrição da tabela e do guia de uso no site. -->

## Testes *

<!-- Só o que foge do padrão de docs/dados/referencia/testes-dbt-obrigatorios.md (manual-equipe-dados).
     O padrão não precisa ser repetido. Para cada desvio, a medição que o justifica: -->

| Tabela | Teste | Desvio do padrão | Motivo e medição |
|---|---|---|---|
| `<tabela>` | `not_null_proportion_multiple_columns` | `ignore_values: [preco_compra]` (fora as colunas com `not_null`) | 100% nula na partição testada: a fonte deixou de preencher em 2021 |
| `<tabela>` | `custom_unique_combinations_of_columns` | `proportion_allowed_failures: 0.00002` | chaves repetidas na fonte: 0,0013% em 2024 |

<!-- Checagens fora do dbt (no Python, antes do upload), se houver. -->

## Operação *

<!-- Receitas para quem precisa agir. Cada uma com passos numerados e o comando ou payload exato.
     As mais comuns:
     - testar uma mudança em dev (label, deployment dev-, o que chega ou não a prod);
     - reprocessar um período já carregado;
     - --full-refresh em prod: quanto lê, e como recriar as regras de acesso do BD Pro depois;
     - carga manual, se não há flow;
     - o que olhar quando o flow falha ou fica verde sem ingerir. -->

## Pendências

<!-- Condicional. Uma linha por item, cada uma com link para a issue. Item sem issue: abra a issue. -->

- <o que falta> (#<issue>)
