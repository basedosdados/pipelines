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
- o arquivo de multas é o último a ser regerado, por volta de 06h10;
- algumas datas de embargo estão séculos à frente (ex.: 2925); o dbt anula toda data
  posterior a `data_extracao`.

## Como a pipeline funciona

```text
check_update  ──▶  extract_and_load  ──▶  build_and_promote
(quarta, 7h)       (histórico inteiro)     (dbt e publicação)
```

- **`check_update`**: faz HEAD nos arquivos da tabela e compara o maior
  `Last-Modified` com a cobertura. Se for mais novo, dispara o próximo estágio.
  Como o Ibama regera os arquivos todo dia, a data do arquivo fica sempre à frente
  da maior data do ato, e a carga roda toda quarta. Isso é proposital: mesmo sem
  ato novo, campos como `situacao_debito` mudam sem alterar a data do ato (21.754
  autos entre as extrações de 23/09 e 26/11).
- **`extract_and_load`**: baixa só os arquivos da tabela, trata (`utils.py`) e grava
  `ano=aaaa/data.parquet`, todas as colunas STRING, com `dump_mode="overwrite"`.
- **`build_and_promote`**: estágio comum a todos os conjuntos
  (`pipelines/utils/metadata/flows.py`). Roda o dbt e publica em produção.

Horários: `auto_infracao` às 7h29 e `area_embargada` às 7h41 de quarta.

## Cobertura e BD Pro

As duas tabelas são `part_bdpro`: os últimos 6 meses ficam no BD Pro. O tier vem do
backend (`coverage_entity = date` em `data_auto` e `data_embargo`, mais as coverages
free e pro); a materialização recalcula a janela e as Row Access Policies a cada run.

## Testes

- `not_null_proportion_multiple_columns` exige 99% de preenchimento. Ficam de fora
  as colunas que a fonte publica com menos que isso (preenchimento medido em dev em
  02/12/2026):

| Tabela | Colunas |
|---|---|
| `auto_infracao` | `id_auto` (98,97%), `serie_auto_infracao` (86,7%), `tipo_infracao` (60,4%), `gravidade` (6,1%), `valor_multa` (98,43%), `moeda` (97,0%), `situacao_debito` (97,0%), `situacao_auto` (98,97%), `tipo_pessoa_infrator` (95,4%), `cpf_cnpj_infrator` (95,4%), `latitude` (41,9%), `longitude` (42,0%), `indicador_coordenada_valida` (41,8%) |
| `area_embargada` | `id_embargo` (97,3%), `serie_tad` (72,3%), `id_auto` (82,5%), `numero_auto_infracao` (85,7%), `area_ha` (62,1%), `tipo_area` (38,7%), `nome_imovel` (14,3%), `tipo_pessoa_embargado` (91,1%), `cpf_cnpj_embargado` (91,1%), `nome_embargado` (94,6%), `latitude` (86,5%), `longitude` (85,3%), `indicador_coordenada_valida` (85,3%), `geometria` (51,4%), `indicador_desembargado` (16,9%), `data_desembargo` (16,9%), `data_ultima_alteracao` (97,3%) |

- `area_embargada.id_auto` → `auto_infracao.id_auto` aceita até 0,5% de órfãos
  (`proportion_allowed_failures: 0.005`): embargos que citam um auto ausente do arquivo
  de autos. Medido em 02/12/2026: 61 de 96.925 embargos com `id_auto` (0,063%). Na
  carga de 26/11 eram 60 de 96.492 (0,062%); com ~47 embargos novos por semana, o pior
  caso estimado fica em torno de 0,11%.

## Dicionário

`dicionario` é derivado no dbt das duas tabelas, com rótulos fixos, e fica fora da
pipeline. Um código novo na fonte faz falhar o teste `custom_dictionary_coverage` da
tabela de fatos.

## Arquitetura

A arquitetura das tabelas fica no Drive, em `Conjuntos/br_ibama_fiscalizacao/architecture/`
(uma planilha por tabela); os metadados ficam no backend. Para recarregar o histórico,
basta disparar o `check_update`: cada execução já sobe a fonte inteira.
