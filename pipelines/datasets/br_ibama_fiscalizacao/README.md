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
- **`extract_and_load`**: baixa só os arquivos da tabela, trata (`utils.py`) e grava
  `ano=aaaa/data.parquet`, todas as colunas STRING, com `dump_mode="overwrite"`.
- **`build_and_promote`**: estágio comum a todos os conjuntos
  (`pipelines/utils/metadata/flows.py`). Roda o dbt e publica em produção.

Horários: `auto_infracao` às 7h29 e `area_embargada` às 7h41 de quarta.

## Cobertura e BD Pro

As duas tabelas são `part_bdpro`: os últimos 6 meses ficam no BD Pro. O tier vem do
backend (`coverage_entity = date` em `data_auto` e `data_embargo`, mais as coverages
free e pro); a materialização recalcula a janela e as Row Access Policies a cada run.

## Dicionário

`dicionario` é derivado no dbt das duas tabelas, com rótulos fixos, e fica fora da
pipeline. Um código novo na fonte faz falhar o teste `custom_dictionary_coverage` da
tabela de fatos.

## Arquitetura

A arquitetura das tabelas fica no Drive, em `Conjuntos/br_ibama_fiscalizacao/architecture/`
(uma planilha por tabela); os metadados ficam no backend. Para recarregar o histórico,
basta disparar o `check_update`: cada execução já sobe a fonte inteira.
