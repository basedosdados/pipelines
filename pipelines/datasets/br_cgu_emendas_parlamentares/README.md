# br_cgu_emendas_parlamentares

Emendas parlamentares publicadas pela Controladoria-Geral da União (CGU) no Portal da Transparência,
com os valores empenhados, liquidados e pagos de cada emenda.

| Tabela | Arquivo da fonte | Anos de emenda |
|---|---|---|
| `microdados` | `EmendasParlamentares.csv` | 2014 em diante |

---

## A fonte

Página de download: `https://portaldatransparencia.gov.br/download-de-dados/emendas-parlamentares`.

O arquivo vem de `https://portaldatransparencia.gov.br/download-de-dados/emendas-parlamentares/UNICO`.
Cada download traz a base inteira, num zip com seis CSVs:

- `EmendasParlamentares.csv`
- `EmendasParlamentares_Convenios.csv`
- `EmendasParlamentares_Parcerias.csv`
- `EmendasParlamentares_PlanodeTrabalhoParcerias.csv`
- `EmendasParlamentares_PlanodeTrabalhoTransferenciasEspeciais.csv`
- `EmendasParlamentares_PorFavorecido.csv`

Só o `EmendasParlamentares.csv` entra no conjunto, como a tabela `microdados`.

O CSV usa `;` como separador, codificação latin1 e vírgula decimal nas seis colunas de valor
(`Valor Empenhado`, `Valor Liquidado`, `Valor Pago`, `Valor Restos A Pagar Inscritos`,
`Valor Restos A Pagar Cancelados`, `Valor Restos A Pagar Pagos`).

### Dicionário de dados

`https://portaldatransparencia.gov.br/pagina-interna/603482-dicionario-de-dados-emendas-parlamentares`

A página só abre no navegador. Uma requisição automatizada recebe HTTP 405 com uma página de
verificação humana. O zip dos dados baixa normalmente por script.

---

## Detecção de dado novo

A fonte não publica data de atualização. O conjunto compara o número de linhas do
`EmendasParlamentares.csv` baixado com o da tabela
`basedosdados.br_cgu_emendas_parlamentares.microdados`, e há dado novo quando o arquivo tem mais
linhas. Uma revisão da fonte que mude valores sem acrescentar linhas não é detectada.

---

## Tratamento da `microdados`

| Coluna da fonte | Coluna | Tratamento |
|---|---|---|
| `Número da emenda` | `numero_emenda` | `S/I` vira `Sem informação` |
| `Código do Autor da Emenda` | `id_autor_emenda` | `S/I` vira `Sem informação` |
| `Localidade de aplicação do recurso` | `localidade` | ver "Localidade" abaixo |
| `UF` | `sigla_uf_gasto` | ver "UF" abaixo |
| `Código Município IBGE` | `id_municipio_gasto` | nenhum |
| as seis colunas de valor | `valor_*` | vírgula decimal trocada por ponto no `tasks.py`, FLOAT64 no `.sql` |

As colunas `Município`, `Código UF IBGE` e `Região` da fonte ficam de fora da tabela.

### Localidade

Na fonte, `Localidade de aplicação do recurso` traz:

- `Nacional` e `Exterior`;
- as cinco regiões: `Norte`, `Nordeste`, `Sudeste`, `Sul`, `Centro-Oeste`;
- `MÚLTIPLO`;
- estados no formato `<NOME> (UF)`, como `SÃO PAULO (UF)`;
- municípios no formato `<MUNICÍPIO> - <UF>`, como `VITORINO - PR`.

`localidade` mantém o valor da fonte nos dois primeiros grupos e fica nula nos outros. O estado e o
município da aplicação estão em `sigla_uf_gasto` e `id_municipio_gasto`, que vêm das colunas `UF` e
`Código Município IBGE`.

### UF

Na fonte, `UF` é o nome do estado em maiúsculas, como `SÃO PAULO`, ou `Sem informação`.
`sigla_uf_gasto` sai do cruzamento com `basedosdados.br_bd_diretorios_brasil.uf`, que compara esse
valor com o nome do estado do diretório em maiúsculas. O que não tem par no diretório, como
`Sem informação`, fica nulo.

---

## Operação

- **Nome das colunas:** o `tasks.py` limpa o nome de toda coluna da fonte. Troca por espaço o que
  não é letra, dígito, `_` ou espaço, junta espaços seguidos e tira os espaços das pontas. Acento e
  espaço ficam: `Possui Apoiador/Solicitante?` seguido de um espaço vira
  `Possui Apoiador Solicitante`, o nome que o `.sql` lê.
- **Ordem das colunas:** a staging `br_cgu_emendas_parlamentares_staging.microdados` é uma tabela
  externa sobre CSV e lê as colunas pela posição. O `.sql` lê as colunas da staging pelo nome. A
  cada carga, o `tasks.py` lê no BigQuery as colunas da staging e grava o CSV nessa ordem. As
  colunas que a staging não tem vão para o fim, na ordem da fonte.
- **Coluna nova na fonte, em qualquer posição:** a carga segue com um aviso de schema
  (`SchemaWarning`), e a coluna entra no fim da staging. Ela só chega à tabela `microdados` depois
  de incluída no `.sql`, no `schema.yml`, na arquitetura e nos metadados.
- **Coluna que some ou muda de nome na fonte:** a carga para com erro de schema
  (`SchemaMismatchError`) antes de alterar a staging. Isso acontece com qualquer coluna da staging,
  inclusive as que o `.sql` não lê (`Município`, `Código UF IBGE`, `Região`). Mudança de nome conta
  como uma coluna que some e uma nova.
