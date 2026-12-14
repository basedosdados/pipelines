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
