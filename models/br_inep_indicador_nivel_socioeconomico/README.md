# br_inep_indicador_nivel_socioeconomico

Indicador de Nível Socioeconômico (Inse) do Inep, calculado a partir do
questionário do estudante do Saeb. Fonte:
<https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/indicadores-educacionais/nivel-socioeconomico>.

| Tabela | Edições | Script |
|---|---|---|
| `escola` | 2013, 2015, 2019, 2021, 2023 | `code/escola.py` |
| `municipio` | 2019, 2021, 2023 | `code/municipio.py` |
| `uf` | 2019, 2021, 2023 | `code/uf.py` |
| `brasil` | 2021, 2023 | `code/brasil.py` |
| `dicionario` | — | `code/dicionario.py` |

A edição "2013" da `escola` é a planilha 2011-2013 do Inep. Não há edição de
2017. As escalas de 2013, 2015 e de 2019 em diante não são comparáveis; as
notas técnicas de cada edição estão em `code/constants.py` (`NOTAS_TECNICAS`).

## Como reconstruir

Cada script baixa as planilhas do Inep para `code/input/`, relê todas as
edições e grava o parquet em `code/output/<tabela>/` (as duas pastas ficam
fora do git). Rode o `dicionario` por último, porque ele lê o parquet das
outras tabelas.

```bash
uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.escola --upload
uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.municipio --upload
uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.uf --upload
uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.brasil --upload
uv run python -m models.br_inep_indicador_nivel_socioeconomico.code.dicionario --upload
uv run dbt run --select br_inep_indicador_nivel_socioeconomico
uv run dbt test --select br_inep_indicador_nivel_socioeconomico
```

`--upload` sobe para a staging de `basedosdados-dev` e para com erro se o
`~/.basedosdados/config.toml` apontar para outro projeto.

O `download.inep.gov.br` não envia o certificado intermediário da cadeia TLS.
Em vez de desligar a verificação, `utils.inep_ca_bundle()` baixa o
intermediário, confere o SHA-256 fixado em `utils.py` e o soma às raízes do
certifi.

## Tratamentos que mudam o dado da fonte

São exceções à regra de reproduzir a planilha do Inep. Ficam em
`utils.clean()`.

1. **`inse = 0` vira nulo.** O Inep preenche com média 0 os estratos sem
   alunos (`quantidade_alunos_inse` 0 ou vazia). Zero não é um valor da escala,
   e somar ou tirar média com esses zeros puxaria os resultados para baixo.
2. **Percentual em branco vira 0.** Em 2023 o Inep deixa em branco os níveis
   sem alunos; até 2021 escrevia 0. Só é preenchido quando a linha tem algum
   percentual, e nessas linhas os preenchidos já somam 100.
3. **54.165 linhas repetidas do `municipio` de 2023 descartadas.** São cópias
   exatas de outra linha nas 19 colunas da planilha. Cada linha é o resultado de
   um estrato (município × rede × localização), então não há como serem
   registros diferentes. Sobram 71.576 linhas, uma por estrato. As cópias estão
   nas redes federal (74), estadual (18.279) e municipal (35.812).

A `escola` de 2015 também mudou em relação à versão anterior em produção: era
uma cópia de 2013 e agora vem da planilha de 2015.

## Particularidades da fonte

- **`inse` nulo na rede privada do `municipio` em 2023.** As 890 linhas com
  `rede = 4` têm alunos (até 4.324) e percentuais por nível, mas a coluna
  `MEDIA_INSE` vem em branco na planilha do Inep. O valor fica nulo; não é
  efeito do tratamento 1.
- **Códigos `0` e `4` de `rede` no `municipio`.** A aba Dicionário das planilhas
  de municípios (2021 e 2023) só descreve os códigos 1, 2, 3, 5 e 6, mas os
  dados de 2023 trazem também `0` (14.465 linhas) e `4` (890), e os de 2019
  trazem `0`. Os rótulos (`0` = Total (Federal, Estadual, Municipal e
  Privada), `4` = Privada) vêm da aba Dicionário das planilhas de UF e Brasil
  da mesma edição, que usam a mesma codificação de `TP_TIPO_REDE`.
- **Estratos com menos de 10 alunos.** Há linhas com 1 a 9 alunos no
  `municipio` (554 em 2021, 573 em 2023), na `uf` (3 em 2019, 8 em 2021) e na
  `escola` (2.125 em 2021). Foram mantidas como vêm do Inep.

## Pedido ao Inep (LAI)

Pedido de esclarecimento sobre as linhas repetidas, a média em branco da rede
privada e os códigos `0` e `4` da planilha de municípios de 2023.

- Protocolo: _pendente_
- Issue: _pendente_
