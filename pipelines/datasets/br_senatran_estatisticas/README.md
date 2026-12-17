# br_senatran_estatisticas

Frota de veículos por UF e por município, publicada mês a mês pela Secretaria Nacional de
Trânsito (Senatran) no gov.br.

| Tabela | Frota por | Grupo |
|---|---|---|
| `uf_tipo` | UF e tipo de veículo | frota por tipo |
| `municipio_tipo` | município e tipo de veículo | frota por tipo |
| `municipio_combustivel` | município e combustível | recorte |
| `municipio_cor` | município e cor | recorte |
| `municipio_potencia` | município e potência | recorte |
| `municipio_restricao` | município e restrição | recorte |
| `municipio_cep` | município e CEP | recorte |
| `municipio_ano_fabricacao_modelo` | município, ano de fabricação e ano do modelo | recorte |
| `municipio_tipo_especie_eixos` | município, tipo, espécie e número de eixos | recorte |

Todas são mensais. Os dois grupos têm código separado no `utils.py`: o da frota por tipo vai do
começo do arquivo até `get_data_from_prod`, e o dos recortes vai de `fix_utf8_read_as_latin1` até
o fim.

A staging de todas as tabelas é parquet, com todas as colunas como texto, em pastas
`ano=<ano>/mes=<mes>/` (`output_file_to_parquet`). O nulo é gravado como nulo, e a quantidade
inteira, sem casa decimal (`58`). No BigQuery, as tabelas são particionadas por `ano` e
clusterizadas por `mes`, menos a `uf_tipo`, que não tem partição nem cluster.

---

## A fonte

De 2013 em diante, cada ano tem uma página no gov.br com os arquivos do ano, mês a mês, tanto os
de frota por tipo quanto os dos recortes:

```text
https://www.gov.br/transportes/pt-br/assuntos/transito/conteudo-Senatran/frota-de-veiculos-<ano>
```

Até 2012, a frota por tipo vem de um zip anual:

```text
https://www.gov.br/transportes/pt-br/assuntos/transito/arquivos-senatran/estatisticas/renavam/<ano>/frota<ano>.zip     até 2008
https://www.gov.br/transportes/pt-br/assuntos/transito/arquivos-senatran/estatisticas/renavam/<ano>/frota_<ano>.zip    de 2009 a 2012
```

Os recortes são procurados a partir de 2013 (`FIRST_BREAKDOWN_YEAR`, em `constants.py`), e
`available_months` não lê as páginas anteriores. Na página de 2013, os recortes são bancos de
dados do Microsoft Access: `.mdb` dentro de `.zip` em junho, julho e de outubro a dezembro, e
`.accdb` dentro de `.rar` em agosto e setembro (ver "Banco Access", em "Leitura"). A série começa
em junho de 2013, menos na restrição, que começa em julho: a página não tem restrição de junho.

### Links com `/@@download/file`

Os links das páginas anuais são relativos e terminam em `/@@download/file`:

```text
<pasta>/<arquivo>.xlsx/@@download/file
```

O nome do arquivo é o trecho antes do sufixo (`filename_from_url`). A URL com o sufixo baixa a
planilha; sem ele, o gov.br devolve uma página HTML. `file_link`, usado pelos dois grupos, monta a
URL absoluta sobre `https://www.gov.br` e descarta o link cujo nome tem `/` ou `\` depois de
decodificado: um `%2F` no nome faria o download gravar fora da pasta de destino.

Nas páginas de 2020, de janeiro a maio, os links dos sete recortes não têm ponto antes da
extensão: o nome termina em hífen e extensão (`...-janeiro-2020-xlsx/@@download/file`), e a
URL baixa a planilha normalmente. `filename_from_url` troca o último hífen por ponto quando o
nome termina em `-xlsx`, `-xls`, `-csv`, `-zip` ou `-rar` (`...-janeiro-2020.xlsx`), porque
`file_link` só aceita nome terminado em ponto e uma extensão de `FILE_EXTENSIONS`.

### Download truncado ou sem o arquivo

O gov.br corta conexões longas, e o `requests` devolve o corpo truncado sem erro nenhum. Às vezes,
o gov.br também responde com status 200 e uma página HTML no lugar do arquivo, por alguns segundos
seguidos. Nos dois casos, o erro só aparece ao abrir a planilha: `BadZipFile` no corpo truncado,
`Excel file format cannot be determined` no corpo que não é planilha.

O download dos recortes (`download`) recusa os dois casos:

- **Tamanho.** O tamanho recebido precisa bater com o `Content-Length`, quando o servidor manda o
  cabeçalho e o corpo vem sem compressão.
- **Assinatura.** O corpo precisa começar com a assinatura de um xlsx ou zip (`PK\x03\x04`), de um
  xls (`D0 CF 11 E0`) ou de um rar (`Rar!\x1a\x07`), listadas em `FILE_SIGNATURES`
  (`constants.py`). O corpo vazio também é recusado.

Quando uma tentativa falha, `download` espera e tenta de novo: 30 segundos antes da segunda, 60
antes da terceira e 120 antes da quarta (`DOWNLOAD_RETRY_WAITS`, em `constants.py`). As 4
tentativas se espalham por cerca de 3,5 minutos, mais que os segundos seguidos em que o gov.br
responde HTML.

Quando as 4 tentativas falham, o erro traz o motivo da última; na assinatura, com os primeiros 16
bytes recebidos:

```text
RuntimeError: Falha ao baixar <url>: download truncado: <recebidos> de <esperados> bytes
RuntimeError: Falha ao baixar <url>: resposta não é planilha nem pacote: começa com <primeiros 16 bytes>
```

O download da frota por tipo (`download_file`) faz uma tentativa só, sem conferir tamanho nem
assinatura.

---

## Frota por tipo (`uf_tipo` e `municipio_tipo`)

### Links da frota por tipo

**De 2013 em diante**, `extract_links_post_2012` lê a página anual e escolhe os blocos pelo texto:
links "Frota por UF e Tipo de Veículo" ou "Município e Tipo" e títulos que começam com "Frota",
fora os que falam em "Quantidade". O texto dos links é comparado sem acento: nas páginas de 2014 a
2016 ele vem sem acento ("frota por uf e tipo de veiculo", "frota por municipio e tipo"), e nas
dos outros anos, com acento. O mês e o ano saem do título que vem antes do bloco, no formato
"Frota … (Mês de Ano)". Link com "município" no texto é o arquivo de município; com "tipo" ou
"uf", o de UF. A página de 2013 foge desse formato (ver "Recarga de 2013", abaixo).

O nome do arquivo local sai do texto do link (`make_file_path`). Em 2013, o texto dos links não
traz "uf e tipo" nem "municipio e tipo", e `make_file_path` troca "tipo" por "uf e tipo" e
"Municipio" por "municipio e tipo".

**Até 2012**, `extraction_pre_2012` abre o zip anual. Até 2009, o zip anual traz outros zips,
abertos um a um. O tipo do arquivo (UF ou município) e o mês saem do nome de cada planilha, por
expressões regulares que mudam conforme o ano (`make_file_path`).

#### Recarga de 2013

O ano de 2013 das duas tabelas é recarregado por um script, e não pelo flow:

```bash
uv run pipelines/datasets/br_senatran_estatisticas/run_local_2013.py
```

Ele roda na máquina local, baixa e trata os 12 meses e sobrescreve só as partições de 2013 na
staging de `basedosdados-dev`. Não roda dbt nem escreve em prod. Os arquivos ficam em
`tmp/br_senatran_estatisticas/2013/`.

Pelo flow, a recarga deve começar em janeiro de 2014, com `backfill_start="2013-12"`: o primeiro
mês processado é o seguinte ao informado. Se ela passar por 2013, fevereiro, março e abril recebem
o arquivo do mês anterior, e os outros meses são pulados, sem erro nenhum.

O script contorna três problemas da fonte:

- **Formato da página.** `extract_links_post_2012` não lê a página: de janeiro a março, o título
  está no mesmo bloco dos links; de abril a dezembro, o link diz só "Frota por tipo de Veículo",
  sem "UF". O script usa direto os endereços dos arquivos.
- **`uf_tipo` de agosto e setembro.** No lugar da planilha por UF e tipo, a fonte publicou a de
  frota por UF e ano de fabricação. O script soma a planilha por município em cada UF; nos outros
  10 meses, essa soma é idêntica à planilha por UF.
- **`municipio_tipo` de agosto.** Em Xambioá (TO), a planilha traz 0 utilitários, e o `TOTAL` é 6
  maior que a soma dos tipos, o que faz `verify_total` recusar a planilha inteira. O script
  recalcula o `TOTAL`, que não vai para a tabela, e mantém as quantidades da fonte. Por isso, na
  `uf_tipo` de agosto, o Tocantins fica com 2.025 utilitários, e não 2.031.

### Tratamento

As planilhas vêm em formato largo, com uma coluna por tipo de veículo e uma `TOTAL`.

- **Aba.** O código lê a primeira aba que não é `Glossário`. Na `uf_tipo`, uma planilha que o
  leitor padrão não decodifica (`UnicodeDecodeError`) é relida com o engine `calamine`.
- **Primeira coluna vazia.** Na `municipio_tipo`, alguns arquivos antigos têm a primeira coluna
  toda vazia, que sai antes de tudo.
- **Cabeçalho.** `guess_header` procura o cabeçalho nas 10 primeiras linhas: é a linha que
  coincide, posição a posição, com pelo menos 60% do cabeçalho esperado (`UF_TIPO_HEADER` e
  `MUNICIPIO_TIPO_HEADER`, em `constants.py`).
- **UF.** Na `uf_tipo`, ficam só as linhas em que a primeira coluna é uma UF de `DICT_UFS`, e o
  nome por extenso vira sigla.
- **Traço.** Na `uf_tipo`, a célula `" -   "` vira 0.
- **Total.** `verify_total` confere a soma das colunas de tipo contra a `TOTAL`. Em alguns
  arquivos antigos, uma das colunas vem multiplicada por 10: quando a soma não bate, o código
  divide cada coluna por 10, uma de cada vez, e usa a primeira divisão em que a soma bate. Se
  nenhuma bate, o tratamento falha:

  ```text
  ValueError: A coluna de TOTAL da base original tem inconsistências e é diferente da soma das demais colunas.
  ```

- **Formato longo.** A `TOTAL` sai, e cada coluna de tipo vira uma linha, com `tipo_veiculo` e
  `quantidade`.
- **Município.** Na `municipio_tipo`, as linhas "município não informado" saem, e as outras passam
  pelo cruzamento com o diretório (ver "Município" abaixo).
- **Grafias do tipo.** O `.sql` unifica as grafias de `tipo_veiculo` entre arquivos (acentos,
  nomes cortados como `CHASSI PLATAF` e `TRATOR ESTEI`, `moto cicleta`) e passa tudo para
  minúsculas.

---

## Recortes (`municipio_*`)

| Tabela | Recorte na fonte | Colunas de dimensão | Desde |
|---|---|---|---|
| `municipio_cep` | A | `cep` | jun/2013 |
| `municipio_cor` | C | `cor` | jun/2013 |
| `municipio_combustivel` | D | `combustivel` | jun/2013 |
| `municipio_potencia` | E | `potencia` | jun/2013 |
| `municipio_ano_fabricacao_modelo` | F | `ano_modelo`, `ano_fabricacao` | jun/2013 |
| `municipio_tipo_especie_eixos` | G | `tipo_veiculo`, `especie`, `eixos` | jun/2013 |
| `municipio_restricao` | H | `restricao` | jul/2013 |

Cada recorte tem um arquivo por mês na página anual, fora os meses não publicados (ver "Meses com
problema na fonte"). O arquivo tem sempre o formato `UF | Município | <dimensões> | quantidade`, e
o mesmo código trata os sete. A configuração de cada um fica em `LAYOUTS`, no `constants.py`: os
tokens que identificam o arquivo e as colunas de dimensão, na ordem da planilha.

Em `cep`, `potencia` e `eixos`, `0` quer dizer não informado. `ano_modelo` e `ano_fabricacao` são
texto: além do ano, trazem "não identificado" e "sem informação". Em junho, julho e de outubro a
dezembro de 2013 e em janeiro de 2014, as duas colunas não trazem "sem informação" e têm nulos nas
linhas em que a fonte deixa a célula vazia (ver "Célula vazia", em "Limpeza").

### Links dos recortes

`extract_breakdown_links` escolhe o arquivo pelo nome, e não pelo texto do link. O nome passa por
`normalize`: URL decodificada, sem acento, em minúsculas, com tudo que não é letra ou número
trocado por `_`.

- **Token delimitado.** O token precisa estar entre `_` ou nas pontas do nome: `cor` e `cep` são
  curtos e casariam dentro de outras palavras. A exceção são os nomes emendados, comparados com os
  `glued_tokens` só no trecho logo depois de `municipio`.
- **Nomes emendados.** De junho de 2013 a agosto de 2014, nos sete recortes, o nome vem colado
  depois de `municipio`, e o token entre `_` não casa:

  - `3quantidadeveiculosufmunicipiocombustivel_jun_2013.zip`
  - `4quantidadeveiculosporufmunicipioecor_out_2013.zip`, com `e` antes do recorte
  - `1_quantidadedeveiculosporufmunicipioeanodefabrmodelo_ago2013.rar`
  - `3_frotaporufmunicipiocombustivel_jan2014.xlsx`
  - `8_frotaporufmunicipiotipoespecieeixos_jul.xls`

  `matches_layout` aceita também o nome em que, tirados os `_`, o trecho logo depois de
  `municipio` (com ou sem um `e` na frente) começa com um dos `glued_tokens` do recorte em
  `LAYOUTS`.
- **Mais de um token por recorte.** O gov.br muda o nome do mesmo recorte de um ano para outro, e
  um recorte pode ter vários tokens em `LAYOUTS` (`constants.py`).
- **Ano de fabricação.** O nome do recorte muda ao longo da série: `anofabr_modelo` (junho, julho e
  de outubro a dezembro de 2013), `eanodefabrmodelo` (agosto de 2013), `anofabrmodelo` (setembro
  de 2013 e de janeiro a agosto de 2014), `anomodelofabr` (janeiro a agosto de 2014),
  `ano_modelo_fabr` (setembro a dezembro de 2014), `ano_fabr_modelo` (2015 e 2016),
  `ano_de_fabricacao` (novembro de 2016 e 2017) e `ano_fab_mod` (de 2018 em diante). Os arquivos
  por UF (`frota_por_uf_e_ano_de_fabr`, `frotaregufanofabr`, `frotaregufanodefabr2013_agosto`) e
  os de marca e modelo (`7_frotaufmunicipiomarcamodeloanofabr`) também falam em ano de fabricação
  e não casam: os por UF não têm `municipio`, e nos de marca e modelo o que vem depois de
  `municipio` é `marca`.
- **Restrição.** Em 2013, o nome do recorte é `tiporestricao` em julho, `restricao` em agosto e
  setembro e `tipo_de_restricao` de outubro a dezembro. Sem os `_`, os três começam com um dos
  `glued_tokens` da restrição (`restricao`, `tiporestricao`, `tipoderestricao`).
- **Mês.** Sai do nome do arquivo (`month_from_filename`), que traz o mês por extenso, abreviado em
  três letras ou numa das grafias erradas de `MONTH_ALIASES`: "Maro" (março sem o "ç"), "janeito"
  no combustível de janeiro de 2019 (`..._combustivel_janeito_2019.xlsx`) e "mac" na cor de março
  de 2018 (`frota_por_uf_municipio_cor_mac_18.xlsx`). Os nomes mais longos são testados primeiro,
  para "marco" casar antes de "mar".
- **Pacotes sem mês.** A página de 2013 tem, para cada recorte, um pacote sem mês no nome, com um
  `.mdb` (`3quantidadeveiculosufmunicipiocombustivel.zip`,
  `6quantidadeveiculosufmunicipiotiporestricao.zip` etc.). `month_from_filename` não acha mês
  nesses nomes, e os pacotes ficam de fora. Os de combustível e de restrição têm menos linhas que
  o arquivo de qualquer mês de 2013 do mesmo recorte, e o de combustível traz uma quantidade que
  não é número (`Ã§Ã£`).
- **Duplicatas.** A página repete arquivos com prefixo `copy_of_` ou `copy2_of_`. Fica o nome sem
  prefixo de cópia e, no empate, o mais curto.

### Leitura (`read_breakdown`)

- **Formato dos arquivos.** O formato dos recortes muda com o ano:

  - 2013: `.zip` com um `.mdb` em junho, julho e de outubro a dezembro, e `.rar` com um `.accdb`
    em agosto e setembro;
  - 2014: `.xlsx`, fora os `.xls` de eixos de julho e de cep, combustível, cor e potência de
    agosto;
  - 2015: `.rar` com a planilha;
  - 2016: `.rar` com a planilha, de janeiro a junho, e `.xlsx`, de julho em diante;
  - de 2017 em diante: `.xlsx`, fora os `.rar` de 2018 com um `.accdb` (restrição de maio;
    eixos de junho a agosto) e os `.xls` de "Planilhas cortadas em 65.536 linhas" (ver "Meses com
    problema na fonte").

  O `rarfile` descompacta o `.rar` com o primeiro programa que encontrar entre `unrar`, `unar`,
  `7z`, `7zz` e `bsdtar`, nessa ordem; no worker é o `unar`, instalado pelo `Dockerfile`, e fora
  dele a máquina precisa de um desses programas (`sudo apt install unar`). O `7z` do `p7zip-full`
  não lê RAR e, quando é o único disponível, a leitura falha com
  `BadRarFile: Failed the read enough data: req=65536 got=…`, como se o arquivo estivesse truncado.
  Pacote que não abre, ou sem planilha nem banco Access dentro, levanta `UnsupportedArchiveError`.
- **Banco Access.** `_spreadsheet_from_archive` devolve a planilha do pacote ou, se não houver, o
  `.mdb` ou `.accdb` (`ACCESS_SUFFIXES`); a planilha tem preferência. `_read_access` lê o banco
  com o `mdb-tables` e o `mdb-export`, do `mdbtools`, e tira a coluna `Identificação`, o número de
  linha que o Access acrescenta, quando ela é a primeira. `_read_access` lê a única tabela de
  dados do banco, qualquer que seja o nome; banco com mais de uma tabela de dados é erro. Daí em
  diante, o caminho é o mesmo da planilha: recorte por posição.

  - **2013.** O cabeçalho real vem nos nomes das colunas, com grafia que muda entre meses
    (`QTD DE VEÍCULOS`, `QT DE VEICULOS`, `Qtd Veículos`), e a quantidade é sempre a última
    coluna. O nome da tabela também muda de mês para mês. O banco de eixos de agosto tem a coluna
    `Identificação`. O ano de fabricação de outubro a dezembro traz uma segunda tabela,
    `Layout F_ImportErrors`, em que o Access registrou as células de `Ano Modelo` que não
    conseguiu importar, com "Falha na conversão de tipos".
    `_read_access` ignora as tabelas cujo nome, em minúsculas, termina em `_importerrors`
    (`ACCESS_IMPORT_ERRORS_SUFFIX`). Os `.accdb` de agosto e setembro trazem acentos quebrados nos
    nomes das colunas e em alguns valores (`MunicÃ­pio`, `Sem InformaÃ§Ã£o`); nos valores das
    dimensões, o reparo de "UTF-8 lido como Latin-1", na limpeza, desfaz a troca.
  - **2018.** Os `.rar` trazem um `.accdb` com uma tabela só (`Layout H` na restrição,
    `Layout G` nos eixos), com as colunas `Identificação` e `Campo1`, `Campo2`… O cabeçalho real
    vem na primeira linha de dados, na mesma ordem da planilha, e sai na limpeza porque `UF` não é
    uma UF reconhecida. As quantidades vêm como texto (`"900.0"`).

  No worker, o `mdbtools` vem do `Dockerfile`; fora dele, a máquina precisa do programa
  (`sudo apt install mdbtools`), e sem ele a leitura falha com
  `UnsupportedArchiveError: <banco>: o mdbtools não está instalado (mdb-tables)`.
- **Continuação em outra aba.** Recorte com mais de 999.999 linhas continua numa segunda aba: na
  `municipio_potencia`, `Layout E` e `Continuação_Layout E`. O arquivo é ordenado por UF, e a
  segunda aba segue de onde a primeira parou, às vezes no meio de uma UF, menos na
  `municipio_potencia` de fevereiro a junho de 2024 (ver "Meses com problema na fonte").
  `read_breakdown` lê as abas, menos o glossário, e empilha a primeira com as continuações. Uma aba
  entra como continuação quando vale pelo menos uma destas condições:

  - a aba empilhada antes dela tem pelo menos `CONTINUATION_MIN_ROWS` (999.999) linhas. Essa
    condição não depende do nome da aba de continuação, que pode variar;
  - o nome dela, normalizado por `normalize`, começa com `CONTINUATION_SHEET_PREFIX`
    (`continuacao`), como em `Continuação Layout E` e `Continuação_Layout E`. Na
    `municipio_potencia` de agosto de 2024, a primeira aba tem 999.998 linhas, uma a menos que o
    limite, e a continuação, `Continuação Layout E`, entra pelo nome.

  Se nenhuma das duas vale, a aba fica de fora, com um aviso no log. O nome da aba de dados varia
  (`"Layout C"`, `"Layout D "` com espaço no fim), e a escolha é por exclusão do glossário.
- **Mês repetido em outra aba.** Alguns arquivos trazem uma segunda aba que não é continuação:

  - em agosto de 2019, os arquivos de seis recortes; só o de `municipio_tipo_especie_eixos` tem uma
    aba só. A `Planilha1` é agosto, e a `Plan1` é outro mês: na `municipio_cep`, a soma bate
    exatamente com a de julho; nas outras cinco tabelas, fica abaixo da de julho;
  - em novembro de 2019, o arquivo de `municipio_cor`, com o mesmo mês em `Planilha4` e `Planilha3`.

  Nesses arquivos, a primeira aba de dados é a do mês do arquivo. Em agosto de 2019, a `Planilha1`
  soma o mesmo total que o arquivo de `municipio_tipo_especie_eixos`, menos na
  `municipio_restricao`, em que a soma fica entre a de julho e a de setembro. A segunda aba fica de
  fora porque nenhuma das duas condições de continuação vale: a primeira tem menos de 999.999
  linhas, e o nome da segunda (`Plan1` ou `Planilha3`) não começa com "Continuação". A `Planilha1`
  de agosto de 2019 tem cabeçalho genérico (`Column1`, `Column2`, …), e o cabeçalho real vem na
  primeira linha de dados, que sai na limpeza porque `UF` não é uma UF reconhecida.
- **Abas vazias.** Os arquivos de 2014 trazem abas vazias (`Plan2` a `Plan4`), que são puladas.
  Uma aba com dados e menos colunas que o esperado é erro.
- **Colunas por posição.** Cada aba é recortada e renomeada por posição antes de empilhar, porque o
  cabeçalho muda de grafia entre meses (`Município`, `MUNICIPIO`). No ano de fabricação, a ordem é
  `Ano Modelo` e depois `Ano Fabricação` em todos os arquivos conferidos, de 2013 a 2026, a mesma
  de `dimensions` em `LAYOUTS`.
- **Tudo como texto.** O CEP tem zeros à esquerda, e a leitura como número transformaria `069900`
  em `69900`.

### Limpeza (`clean_breakdown`)

- **UF.** A UF vem por extenso e vira sigla por `DICT_UFS`. As linhas sem UF reconhecida e as de
  "município não informado", que vêm em todo mês, saem.
- **UTF-8 lido como Latin-1.** Entre 2013 e 2019, as células trazem os acentos quebrados
  (`NÃ£o Identificado`, `AlienaÃ§Ã£o FiduciÃ¡ria`), às vezes no mesmo mês que a grafia certa.
  `fix_utf8_read_as_latin1` repara as colunas de dimensão antes da soma; o texto que não volta
  limpo fica como está.
- **Rótulos que diferem só por espaço.** A fonte repete o mesmo rótulo com variantes só de espaço:
  `'0'` e `'0    '` no CEP, `'GASOLINA'` e `'GASOLINA '` no combustível. Depois do `strip`, as
  variantes viram a mesma chave, e as quantidades são somadas. Um grupo com todas as quantidades
  nulas continua nulo.
- **Quantidade.** Perde os espaços das pontas e um `.0` no fim, fica só com dígitos e `-` e vira
  inteiro; o que não converte vira nulo. A planilha é lida como texto, e célula numérica do Excel
  pode chegar como `58.0`: `" 58.0"` vira 58, e `"1.000"`, com ponto de milhar, vira 1000.
- **Célula vazia.** `read_breakdown` lê a célula vazia como nulo, em qualquer coluna. A dimensão
  nula continua nula na tabela. O município sem nome fica sem `id_municipio`, e o tratamento do mês
  falha, como no item seguinte.
- **Município.** Toda linha precisa de `id_municipio` (ver "Município" abaixo). Se alguma linha do
  mês fica sem, o tratamento do mês falha:

  ```text
  ValueError: <arquivo>: <n> linhas sem id_municipio — adicione o município em constants.SUBSTITUTIONS
  ```

- **Minúsculas.** O `.sql` passa as colunas de dimensão para minúsculas.

### Meses com problema na fonte

Os problemas abaixo vêm da fonte, e o tratamento não os corrige.

- **Quantidades ×10.** A planilha da fonte traz todas as quantidades multiplicadas por 10: todas
  são múltiplas de 10, e o total do mês fica cerca de dez vezes o dos meses vizinhos.

  | Tabela | Meses |
  |---|---|
  | os sete recortes | nov/2021 |
  | `municipio_tipo_especie_eixos` | out/2021 e fev/2024 |
  | `municipio_cep` | nov/2019 e mar/2025 |
  | `municipio_potencia` | fev/2020 |

  Na `municipio_potencia` de junho e de novembro de 2024, só as linhas da aba de continuação, que
  vai de São Paulo a Tocantins, vêm multiplicadas; a primeira aba está normal. Nessas duas
  continuações, todas as quantidades são inteiras e múltiplas de 10, e a soma fica cerca de dez
  vezes a das continuações dos meses vizinhos.
- **Planilhas cortadas em 65.536 linhas.** Alguns meses só existem em `.xls`, formato do Excel
  97-2003, que aceita no máximo 65.536 linhas por aba. A planilha tem uma só aba com dados, que para
  no meio de uma UF, e o mês na tabela só tem as linhas até o corte.

  | Tabela | Meses |
  |---|---|
  | `municipio_potencia` | ago/2014, dez/2017 e out/2018 |
  | `municipio_ano_fabricacao_modelo` | de ago/2018 a nov/2018 e fev/2019 |
  | `municipio_cor` | ago/2014 e mai/2018 |
  | `municipio_tipo_especie_eixos` | jul/2014 e abr/2018 |

- **Arquivo com os dados de outro mês.** As linhas são idênticas às do outro mês.

  | Tabela | Mês do arquivo | Mês dos dados |
  |---|---|---|
  | `municipio_tipo_especie_eixos` | mai/2017 | dez/2016 |
  | `municipio_potencia` | mai/2018 | abr/2018 |
  | `municipio_cor` | jan/2019 | dez/2018 |
  | `municipio_cor`, `municipio_combustivel` e `municipio_ano_fabricacao_modelo` | dez/2021 | jan/2022 |

  Na `municipio_restricao`, dezembro de 2018 e janeiro de 2019 têm as mesmas linhas, e dezembro de
  2021 e janeiro de 2022 também. O total da `municipio_restricao` é sempre diferente do total dos
  outros recortes, e por isso não dá para saber qual mês de cada par é o repetido.
- **Linhas perdidas entre as abas.** Na `municipio_potencia` de março de 2024, a primeira aba
  termina em São José do Rio Preto, e a continuação começa no meio da cidade de São Paulo. Faltam as
  linhas do intervalo, todas de SP: parte de São José do Rio Preto, a maior parte da capital e os
  municípios inteiros que ficam entre os dois na ordem alfabética, como São José dos Campos. A
  página não tem outro arquivo de `municipio_potencia` do mês.
- **Linhas repetidas entre as abas.** Na `municipio_potencia` de fevereiro, abril, maio e junho de
  2024, a continuação começa repetindo o fim da primeira aba: a última linha em fevereiro, as duas
  últimas nos outros três meses. `read_breakdown` empilha as duas abas, e a limpeza soma a
  quantidade da primeira com a da continuação. Em junho, a da continuação é dez vezes a da primeira
  (ver "Quantidades ×10"); nos outros meses, as duas são iguais. A repetição atinge um município de
  SP por mês: São Paulo (fevereiro), São João da Boa Vista (abril), São Bernardo do Campo (maio) e
  Santo André (junho).
- **`municipio_cep` e `municipio_potencia` de dezembro de 2021.** Os dois arquivos têm o mesmo total
  em cada município. O total do mês é menor que o dos outros recortes e também menor que o de
  outubro de 2021 nas próprias `municipio_cep` e `municipio_potencia`. A `municipio_restricao` fica
  fora da comparação, porque o total dela é sempre diferente do dos outros recortes. A causa não
  aparece nos arquivos.
- **`municipio_cep` com menos linhas.** De outubro a dezembro de 2013, a `municipio_cep` tem menos
  linhas por mês que de junho a setembro, por ter menos CEPs distintos. O total de veículos é o
  mesmo dos outros recortes no mês, menos o da `municipio_restricao`.
- **Grafias do benefício tributário.** Na `municipio_restricao` de 2013, o rótulo do benefício
  tributário muda de grafia entre meses (`Restrição Beneficiário Tributário`,
  `Restrição BeneficioTributário`, `Restrição Beneficio Tributário`), e a tabela guarda as três
  grafias.
- **Meses não publicados.** A página do ano não tem arquivo do recorte nestes meses, que ficam fora
  da tabela.

  | Tabela | Meses |
  |---|---|
  | `municipio_potencia` | jul/2025 |
  | `municipio_restricao` | jul/2014 |
  | `municipio_ano_fabricacao_modelo` | set/2017 (o link do mês aponta para o arquivo por UF) e nov/2019 |
  | `municipio_tipo_especie_eixos` | mai/2018, de set/2018 a dez/2018 e dez/2021 |

---

## Município

As planilhas identificam o município pelo nome, dentro da UF. O `id_municipio` sai do cruzamento
desse nome com o do diretório `basedosdados.br_bd_diretorios_brasil.municipio`:

1. Os dois nomes são normalizados: sem acento e em minúsculas.
2. Dentro da UF, o nome do Senatran fica com o nome mais parecido do diretório
   (`difflib.get_close_matches`). Sem nenhum parecido o bastante, fica sem par.
3. `constants.SUBSTITUTIONS` sobrepõe o resultado para os nomes que não casam sozinhos. A chave é
   `(sigla_uf, nome no Senatran)` e o valor é o nome no diretório, os dois normalizados:

   ```python
   ("SP", "embu"): "embu das artes",
   ```

4. O join por UF e nome traz o `id_municipio`.

Nos recortes, o cruzamento é feito uma vez por nome distinto do arquivo
(`build_municipio_lookup`), porque cada município aparece em muitas linhas. Na `municipio_tipo`, é
feito linha a linha (`treat_uf`).

| Grupo | Nome sem par no diretório |
|---|---|
| Recortes | o tratamento do mês falha e pede o município em `SUBSTITUTIONS` |
| `municipio_tipo` | a linha fica com `id_municipio` nulo |
