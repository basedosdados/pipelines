# br_bd_diretorios_brasil

Diretórios da Base dos Dados para entidades brasileiras. Esta pasta tem o flow de uma tabela do
conjunto, a `escola`. As outras não têm flow aqui.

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

