"""Constantes do br_inep_indicador_nivel_socioeconomico.

Os textos das categorias vêm dos dicionários das planilhas do Inep e das notas
técnicas de cada edição, listadas em `NOTAS_TECNICAS`.
"""

DATASET_ID = "br_inep_indicador_nivel_socioeconomico"

URL_BASE = "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais"

NOTAS_TECNICAS = {
    2013: "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2011_2013/nivel_socioeconomico/nota_tecnica_indicador_nivel_socioeconomico.pdf",
    2015: "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2015/nota_tecnica/nota_tecnica_inep_inse_2015.pdf",
    2019: "https://download.inep.gov.br/publicacoes/institucionais/estatisticas_e_indicadores/indicador_nivel_socioeconomico_saeb_2019_nota_tecnica.pdf",
    2021: "https://download.inep.gov.br/areas_de_atuacao/Indicadores_de_nivel_Nota_tenica_2021.pdf",
    2023: "https://download.inep.gov.br/publicacoes/institucionais/estatisticas_e_indicadores/indicador_nivel_socioeconomico_saeb_2023_nota_tecnica.pdf",
}

# Código IBGE da UF -> sigla. Usado em todos os anos, mesmo quando a planilha
# traz a sigla, para que a derivação seja uma só.
SIGLA_UF = {
    "11": "RO",
    "12": "AC",
    "13": "AM",
    "14": "RR",
    "15": "PA",
    "16": "AP",
    "17": "TO",
    "21": "MA",
    "22": "PI",
    "23": "CE",
    "24": "RN",
    "25": "PB",
    "26": "PE",
    "27": "AL",
    "28": "SE",
    "29": "BA",
    "31": "MG",
    "32": "ES",
    "33": "RJ",
    "35": "SP",
    "41": "PR",
    "42": "SC",
    "43": "RS",
    "50": "MS",
    "51": "MT",
    "52": "GO",
    "53": "DF",
}

PERCENTUAIS = [f"percentual_nivel_{i}" for i in range(1, 9)]
RENAME_PERCENTUAIS = {
    f"PC_NIVEL_{i}": f"percentual_nivel_{i}" for i in range(1, 9)
}

# Rótulos dos códigos, iguais em todas as edições e tabelas (dicionários das
# planilhas do Inep). Cada tabela usa só um subconjunto deles.
ROTULOS = {
    "area": {
        "0": "Total (Capital e Interior)",
        "1": "Capital",
        "2": "Interior",
    },
    "rede": {
        "0": "Total (Federal, Estadual, Municipal e Privada)",
        "1": "Federal",
        "2": "Estadual",
        "3": "Municipal",
        "4": "Privada",
        "5": "Total (Estadual e Municipal)",
        "6": "Total (Federal, Estadual e Municipal)",
    },
    "tipo_localizacao": {
        "0": "Total (Urbana e Rural)",
        "1": "Urbana",
        "2": "Rural",
    },
}


ROMANOS = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII"]


def _grupo(descricao: str, niveis: list[str]) -> str:
    distribuicao = ", ".join(
        f"Nível {romano} {pct}"
        # 2011-2013 descreve só sete níveis.
        for romano, pct in zip(ROMANOS[: len(niveis)], niveis, strict=True)
    )
    return f"{descricao} Distribuição dos alunos por nível do Inse: {distribuicao}"


# 2011-2013: a classificação da escola é um de sete grupos de escolas (K-means
# sobre o Inse médio), descritos pela distribuição dos seus alunos nos níveis
# da escala. Nota técnica 2011-2013, Tabela 1.
_GRUPOS_2013 = {
    "Muito Baixo": ["35%", "50%", "13%", "2%", "0%", "0%", "0%"],
    "Baixo": ["12%", "52%", "30%", "5%", "1%", "0%", "0%"],
    "Médio Baixo": ["4%", "35%", "44%", "14%", "2%", "0%", "0%"],
    "Médio": ["1%", "16%", "47%", "29%", "6%", "1%", "0%"],
    "Médio Alto": ["0%", "5%", "33%", "46%", "14%", "2%", "0%"],
    "Alto": ["0%", "1%", "16%", "48%", "29%", "5%", "0%"],
    "Muito Alto": ["0%", "0%", "3%", "21%", "45%", "28%", "3%"],
}
CLASSIFICACAO_2013 = {
    grupo: _grupo(
        f"Grupo de escolas {grupo}, um dos sete grupos definidos por análise de "
        "cluster (K-means) sobre o Inse médio da escola, do Muito Baixo ao Muito Alto.",
        niveis,
    )
    for grupo, niveis in _GRUPOS_2013.items()
}

# 2015: seis grupos de escolas (cluster hierárquico). Nota técnica 2015, Tabela 4.
_GRUPOS_2015 = {
    "Grupo 1": [
        "1,35%",
        "69,96%",
        "21,41%",
        "5,94%",
        "1,17%",
        "0,16%",
        "0,01%",
        "0,00%",
    ],
    "Grupo 2": [
        "0,26%",
        "42,47%",
        "35,74%",
        "16,20%",
        "4,56%",
        "0,71%",
        "0,05%",
        "0,01%",
    ],
    "Grupo 3": [
        "0,07%",
        "16,22%",
        "34,67%",
        "31,87%",
        "14,14%",
        "2,82%",
        "0,19%",
        "0,02%",
    ],
    "Grupo 4": [
        "0,03%",
        "4,27%",
        "20,60%",
        "38,88%",
        "28,14%",
        "7,51%",
        "0,54%",
        "0,04%",
    ],
    "Grupo 5": [
        "0,02%",
        "1,01%",
        "8,20%",
        "29,66%",
        "42,04%",
        "17,75%",
        "1,24%",
        "0,08%",
    ],
    "Grupo 6": [
        "0,02%",
        "0,15%",
        "1,14%",
        "8,27%",
        "34,58%",
        "48,07%",
        "7,35%",
        "0,41%",
    ],
}
CLASSIFICACAO_2015 = {
    grupo: _grupo(
        f"{grupo} de escolas, um dos seis grupos definidos por análise de cluster "
        "hierárquica sobre o Inse médio da escola; o Grupo 1 reúne as escolas com "
        "Inse médio mais baixo e o Grupo 6 as com Inse médio mais alto.",
        niveis,
    )
    for grupo, niveis in _GRUPOS_2015.items()
}

# 2019 em diante: a classificação da escola é o nível da escala do Inse em que
# cai a média dos seus alunos. Os textos mudam a cada edição (Quadro 2 das
# notas de 2019 e 2021, Quadro 3 da nota de 2023).
CLASSIFICACAO_2019 = {
    "Nível I": "Este é o nível inferior da escala, no qual os estudantes têm dois ou mais desvios-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter pai/responsável com o 5º ano do ensino fundamental incompleto e possui bens em sua casa como uma geladeira, uma televisão e um banheiro, sendo que a maioria não possui muitos dos bens e serviços pesquisados (i.e., computador, carro, wi-fi, mesa para estudar, garagem, forno de micro-ondas, aspirador de pó, máquina de lavar roupa e freezer). Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir um ou dois quartos para dormir e a escolaridade da mãe/responsável variando entre até o 5º ano do ensino fundamental incompleto ou o 5º ano do ensino fundamental completo.",
    "Nível II": "Neste nível, os estudantes estão entre um e dois desvios-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, uma televisão e um banheiro, sendo que a maioria não possui muitos dos bens e serviços pesquisados. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir máquina de lavar roupa, freezer, dois ou mais quartos para dormir e a escolaridade da mãe/responsável e/ou o pai/responsável variando entre até o 5º ano do ensino fundamental incompleto e ensino médio completo.",
    "Nível III": "Neste nível, os estudantes estão entre meio e um desvio-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, uma televisão, um banheiro, wi-fi e máquina de lavar roupa, sendo que eles não possuem muitos dos bens e serviços pesquisados. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir mesa para estudar, forno de micro-ondas, freezer, dois ou mais quartos para dormir e a escolaridade da mãe/responsável e/ou o pai/responsável variando entre 5º ano do ensino fundamental completo e ensino médio completo.",
    "Nível IV": "Neste nível, os estudantes estão até meio desvio-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, um banheiro, wi-fi e máquina de lavar roupa e freezer, sendo que eles não possuem muitos dos bens e serviços pesquisados. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir um computador, dois ou mais quartos para dormir, uma ou duas televisões, um carro, mesa para estudar, garagem, forno de micro-ondas e a escolaridade da mãe/responsável ou pai/responsável variando entre 5º ano do ensino fundamental completo e ensino médio completo.",
    "Nível V": "Neste nível, os estudantes estão até meio desvio-padrão acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, um carro, wi-fi, garagem, forno de micro-ondas, máquina de lavar roupa e freezer. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir um ou dois banheiros, uma ou duas televisões, dois ou mais quartos para dormir, um computador, mesa para estudar, aspirador de pó e a escolaridade da mãe/responsável variando entre ensino médio e ensino superior completo e do pai/responsável variando entre ensino fundamental completo e ensino superior completo.",
    "Nível VI": "Neste nível, os estudantes estão de meio a um desvio-padrão acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, um carro, mesa para estudar, wi-fi, garagem, forno de micro-ondas, máquina de lavar roupa e freezer. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir um ou dois banheiros, uma ou duas televisões, dois ou mais quartos para dormir, aspirador de pó, um ou mais computadores e a escolaridade da mãe/responsável variando entre ensino médio e ensino superior completo e do pai/responsável variando entre ensino fundamental completo e ensino superior completo.",
    "Nível VII": "Neste nível, os estudantes estão de um a dois desvios-padrão acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa três ou mais quartos para dormir, wi-fi, mesa para estudar, garagem, forno de micro-ondas, aspirador de pó, máquina de lavar roupa e freezer. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir uma ou mais geladeiras, um ou mais computadores, duas ou mais televisões, dois ou mais banheiros, um ou mais carros e a escolaridade da mãe/responsável variando entre ensino médio e ensino superior completo e do pai/responsável variando entre ensino fundamental completo e ensino superior completo.",
    "Nível VIII": "Este é o nível superior da escala, no qual os estudantes estão dois desvios-padrão ou mais acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa todas as respostas mais altas sobre os bens, ou seja: a posse de duas ou mais geladeiras, três ou mais quartos para dormir, três ou mais televisões, três ou mais banheiros, dois ou mais computadores, garagem, dois ou mais carros, mesa para estudar, wi-fi, máquina de lavar roupa, freezer, aspirador de pó e forno de micro-ondas. A escolaridade da mãe/responsável e/ou do pai/responsável é caracterizada por ensino superior completo.",
}

CLASSIFICACAO_2021 = {
    "Nível I": "Este é o nível inferior da escala, no qual os estudantes têm dois ou mais desvios-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa bens como uma geladeira, uma televisão, um banheiro e um celular com internet, sendo que eles não possuem muitos dos bens e serviços pesquisados (computador, TV por internet, carro, wi-fi, mesa para estudar, garagem, forno de micro-ondas, aspirador de pó, máquina de lavar roupa e freezer). Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir um ou dois quartos para dormir e ter escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) variando entre até o 5º ano do ensino fundamental incompleto e o ensino fundamental completo.",
    "Nível II": "Neste nível, os estudantes estão entre um e dois desvios-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, uma televisão, um banheiro, sendo que eles não possuem muitos dos bens e serviços pesquisados. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir máquina de lavar roupa, um ou dois celulares com internet, um ou dois quartos para dormir, wi-fi, mesa para estudar e escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) variando entre até 5º ano do ensino fundamental incompleto e ensino médio completo.",
    "Nível III": "Neste nível, os estudantes estão entre meio e um desvio-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, uma televisão, um banheiro, wi-fi e máquina de lavar roupa, sendo que eles não possuem muitos dos bens e serviços pesquisados. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir freezer, TV por internet, dois ou mais quartos para dormir, dois ou mais celulares com internet e a escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) variando entre 5º ano do ensino fundamental completo e ensino médio completo.",
    "Nível IV": "Neste nível, os estudantes estão até meio desvio-padrão abaixo da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, um banheiro, wi-fi, máquina de lavar roupa, TV por internet, freezer e dois ou mais celulares com internet, sendo que eles não possuem alguns dos bens e serviços pesquisados. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir uma ou duas televisões, forno de micro-ondas, garagem, carro, mesa para estudar, um computador, dois ou mais quartos para dormir e escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) variando entre 5º ano do ensino fundamental completo e o ensino médio completo.",
    "Nível V": "Neste nível, os estudantes estão até meio desvio-padrão acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, dois ou mais celulares com internet, um carro, mesa para estudar, wi-fi, TV por internet, garagem, forno de micro-ondas, máquina de lavar roupa e freezer. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir um ou dois banheiros, uma ou duas televisões, dois ou mais quartos para dormir, aspirador de pó, um computador e escolaridade da mãe (ou responsável) variando entre ensino médio e ensino superior completo e do pai (ou responsável) entre ensino fundamental completo e ensino médio completo.",
    "Nível VI": "Neste nível, os estudantes estão de meio a um desvio-padrão acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa uma geladeira, dois ou mais celulares com internet, um carro, mesa para estudar, wi-fi, TV por internet, garagem, forno de micro-ondas, máquina de lavar roupa, freezer e aspirador de pó. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir um ou dois banheiros, uma ou duas televisões, dois ou mais quartos para dormir, um ou mais computadores e escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) variando entre ensino médio e ensino superior completo.",
    "Nível VII": "Neste nível, os estudantes estão de um a dois desvios-padrão acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa três ou mais quartos para dormir, dois ou mais computadores, garagem, mesa para estudar, wi-fi, máquina de lavar roupa, TV por internet, freezer, aspirador de pó, forno de micro-ondas e três ou mais celulares com internet. Algumas respostas não obtiveram maioria, mas indicam que parte dos estudantes afirmou possuir dois ou mais banheiros, um ou mais carros, duas ou mais televisões, uma ou mais geladeiras e escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) variando entre ensino médio e ensino superior completo.",
    "Nível VIII": "Este é o nível superior da escala no qual os estudantes estão dois desvios-padrão ou mais acima da média nacional do Inse. A maioria dos estudantes respondeu ter em sua casa todas as respostas mais altas sobre os bens, ou seja: duas geladeiras, três ou mais quartos para dormir, três ou mais televisões, três ou mais banheiros, três ou mais celulares com internet, dois ou mais computadores, garagem, mesa para estudar, wi-fi, máquina de lavar roupa, TV por internet, forno de micro-ondas, freezer e aspirador de pó. A escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) é caracterizada por ensino superior completo.",
}

CLASSIFICACAO_2023 = {
    "Nível I": "Até 3,0. Este é o nível inferior da escala, no qual os estudantes têm dois ou mais desvios-padrão abaixo da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa até uma geladeira, uma televisão, um banheiro e um celular com Internet. Alguns padrões de resposta não atingiram o critério para torná-los característicos deste nível, mas parte dos estudantes deste nível relatou possuir um ou dois quartos para dormir e escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) entre até 5º ano do ensino fundamental incompleto e 5º ano do ensino fundamental completo.",
    "Nível II": "De 3,0 a 4,0. Neste nível, os estudantes estão entre um e dois desvios-padrão abaixo da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa até uma geladeira, uma televisão, um banheiro e rede Wi-Fi. Alguns padrões de resposta não atingiram o critério para torná-los característicos deste nível, mas parte dos estudantes relatou possuir máquina de lavar roupa, freezer, um ou dois celulares com Internet, um ou dois quartos para dormir, escolaridade da mãe (ou responsável) variando entre até 5º ano do ensino fundamental completo e ensino médio completo e escolaridade do pai (ou responsável) variando entre até 5º ano do ensino fundamental incompleto e ensino fundamental completo.",
    "Nível III": "De 4,0 a 4,5. Neste nível, os estudantes estão entre meio e um desvio-padrão abaixo da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa até uma geladeira, uma televisão, um banheiro, um celular com Internet, rede Wi-Fi e máquina de lavar roupa. Alguns padrões de resposta não atingiram o critério para torná-los característicos deste nível, mas parte dos estudantes relatou possuir freezer, dois ou mais celulares com Internet, dois ou mais quartos para dormir, TV por Internet, mesa para estudar e escolaridade da mãe (ou responsável) e do pai (ou responsável) variando entre 5º ano do ensino fundamental completo e ensino médio completo.",
    "Nível IV": "De 4,5 a 5,0. Neste nível, os estudantes estão até meio desvio-padrão abaixo da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa até uma geladeira, um banheiro, três ou mais celulares com Internet, rede Wi-Fi, máquina de lavar roupa, TV por Internet e freezer. Alguns padrões de resposta não atingiram o critério para torná-los característicos deste nível, mas parte dos estudantes relatou possuir uma ou duas televisões, forno de micro-ondas, garagem, um carro, mesa para estudar, computador, dois ou mais quartos para dormir e escolaridade da mãe (ou responsável) e do pai (ou responsável) variando entre 5º ano do ensino fundamental completo e o ensino médio completo.",
    "Nível V": "De 5,0 a 5,5. Neste nível, os estudantes estão até meio desvio-padrão acima da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa até uma geladeira, um carro, três ou mais celulares com Internet, rede Wi-Fi, máquina de lavar roupa, TV por Internet, freezer, garagem, mesa para estudar e forno de micro-ondas. Alguns padrões de resposta não atingiram o critério para torná-los característicos deste nível, mas parte dos estudantes relatou possuir dois ou mais quartos para dormir, uma ou duas televisões, um computador, um ou dois banheiros, aspirador de pó, escolaridade da mãe (ou responsável) variando entre ensino médio completo e ensino superior completo e escolaridade do pai (ou responsável) entre ensino fundamental completo e ensino superior completo.",
    "Nível VI": "De 5,5 a 6,0. Neste nível, os estudantes estão de meio a um desvio-padrão acima da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa até uma geladeira, três ou mais celulares com Internet, rede Wi-Fi, máquina de lavar roupa, TV por Internet, freezer, garagem, mesa para estudar, forno de micro-ondas, um carro e aspirador de pó. Alguns padrões de resposta não atingiram o critério para torná-los característicos deste nível, mas parte dos estudantes relatou possuir dois ou mais quartos para dormir, duas ou mais televisões, um ou mais computadores, um ou dois banheiros e escolaridade da mãe (ou responsável) e do pai (ou responsável) variando entre ensino médio completo e ensino superior completo.",
    "Nível VII": "De 6,0 a 7,0. Neste nível, os estudantes estão de um a dois desvios-padrão acima da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa dois ou mais computadores, um banheiro, três ou mais celulares com Internet, rede Wi-Fi, máquina de lavar roupa, TV por Internet, freezer, garagem, mesa para estudar, forno de micro-ondas, aspirador de pó e três ou mais quartos para dormir. Alguns padrões de resposta não atingiram o critério para torná-los característicos deste nível, mas parte dos estudantes relatou possuir três ou mais quartos para dormir, duas televisões, dois ou mais banheiros, um ou mais carros, duas ou mais televisões, uma ou mais geladeiras e escolaridade da mãe (ou responsável) e do pai (ou responsável) variando entre ensino médio completo e ensino superior completo.",
    "Nível VIII": "7,0 ou mais. Este é o nível superior da escala, no qual os estudantes estão dois desvios-padrão ou mais acima da média nacional do Inse. É característico dos estudantes deste nível responder que possuem em casa todas as respostas mais altas sobre os bens, ou seja: duas ou mais geladeiras, três ou mais televisões, três ou mais banheiros, três ou mais celulares com Internet, dois ou mais carros, garagem, mesa para estudar, rede Wi-Fi, máquina de lavar roupa, TV por Internet, forno de micro-ondas, freezer, aspirador de pó, três ou mais quartos para dormir e dois ou mais computadores. A escolaridade da mãe (ou responsável) e/ou do pai (ou responsável) é caracterizada por ensino superior completo.",
}

CLASSIFICACAO = {
    2013: CLASSIFICACAO_2013,
    2015: CLASSIFICACAO_2015,
    2019: CLASSIFICACAO_2019,
    2021: CLASSIFICACAO_2021,
    2023: CLASSIFICACAO_2023,
}
