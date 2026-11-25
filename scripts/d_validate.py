import logging

import pandas as pd

logger = logging.getLogger(__name__)

COLUNAS_OBRIGATORIAS = [
    "id_venda",
    "data_venda",
    "data_hora_venda",
    "produto",
    "categoria",
    "quantidade",
    "preco_unitario",
    "vendedor",
    "forma_pagamento",
    "loja",
    "faturamento",
    "arquivo_origem",
    "linha_origem",
]

COLUNAS_SEM_NULO = [
    "id_venda",
    "data_venda",
    "data_hora_venda",
    "produto",
    "categoria",
    "quantidade",
    "preco_unitario",
    "vendedor",
    "forma_pagamento",
    "loja",
    "faturamento",
    "arquivo_origem",
    "linha_origem",
]


def validate_data(data: pd.DataFrame) -> None:
    """Valida o DataFrame tratado antes do carregamento.

    Levanta ValueError com todos os problemas encontrados de uma vez.
    """

    erros = []

    ausentes = [coluna for coluna in COLUNAS_OBRIGATORIAS if coluna not in data.columns]

    if ausentes:
        raise ValueError("Colunas obrigatórias ausentes: " + ", ".join(ausentes))

    if data.empty:
        erros.append("DataFrame vazio.")

    for coluna in COLUNAS_SEM_NULO:
        nulos = int(data[coluna].isna().sum())
        if nulos:
            erros.append(f"'{coluna}' possui {nulos} valor(es) nulo(s).")

    if not pd.api.types.is_integer_dtype(data["quantidade"]):
        erros.append("'quantidade' deve ser do tipo inteiro.")

    if data["quantidade"].le(0).any():
        erros.append("'quantidade' deve ser maior que zero.")

    if data["preco_unitario"].le(0).any():
        erros.append("'preco_unitario' deve ser maior que zero.")

    if data["faturamento"].lt(0).any():
        erros.append("'faturamento' não pode ser negativo.")

    ids_duplicados = int(data["id_venda"].duplicated().sum())
    if ids_duplicados:
        erros.append(f"'id_venda' possui {ids_duplicados} duplicidade(s).")

    datas_invalidas = int(data["data_venda"].isna().sum())
    if datas_invalidas:
        erros.append(f"'data_venda' possui {datas_invalidas} valor(es) inválido(s).")

    if erros:
        raise ValueError("Falha na validação dos dados:\n- " + "\n- ".join(erros))

    logger.info(
        f"Validação concluída: {len(data)} registros, "
        f"{data['id_venda'].nunique()} ids únicos."
    )
