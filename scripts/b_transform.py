import hashlib
import logging

import pandas as pd

logger = logging.getLogger(__name__)

COLUNAS_TEXTO = [
    "produto",
    "categoria",
    "vendedor",
    "forma_pagamento",
    "loja",
]

COLUNAS_ID = [
    "data_hora_venda",
    "produto",
    "categoria",
    "quantidade",
    "preco_unitario",
    "vendedor",
    "forma_pagamento",
    "loja",
]

COLUNAS_FINAIS = [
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


def gerar_id_venda(data: pd.DataFrame) -> pd.Series:
    """Gera uma chave determinística a partir do conteúdo do registro.

    O hash usa o timestamp completo, então duas vendas iguais no mesmo dia,
    mas em horários diferentes, recebem ids diferentes.
    """

    chave = data[COLUNAS_ID].astype(str).agg("|".join, axis=1)

    return chave.map(lambda valor: hashlib.sha256(valor.encode("utf-8")).hexdigest())


def transform_data(data: pd.DataFrame) -> pd.DataFrame:

    logger.info("Iniciando transformação dos dados.")

    data = data.copy()

    data["data_hora_venda"] = pd.to_datetime(
        data["data_venda"], format="%Y-%m-%d %H:%M:%S", errors="coerce"
    )

    datas_invalidas = int(data["data_hora_venda"].isna().sum())

    if datas_invalidas:
        raise ValueError(
            f"{datas_invalidas} registro(s) com data_venda inválida. "
            "Verifique o formato esperado: YYYY-MM-DD HH:MM:SS."
        )

    logger.info("Coluna data_hora_venda convertida.")

    data["data_venda"] = data["data_hora_venda"].dt.date

    data["faturamento"] = (data["preco_unitario"] * data["quantidade"]).round(2)

    logger.info("Coluna faturamento criada.")

    for coluna in COLUNAS_TEXTO:
        data[coluna] = data[coluna].str.strip()

    data["loja"] = data["loja"].str.capitalize()

    logger.info("Colunas de texto padronizadas.")

    data["id_venda"] = gerar_id_venda(data)

    registros_antes = len(data)
    data = data.drop_duplicates(subset=["id_venda"]).reset_index(drop=True)
    registros_depois = len(data)

    logger.info(f"Duplicatas exatas removidas: {registros_antes - registros_depois}")

    data = data[COLUNAS_FINAIS]

    logger.info(f"Transformação concluída. Total de registros: {len(data)}")

    return data
