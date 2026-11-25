import pandas as pd
import pytest

from b_transform import transform_data
from d_validate import validate_data


def dataframe_valido():

    df = pd.DataFrame(
        {
            "data_venda": ["2026-08-13 05:02:48", "2026-08-13 11:32:20"],
            "produto": ["Teclado", "Mouse"],
            "categoria": ["Periféricos", "Periféricos"],
            "quantidade": [2, 1],
            "preco_unitario": [446.83, 100.0],
            "vendedor": ["Juliana Alves", "Ana Silva"],
            "forma_pagamento": ["Cartão de Crédito", "Pix"],
            "loja": ["norte", "sul"],
            "arquivo_origem": ["loja_norte.csv", "loja_sul.csv"],
            "linha_origem": [2, 2],
        }
    )

    return transform_data(df)


def test_validate_aceita_dataframe_valido():

    validate_data(dataframe_valido())


def test_validate_rejeita_quantidade_nao_positiva():

    df = dataframe_valido()
    df.loc[0, "quantidade"] = 0

    with pytest.raises(ValueError, match="quantidade"):
        validate_data(df)


def test_validate_rejeita_preco_nao_positivo():

    df = dataframe_valido()
    df.loc[0, "preco_unitario"] = 0

    with pytest.raises(ValueError, match="preco_unitario"):
        validate_data(df)


def test_validate_rejeita_nulo_em_coluna_obrigatoria():

    df = dataframe_valido()
    df.loc[0, "produto"] = None

    with pytest.raises(ValueError, match="produto"):
        validate_data(df)


def test_validate_rejeita_quantidade_nula():

    df = dataframe_valido()
    df.loc[0, "quantidade"] = None

    with pytest.raises(ValueError, match="quantidade"):
        validate_data(df)


def test_validate_rejeita_coluna_obrigatoria_ausente():

    df = dataframe_valido().drop(columns=["produto"])

    with pytest.raises(ValueError, match="ausentes"):
        validate_data(df)


def test_validate_rejeita_dataframe_vazio():

    with pytest.raises(ValueError, match="vazio"):
        validate_data(dataframe_valido().iloc[0:0])


def test_validate_rejeita_faturamento_negativo():

    df = dataframe_valido()
    df.loc[0, "faturamento"] = -10.0

    with pytest.raises(ValueError, match="faturamento"):
        validate_data(df)


def test_validate_rejeita_data_invalida():

    df = dataframe_valido()
    df["data_venda"] = df["data_venda"].astype(object)
    df.loc[0, "data_venda"] = None

    with pytest.raises(ValueError, match="inválido"):
        validate_data(df)


def test_validate_rejeita_id_duplicado():

    df = dataframe_valido()
    df.loc[1, "id_venda"] = df.loc[0, "id_venda"]

    with pytest.raises(ValueError, match="id_venda"):
        validate_data(df)
