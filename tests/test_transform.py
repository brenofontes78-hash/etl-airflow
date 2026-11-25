import datetime

import pandas as pd
import pytest

from b_transform import transform_data


def criar_dataframe():

    return pd.DataFrame(
        {
            "data_venda": [
                "2026-08-13 05:02:48",
                "2026-08-13 11:32:20",
                "2026-08-13 11:32:20",
            ],
            "produto": [" Teclado ", "Teclado", "Teclado"],
            "categoria": ["Periféricos"] * 3,
            "quantidade": [2, 2, 2],
            "preco_unitario": [446.83, 446.83, 446.83],
            "vendedor": ["Juliana Alves"] * 3,
            "forma_pagamento": ["Cartão de Crédito"] * 3,
            "loja": ["norte"] * 3,
            "arquivo_origem": ["loja_norte.csv"] * 3,
            "linha_origem": [2, 3, 3],
        }
    )


def test_transform_preserva_vendas_do_mesmo_dia_em_horarios_diferentes():

    data = transform_data(criar_dataframe())

    # A primeira e a segunda linha diferem no horário: são vendas distintas.
    # A terceira é duplicata exata da segunda.
    assert len(data) == 2
    assert data["id_venda"].is_unique
    assert list(data["data_hora_venda"].dt.hour) == [5, 11]


def test_transform_gera_tipos_e_faturamento():

    data = transform_data(criar_dataframe())

    assert data["data_venda"].iloc[0] == datetime.date(2026, 8, 13)
    assert isinstance(data["data_hora_venda"].iloc[0], pd.Timestamp)
    assert data["faturamento"].iloc[0] == 893.66
    assert data["produto"].iloc[0] == "Teclado"
    assert data["loja"].iloc[0] == "Norte"
    assert data["id_venda"].str.len().eq(64).all()


def test_transform_falha_com_data_invalida():

    df = criar_dataframe()
    df.loc[0, "data_venda"] = "data-invalida"

    with pytest.raises(ValueError, match="data_venda inválida"):
        transform_data(df)


def test_transform_remove_apenas_duplicatas_exatas():

    df = criar_dataframe()
    df.loc[2, "data_venda"] = df.loc[1, "data_venda"]

    data = transform_data(df)

    assert len(data) == 2
    assert data["id_venda"].nunique() == 2
