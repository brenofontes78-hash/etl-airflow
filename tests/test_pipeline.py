import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from a_extract import extract_data
from b_transform import transform_data
from c_load import load_data
from d_validate import validate_data

COLUNAS = [
    "data_venda",
    "produto",
    "categoria",
    "quantidade",
    "preco_unitario",
    "vendedor",
    "forma_pagamento",
]


def test_pipeline_ponta_a_ponta(tmp_path):

    pd.DataFrame(
        [
            ["2026-08-01 10:00:00", "Mouse", "Periféricos", 2, 100.0, "Ana", "Pix"],
            ["2026-08-01 10:05:00", "Teclado", "Periféricos", 1, 200.0, "Ana", "Pix"],
        ],
        columns=COLUNAS,
    ).to_csv(tmp_path / "loja_centro.csv", index=False)

    pd.DataFrame(
        [
            ["2026-08-01 11:00:00", "SSD", "Armazenamento", 1, 300.0, "Bruno", "Pix"],
        ],
        columns=COLUNAS,
    ).to_csv(tmp_path / "loja_sul.csv", index=False)

    data = extract_data(tmp_path)
    data = transform_data(data)
    validate_data(data)

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    load_data(data, engine=engine)
    load_data(data, engine=engine)

    with engine.connect() as conexao:
        resultado = conexao.execute(
            text(
                "select count(*), sum(quantidade), sum(faturamento) from vendas_limpas"
            )
        ).fetchone()

    assert resultado[0] == 3
    assert resultado[1] == 4
    assert float(resultado[2]) == 700.0

    engine.dispose()
