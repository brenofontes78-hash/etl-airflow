import pandas as pd

from a_extract import extract_data

COLUNAS = [
    "data_venda",
    "produto",
    "categoria",
    "quantidade",
    "preco_unitario",
    "vendedor",
    "forma_pagamento",
]


def criar_csv(caminho, linhas):
    pd.DataFrame(linhas, columns=COLUNAS).to_csv(caminho, index=False)


def test_extract_le_todos_os_csvs_e_adiciona_metadados(tmp_path):

    criar_csv(
        tmp_path / "loja_centro.csv",
        [
            ["2026-08-01 10:00:00", "Mouse", "Periféricos", 1, 100.0, "Ana", "Pix"],
            ["2026-08-01 10:01:00", "Teclado", "Periféricos", 2, 50.0, "Ana", "Pix"],
        ],
    )
    criar_csv(
        tmp_path / "loja_sul.csv",
        [
            ["2026-08-01 11:00:00", "SSD", "Armazenamento", 1, 300.0, "Bruno", "Pix"],
        ],
    )

    data = extract_data(tmp_path)

    assert len(data) == 3
    assert set(data["loja"]) == {"centro", "sul"}
    assert list(data["arquivo_origem"]) == [
        "loja_centro.csv",
        "loja_centro.csv",
        "loja_sul.csv",
    ]
    assert list(data["linha_origem"]) == [2, 3, 2]


def test_extract_falha_quando_nao_ha_csv(tmp_path):
    import pytest

    with pytest.raises(FileNotFoundError):
        extract_data(tmp_path)
