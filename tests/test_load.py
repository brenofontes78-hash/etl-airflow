from types import SimpleNamespace

import pandas as pd
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

import c_load
from b_transform import transform_data
from c_load import RESTRICOES_POSTGRESQL, load_data, montar_url_conexao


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


def criar_engine_sqlite():
    return create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )


def contar_linhas(engine):
    with engine.connect() as conexao:
        return conexao.execute(text("select count(*) from vendas_limpas")).scalar()


def test_load_e_idempotente_no_sqlite():

    engine = criar_engine_sqlite()
    data = dataframe_valido()

    load_data(data, engine=engine)
    assert contar_linhas(engine) == 2

    load_data(data, engine=engine)
    assert contar_linhas(engine) == 2

    engine.dispose()


def test_load_rejeita_dataframe_vazio():

    with pytest.raises(ValueError, match="vazio"):
        load_data(pd.DataFrame())


def test_montar_url_conexao_falha_sem_variaveis(monkeypatch):

    for nome in ("DB_USER", "DB_PASSWORD", "DB_HOST", "DB_PORT", "DB_NAME"):
        monkeypatch.delenv(nome, raising=False)

    with pytest.raises(RuntimeError, match="ausentes"):
        montar_url_conexao()


def test_montar_url_conexao_monta_url_do_postgres(monkeypatch):

    monkeypatch.setenv("DB_USER", "usuario")
    monkeypatch.setenv("DB_PASSWORD", "senha@com:caracteres/especiais")
    monkeypatch.setenv("DB_HOST", "localhost")
    monkeypatch.setenv("DB_PORT", "5432")
    monkeypatch.setenv("DB_NAME", "meubanco")

    url = montar_url_conexao()

    assert url.drivername == "postgresql+psycopg2"
    assert url.username == "usuario"
    assert url.password == "senha@com:caracteres/especiais"
    assert url.database == "meubanco"


class EngineFalsa:
    """Engine mínima para exercitar caminhos sem banco real."""

    def __init__(self, dialeto: str, falhar_ao_iniciar: bool = False):
        self.dialect = SimpleNamespace(name=dialeto)
        self.falhar_ao_iniciar = falhar_ao_iniciar
        self.comandos = []
        self.descartada = False

    def begin(self):
        if self.falhar_ao_iniciar:
            raise RuntimeError("falha simulada na conexão")
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, comando):
        self.comandos.append(str(comando))

    def dispose(self):
        self.descartada = True


def test_load_aplica_restricoes_no_postgres(monkeypatch):

    monkeypatch.setattr(pd.DataFrame, "to_sql", lambda *args, **kwargs: None)
    engine = EngineFalsa("postgresql")

    load_data(dataframe_valido(), engine=engine)

    assert len(engine.comandos) == len(RESTRICOES_POSTGRESQL)
    assert "PRIMARY KEY" in engine.comandos[0]


def test_load_propaga_erro_do_banco(monkeypatch):

    engine = EngineFalsa("sqlite", falhar_ao_iniciar=True)

    with pytest.raises(RuntimeError, match="falha simulada"):
        load_data(dataframe_valido(), engine=engine)


def test_load_cria_e_descarta_engine_proprio(monkeypatch):

    engine = EngineFalsa("sqlite")
    monkeypatch.setattr(c_load, "montar_url_conexao", lambda: "sqlite://")
    monkeypatch.setattr(c_load, "create_engine", lambda *args, **kwargs: engine)
    monkeypatch.setattr(pd.DataFrame, "to_sql", lambda *args, **kwargs: None)

    load_data(dataframe_valido())

    assert engine.descartada is True
