import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import Date, DateTime, Integer, Numeric, Text, create_engine, text
from sqlalchemy.engine import URL

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")

VARIAVEIS_OBRIGATORIAS = (
    "DB_USER",
    "DB_PASSWORD",
    "DB_HOST",
    "DB_PORT",
    "DB_NAME",
)

COLUNAS_TIPOS = {
    "id_venda": Text(),
    "data_venda": Date(),
    "data_hora_venda": DateTime(),
    "produto": Text(),
    "categoria": Text(),
    "quantidade": Integer(),
    "preco_unitario": Numeric(10, 2),
    "vendedor": Text(),
    "forma_pagamento": Text(),
    "loja": Text(),
    "faturamento": Numeric(12, 2),
    "arquivo_origem": Text(),
    "linha_origem": Integer(),
}

RESTRICOES_POSTGRESQL = (
    (
        "ALTER TABLE vendas_limpas "
        "ADD CONSTRAINT pk_vendas_limpas PRIMARY KEY (id_venda)"
    ),
    (
        "ALTER TABLE vendas_limpas "
        "ADD CONSTRAINT chk_vendas_quantidade CHECK (quantidade > 0)"
    ),
    (
        "ALTER TABLE vendas_limpas "
        "ADD CONSTRAINT chk_vendas_preco CHECK (preco_unitario > 0)"
    ),
    "CREATE INDEX idx_vendas_data ON vendas_limpas (data_venda)",
    "CREATE INDEX idx_vendas_loja ON vendas_limpas (loja)",
)


def montar_url_conexao() -> URL:
    """Monta a URL do PostgreSQL a partir do .env, sem interpolar a senha."""

    ausentes = [nome for nome in VARIAVEIS_OBRIGATORIAS if not os.getenv(nome)]

    if ausentes:
        raise RuntimeError(
            "Variáveis de ambiente ausentes no .env: " + ", ".join(ausentes)
        )

    return URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT")),
        database=os.getenv("DB_NAME"),
    )


def load_data(data, engine=None):

    if data is None or data.empty:
        raise ValueError("DataFrame vazio: não há dados para carregar.")

    engine_proprio = engine is None

    if engine_proprio:
        engine = create_engine(montar_url_conexao(), pool_pre_ping=True)

    try:
        # "replace" recria a tabela dentro de uma única transação.
        # Assim, reexecuções não duplicam dados (carga idempotente).
        with engine.begin() as conexao:
            data.to_sql(
                name="vendas_limpas",
                con=conexao,
                if_exists="replace",
                index=False,
                chunksize=1000,
                dtype=COLUNAS_TIPOS,
            )

            if engine.dialect.name == "postgresql":
                for comando in RESTRICOES_POSTGRESQL:
                    conexao.execute(text(comando))

        logger.info(
            f"Carregamento concluído no banco de dados. Linhas inseridas: {len(data)}"
        )

    except Exception as e:
        logger.error(f"Erro no carregamento do banco de dados: {e}")
        raise

    finally:
        if engine_proprio:
            engine.dispose()
