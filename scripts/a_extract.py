import logging
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_RAW_DIR = PROJECT_ROOT / "data" / "raw"


def extract_data(pasta: Path | None = None) -> pd.DataFrame:

    pasta = Path(pasta) if pasta is not None else DATA_RAW_DIR

    arquivos = sorted(pasta.glob("*.csv"))

    if not arquivos:
        raise FileNotFoundError(f"Nenhum arquivo CSV encontrado em {pasta}")

    dataframes = []

    for arquivo in arquivos:
        df = pd.read_csv(arquivo)

        loja = arquivo.stem.replace("loja_", "")

        df["loja"] = loja
        df["arquivo_origem"] = arquivo.name
        df["linha_origem"] = range(2, len(df) + 2)

        logger.info(f"Arquivo lido: {arquivo.name} ({len(df)} linhas)")

        dataframes.append(df)

    data = pd.concat(dataframes, ignore_index=True)

    logger.info(f"Extração concluída. Total de linhas: {len(data)}")

    return data
