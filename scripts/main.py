import logging
from pathlib import Path

from a_extract import extract_data
from b_transform import transform_data
from c_load import load_data
from d_validate import validate_data

logger = logging.getLogger(__name__)

LOGS_DIR = Path(__file__).resolve().parent / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOGS_DIR / "pipeline.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def main():

    try:
        logger.info("Iniciando pipeline.")

        logger.info("Iniciando extração.")
        data = extract_data()
        logger.info("Extração concluída.")

        logger.info("Iniciando transformação.")
        data = transform_data(data)
        logger.info("Transformação concluída.")

        logger.info("Iniciando validação.")
        validate_data(data)
        logger.info("Validação concluída.")

        logger.info("Iniciando carregamento.")
        load_data(data)
        logger.info("Carregamento concluído.")

        logger.info("Pipeline executado com sucesso.")

    except Exception:
        logger.exception("Erro durante a execução do pipeline.")
        raise


if __name__ == "__main__":
    main()
