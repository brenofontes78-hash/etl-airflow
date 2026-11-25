import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

# Raiz do projeto: .../Etl-airflow
# parents[0] = dags, parents[1] = airflow, parents[2] = raiz
PROJECT_DIR = Path(
    os.getenv("ETL_PROJECT_DIR") or Path(__file__).resolve().parents[2]
).resolve()

SCRIPTS_DIR = PROJECT_DIR / "scripts"
MAIN_SCRIPT = SCRIPTS_DIR / "main.py"

# Permite apontar para outro interpretador (ex.: venv exclusivo do ETL).
PYTHON_BIN = os.getenv("ETL_PYTHON") or sys.executable


def executar_main():
    if not MAIN_SCRIPT.is_file():
        raise FileNotFoundError(
            f"main.py não encontrado em {MAIN_SCRIPT}. "
            "Defina a variável ETL_PROJECT_DIR com a raiz do projeto."
        )

    subprocess.run([PYTHON_BIN, str(MAIN_SCRIPT)], cwd=str(SCRIPTS_DIR), check=True)


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

DOC_MD = """
### Pipeline de vendas

Executa o ETL diário de vendas: CSV -> transformação -> validação -> PostgreSQL.

- Extrai os arquivos de `data/raw/`
- Gera `id_venda` e valida a qualidade dos dados
- Recria `vendas_limpas` de forma transacional e idempotente
- Agenda diária (`@daily`), sem catchup e sem execuções concorrentes
"""


with DAG(
    dag_id="vendas_pipeline",
    description="ETL diário de vendas: CSV -> PostgreSQL",
    doc_md=DOC_MD,
    schedule="@daily",
    start_date=datetime(2026, 9, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=default_args,
    tags=["etl", "vendas", "postgres"],
) as dag:
    executar_pipeline = PythonOperator(
        task_id="executar_main",
        python_callable=executar_main,
    )
