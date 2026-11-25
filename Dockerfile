FROM apache/airflow:3.3.0-python3.12

# Dependências do ETL (Pandas, SQLAlchemy, psycopg2, python-dotenv).
# O Airflow já vem instalado na imagem base.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
