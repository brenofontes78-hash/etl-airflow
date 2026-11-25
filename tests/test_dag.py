"""Testes da DAG.

A maior parte roda sem Airflow instalado (análise estática do arquivo). O teste
de importação real só executa quando o Airflow está disponível no ambiente.
"""

import ast
from pathlib import Path

import pytest

DAG_PATH = (
    Path(__file__).resolve().parents[1] / "airflow" / "dags" / "vendas_pipeline.py"
)


def ler_fonte() -> str:
    return DAG_PATH.read_text(encoding="utf-8")


def kwargs_dag() -> dict[str, ast.expr]:
    arvore = ast.parse(ler_fonte())

    for no in ast.walk(arvore):
        if isinstance(no, ast.Call) and getattr(no.func, "id", None) == "DAG":
            return {kw.arg: kw.value for kw in no.keywords}

    raise AssertionError("Chamada DAG(...) não encontrada no arquivo da DAG")


def valor(kwargs: dict[str, ast.expr], nome: str):
    assert nome in kwargs, f"Argumento '{nome}' não definido na DAG"
    return ast.literal_eval(kwargs[nome])


def test_arquivo_da_dag_existe():
    assert DAG_PATH.is_file()


def test_dag_compila_sem_erro_de_sintaxe():
    compile(ler_fonte(), str(DAG_PATH), "exec")


def test_dag_usa_configuracao_esperada():
    kwargs = kwargs_dag()

    assert valor(kwargs, "dag_id") == "vendas_pipeline"
    assert valor(kwargs, "schedule") == "@daily"
    assert valor(kwargs, "catchup") is False
    assert valor(kwargs, "max_active_runs") == 1


def test_dag_define_retentativas():
    arvore = ast.parse(ler_fonte())

    for no in arvore.body:
        if isinstance(no, ast.Assign) and any(
            getattr(alvo, "id", None) == "default_args" for alvo in no.targets
        ):
            chaves = {chave.value for chave in no.value.keys}
            assert "retries" in chaves
            assert "retry_delay" in chaves
            return

    raise AssertionError("default_args não encontrado na DAG")


def test_dag_declara_a_task_do_pipeline():
    arvore = ast.parse(ler_fonte())

    for no in ast.walk(arvore):
        if (
            isinstance(no, ast.Call)
            and getattr(no.func, "id", None) == "PythonOperator"
        ):
            argumentos = {kw.arg: kw.value for kw in no.keywords}
            if ast.literal_eval(argumentos["task_id"]) == "executar_main":
                return

    raise AssertionError("Task 'executar_main' não encontrada na DAG")


def test_dag_e_importada_pelo_airflow_quando_disponivel():
    airflow = pytest.importorskip("airflow")

    if not hasattr(airflow, "__version__"):
        pytest.skip("O pacote 'airflow' encontrado é a pasta do projeto, não o Airflow")

    from airflow.models import DagBag

    dag_bag = DagBag(dag_folder=str(DAG_PATH.parent), include_examples=False)

    assert dag_bag.import_errors == {}
    assert "vendas_pipeline" in dag_bag.dag_ids
