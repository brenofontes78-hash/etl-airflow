# Pipeline ETL de Vendas — Python, Apache Airflow e PostgreSQL

[![CI](https://github.com/brenofontes78-hash/etl-airflow/actions/workflows/ci.yml/badge.svg)](https://github.com/brenofontes78-hash/etl-airflow/actions/workflows/ci.yml)
[![Licença: MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-green.svg)](./LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/)

Pipeline de dados que consolida os registros de vendas de três lojas, trata e valida os dados com Pandas e carrega o resultado em PostgreSQL. A orquestração é feita pelo Apache Airflow e a tabela final alimenta um dashboard no Power BI.

> Projeto independente de demonstração técnica. O cenário simula uma operação de varejo e não representa uma implantação em empresa real.

## Sumário

- [Resultados](#resultados)
- [Cenário e objetivo](#cenário-e-objetivo)
- [Arquitetura](#arquitetura)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Stack](#stack)
- [Implementação](#implementação)
- [Modelo de dados](#modelo-de-dados)
- [Como executar](#como-executar)
- [Ambiente com Docker](#ambiente-com-docker)
- [Testes](#testes)
- [Qualidade e CI](#qualidade-e-ci)
- [Decisões de projeto](#decisões-de-projeto)
- [Dashboard](#dashboard)
- [Competências demonstradas](#competências-demonstradas)
- [Licença](#licença)

## Resultados

| Indicador | Resultado |
|---|---:|
| Fontes de dados | 3 arquivos CSV |
| Linhas de origem | 30.000 |
| Linhas após tratamento | **30.000** |
| Duplicatas exatas removidas | 0 |
| IDs únicos (`id_venda`) | 30.000 |
| Vendedores / produtos | 18 / 8 |
| Faturamento total | R$ 72.592.489,11 |
| Unidades vendidas | 72.831 |
| Ticket médio | R$ 2.419,75 |
| Tabela de destino | `vendas_limpas` |
| DAG / task | `vendas_pipeline` / `executar_main` |
| Agendamento | `@daily` |
| Testes automatizados | 31 passando (+1 ignorado sem Airflow local) |
| Cobertura dos módulos do ETL | 100% |
| Banco de dados | PostgreSQL |
| Consumo analítico | Power BI |
| Execução reproduzível | Docker Compose (PostgreSQL + Airflow) |

A execução da task `executar_main` é validada pelo CLI do Airflow e o volume é conferido diretamente no PostgreSQL. Duas execuções consecutivas mantêm exatamente os mesmos totais, o que confirma a idempotência da carga.

## Cenário e objetivo

O projeto simula uma empresa varejista com três unidades comerciais que disponibilizam seus registros de vendas em arquivos CSV separados (`loja_centro.csv`, `loja_norte.csv`, `loja_sul.csv`).

A consolidação manual dificultaria a geração de relatórios e a análise conjunta das lojas. A solução centraliza os dados em uma única tabela e estabelece um fluxo de extração, transformação, validação e carga que sustenta consultas SQL e análises no Power BI.

**Objetivo técnico:** orquestrar um pipeline ETL que integre fontes distintas, padronize os registros, valide a qualidade e disponibilize uma base consolidada para análise.

## Arquitetura

```mermaid
flowchart LR
    subgraph Fontes
        A[loja_centro.csv]
        B[loja_norte.csv]
        C[loja_sul.csv]
    end

    subgraph Orquestração
        D[Apache Airflow<br/>DAG vendas_pipeline<br/>@daily]
        E[Task executar_main]
    end

    subgraph ETL
        F[Extract<br/>a_extract.py]
        G[Transform<br/>b_transform.py]
        H[Validate<br/>d_validate.py]
        I[Load<br/>c_load.py]
    end

    J[(PostgreSQL<br/>vendas_limpas<br/>PK id_venda)]
    K[Power BI]

    A --> F
    B --> F
    C --> F
    D --> E --> F
    F --> G --> H --> I --> J --> K
```

### Fluxo de processamento

1. **Extração:** leitura dos três CSVs, com loja, arquivo de origem e linha de origem identificados.
2. **Transformação:** conversão de data/hora, cálculo de faturamento, padronização de texto e geração de `id_venda`.
3. **Validação:** verificação de colunas, nulos, tipos, valores positivos e unicidade da chave.
4. **Carga:** recriação transacional da tabela `vendas_limpas`, com chave primária, checks e índices.
5. **Disponibilização:** uso da tabela consolidada como fonte de consultas e visualizações no Power BI.

A DAG `vendas_pipeline` aciona a task `executar_main`, que executa o ETL completo.

## Estrutura do repositório

```text
Etl-airflow/
├── .github/
│   └── workflows/
│       └── ci.yml                  # lint, testes e build no GitHub Actions
├── airflow/
│   └── dags/
│       └── vendas_pipeline.py      # DAG de orquestração
├── dashboard/
│   ├── dashboard_vendas.png        # captura do dashboard no Power BI
│   └── consultas_powerbi.sql       # consultas usadas como fonte no Power BI
├── data/
│   ├── raw/
│   │   ├── loja_centro.csv
│   │   ├── loja_norte.csv
│   │   └── loja_sul.csv
│   └── processed/                  # reservado para saídas intermediárias
├── docker/
│   └── postgres/
│       └── init.sql                # cria o banco `vendas` no primeiro start
├── scripts/
│   ├── a_extract.py                # extração
│   ├── b_transform.py              # transformação + id_venda
│   ├── c_load.py                   # carga idempotente + schema
│   ├── d_validate.py               # validação de qualidade
│   ├── main.py                     # coordenação + logging
│   └── logs/pipeline.log           # log de execuções (não versionado)
├── tests/
│   ├── conftest.py
│   ├── test_dag.py                 # análise estática + import opcional da DAG
│   ├── test_extract.py
│   ├── test_main.py
│   ├── test_transform.py
│   ├── test_validate.py
│   ├── test_load.py
│   └── test_pipeline.py
├── .dockerignore
├── .editorconfig
├── .env.example                    # modelo de variáveis de ambiente
├── .gitignore
├── .pre-commit-config.yaml         # hooks de qualidade antes do commit
├── Dockerfile
├── docker-compose.yml              # Airflow + PostgreSQL
├── LICENSE                         # MIT
├── pyproject.toml                  # configuração do ruff e da cobertura
├── pytest.ini
├── requirements.txt                # dependências do ETL (fixadas)
├── requirements-dev.txt            # dependências de teste e lint
└── README.md
```

## Stack

| Tecnologia | Utilização | Versão no ambiente de teste |
|---|---|---|
| Python | Desenvolvimento do pipeline | 3.14 (CI em 3.11 e 3.12) |
| Pandas | Manipulação e transformação dos dados | 3.0.1 |
| Apache Airflow | Orquestração do processo ETL | 3.x (`airflow.sdk`) |
| SQLAlchemy + psycopg2 | Conexão, schema e carga no PostgreSQL | 2.0.48 / 2.9.11 |
| PostgreSQL | Persistência dos dados | 16 (container) / local, porta 5432 |
| Pytest + pytest-cov | Testes automatizados e cobertura | 9.2.0 / 7.1.0 |
| Ruff | Lint e formatação | 0.17.6 |
| Pre-commit | Hooks de qualidade antes do commit | 4.x |
| Docker + Compose | Ambiente reproduzível | — |
| GitHub Actions | Integração contínua | — |
| SQL | Consultas e validação | — |
| Power BI | Análise e visualização | — |

As dependências do ETL e dos testes estão fixadas em `requirements.txt` e `requirements-dev.txt`. O Apache Airflow é instalado separadamente ou vem pronto na imagem Docker.

## Implementação

As responsabilidades do processo são separadas em módulos Python:

| Arquivo | Responsabilidade |
|---|---|
| `a_extract.py` | Lê os `data/raw/*.csv` em ordem, deriva `loja` do nome do arquivo e adiciona `arquivo_origem` e `linha_origem` para rastreabilidade. |
| `b_transform.py` | Converte `data_venda` em timestamp, mantém `data_venda` como data, calcula `faturamento`, padroniza textos e gera `id_venda` por hash SHA-256 do conteúdo. |
| `d_validate.py` | Valida colunas obrigatórias, nulos, tipo de `quantidade`, valores positivos, datas e unicidade de `id_venda`. Interrompe o fluxo antes de qualquer carga inválida. |
| `c_load.py` | Monta a conexão com `URL.create`, recria `vendas_limpas` em transação, aplica tipos e cria PK, checks e índices. |
| `main.py` | Orquestra extração → transformação → validação → carga, com log em arquivo e console. |

O `main.py` também pode ser executado sem Airflow, o que permite testar o ETL localmente.

## Modelo de dados

Os registros consolidados são armazenados na tabela `vendas_limpas`:

| Campo | Tipo no PostgreSQL | Descrição |
|---|---|---|
| `id_venda` | `TEXT` (PK) | Hash SHA-256 determinístico do registro, incluindo o timestamp completo |
| `data_venda` | `DATE` | Data da venda (para análises por dia) |
| `data_hora_venda` | `TIMESTAMP` | Data e hora originais da venda |
| `produto` | `TEXT` | Produto comercializado |
| `categoria` | `TEXT` | Categoria do produto |
| `quantidade` | `INTEGER` | Unidades vendidas |
| `preco_unitario` | `NUMERIC(10,2)` | Preço por unidade |
| `vendedor` | `TEXT` | Responsável pela venda |
| `forma_pagamento` | `TEXT` | Pix, cartão de crédito/débito ou dinheiro |
| `loja` | `TEXT` | Unidade de origem (`Centro`, `Norte`, `Sul`) |
| `faturamento` | `NUMERIC(12,2)` | `preco_unitario × quantidade`, com 2 casas |
| `arquivo_origem` | `TEXT` | Nome do CSV de origem |
| `linha_origem` | `INTEGER` | Linha do registro no CSV (cabeçalho = linha 1) |

O schema é aplicado explicitamente pelo `to_sql` (tipos) e por DDL (PK, checks e índices):

```sql
PRIMARY KEY (id_venda)
CHECK (quantidade > 0)
CHECK (preco_unitario > 0)
INDEX (data_venda)
INDEX (loja)
```

## Como executar

> **Atalho:** para ver o projeto rodando sem instalar Python, Airflow ou PostgreSQL, use o [ambiente com Docker](#ambiente-com-docker).

### Pré-requisitos

- Python 3.11+ (validado em 3.14; o Pandas 3.0 exige 3.11+).
- Apache Airflow 3.x configurado, quando a execução for pela DAG.
- PostgreSQL em execução, com banco e usuário criados.
- Arquivos CSV nos caminhos esperados (`data/raw/`).
- Power BI Desktop (opcional, apenas para o dashboard).

### Configuração do ambiente

Crie o `.env` a partir do modelo e preencha as credenciais:

```bash
cp .env.example .env
```

| Variável | Descrição | Exemplo |
|---|---|---|
| `DB_USER` | Usuário do PostgreSQL | `postgres` |
| `DB_PASSWORD` | Senha do usuário | `sua_senha` |
| `DB_HOST` | Host do banco | `localhost` |
| `DB_PORT` | Porta | `5432` |
| `DB_NAME` | Nome do banco | `meubanco` |

O `.env` fica na raiz do projeto e está no `.gitignore`. Use o `.env.example` como referência e nunca versione credenciais.

Instale as dependências:

```bash
python -m venv .venv
source .venv/bin/activate   # Linux/WSL
pip install -r requirements.txt

# opcional, para rodar os testes
pip install -r requirements-dev.txt
```

O Apache Airflow não está no `requirements.txt` porque costuma ser instalado à parte. A DAG executa o ETL com o mesmo interpretador do Airflow (`sys.executable`); se as dependências estiverem em outro venv, defina `ETL_PYTHON` com o caminho desse interpretador.

### Execução local, sem Airflow

```bash
cd scripts
python main.py
```

O log é gravado em `scripts/logs/pipeline.log` e também exibido no console.

### Execução pelo Airflow

1. Aponte o `dags_folder` do Airflow para a pasta `airflow/dags` do projeto ou copie `vendas_pipeline.py` para a pasta de DAGs configurada.
2. Confirme que a DAG foi reconhecida:

   ```bash
   airflow dags list | grep vendas_pipeline
   ```

3. Execute a task de forma isolada:

   ```bash
   airflow tasks test vendas_pipeline executar_main 2026-09-15
   ```

4. Para execução agendada, ative a DAG:

   ```bash
   airflow dags unpause vendas_pipeline
   ```

A DAG deriva a raiz do projeto de `Path(__file__).resolve().parents[2]`. Se o arquivo for copiado para fora do repositório, defina `ETL_PROJECT_DIR` com o caminho da raiz. Para usar um interpretador diferente do Airflow, defina `ETL_PYTHON`.

A DAG usa `catchup=False` e `max_active_runs=1`, além de `retries=2` com intervalo de 5 minutos. Ativar a DAG não dispara execuções retroativas nem permite execuções concorrentes.

### Validação no PostgreSQL

```sql
SELECT
    COUNT(*)                 AS linhas,
    COUNT(DISTINCT id_venda) AS ids_unicos,
    SUM(quantidade)          AS unidades,
    SUM(faturamento)         AS faturamento
FROM vendas_limpas;
```

Valores esperados para uma carga:

| Métrica | Valor |
|---|---:|
| Linhas | 30.000 |
| IDs únicos | 30.000 |
| `SUM(quantidade)` | 72.831 |
| `SUM(faturamento)` | 72.592.489,11 |

Para conferir as restrições criadas:

```sql
SELECT constraint_name, constraint_type
FROM information_schema.table_constraints
WHERE table_name = 'vendas_limpas';
```

## Ambiente com Docker

O `docker-compose.yml` sobe o PostgreSQL e o Airflow configurados, com as DAGs e o projeto montados como volume:

```bash
docker compose up -d --build
```

| Serviço | Imagem | Função |
|---|---|---|
| `postgres` | `postgres:16-alpine` | Metadados do Airflow + banco `vendas` consumido pelo ETL |
| `airflow` | build local de `apache/airflow:3.3.0-python3.12` | `airflow db migrate && airflow standalone` |

- Airflow: <http://localhost:8080>
- A senha do usuário `admin` é gerada no start e aparece no log do container:

  ```bash
  docker compose logs airflow | grep -i password
  ```

- O ETL enxerga o projeto em `/opt/airflow/project` (variável `ETL_PROJECT_DIR`), então a DAG `vendas_pipeline` roda sem ajustes.
- O banco `vendas` é criado por `docker/postgres/init.sql` na primeira subida do volume.
- As credenciais do Compose vêm de `POSTGRES_USER` / `POSTGRES_PASSWORD` (padrão `etl`/`etl`). Para usar outros valores, defina em um `.env` na raiz — ele está no `.gitignore`.

Comandos úteis:

```bash
docker compose ps                  # status
docker compose logs -f airflow     # acompanhar a subida
docker compose exec airflow python /opt/airflow/project/scripts/main.py   # rodar o ETL direto
docker compose down                # parar (mantém os dados)
docker compose down -v             # parar e apagar os volumes
```

Se a porta 5432 já estiver em uso, altere o mapeamento em `docker-compose.yml` (por exemplo `"5433:5432"`). Dentro da rede do Compose o ETL continua usando `postgres:5432`.

## Testes

A suíte cobre extração, transformação, validação, carga, orquestração e a configuração da DAG:

```bash
python -m pytest
```

Resultado atual: **31 passed, 1 skipped**, com **100% de cobertura** dos módulos em `scripts/`. O teste ignorado importa a DAG pelo Airflow real e roda apenas quando o pacote `airflow` está instalado — no container, ele é executado.

| Arquivo | O que cobre |
|---|---|
| `tests/test_extract.py` | Leitura de múltiplos CSVs, metadados de origem e pasta vazia. |
| `tests/test_transform.py` | Timestamp, faturamento, `id_venda`, duplicata exata e data inválida. |
| `tests/test_validate.py` | Nulos, quantidade/preço inválidos, colunas ausentes, DataFrame vazio, data inválida e `id_venda` duplicado. |
| `tests/test_load.py` | Carga idempotente em SQLite, DataFrame vazio, URL de conexão, DDL no PostgreSQL e erro de conexão. |
| `tests/test_pipeline.py` | Fluxo completo (extração → transformação → validação → carga) em SQLite. |
| `tests/test_main.py` | Ordem das etapas do `main.py` e propagação de erro. |
| `tests/test_dag.py` | Sintaxe, `dag_id`, `schedule`, `catchup`, `max_active_runs`, retentativas e a task `executar_main`. |

O teste de carga usa SQLite em memória, sem tocar no PostgreSQL real. A cobertura é verificada pelo `pytest.ini` e o build falha abaixo de 90%:

```ini
addopts = -q --cov=scripts --cov-report=term-missing --cov-fail-under=90
```

## Qualidade e CI

### Lint e formatação (ruff)

Configurado em `pyproject.toml` com as regras `E`, `F`, `W`, `I` (ordem de imports), `UP` (sintaxe moderna), `B` (bugs comuns), `SIM`, `LOG` (logger por módulo) e `ISC`:

```bash
python -m ruff check .        # lint
python -m ruff format .       # formata
python -m ruff check --fix .  # corrige o que for seguro
```

Os módulos usam `logger = logging.getLogger(__name__)`, com o `basicConfig` centralizado no `main.py`, de modo que cada etapa aparece identificada no log.

### Pre-commit

Instale uma vez e os hooks passam a rodar em todo commit:

```bash
pip install pre-commit
pre-commit install
```

O `.pre-commit-config.yaml` executa `ruff --fix`, `ruff-format`, correção de fim de arquivo e espaços, validação de YAML e bloqueio de arquivos acima de 1 MB.

### CI (GitHub Actions)

O `.github/workflows/ci.yml` roda em push para `main` e em pull requests, com dois jobs:

| Job | Etapas |
|---|---|
| `qualidade` | matriz Python 3.11 e 3.12 → instala `requirements-dev.txt` → `ruff check` → `ruff format --check` → `pytest` |
| `docker` | `docker compose config -q` e `docker build` da imagem |

### Arquivos de apoio

- `.editorconfig` e `.gitattributes`: padronizam indentação, fim de linha (LF) e encoding entre editores e sistemas.
- `.dockerignore`: mantém o contexto de build enxuto.

## Decisões de projeto

### Chave única e deduplicação

Os arquivos de origem somam 30.000 linhas e não possuem duplicatas exatas. A deduplicação não pode usar `data_venda` isoladamente: duas vendas do mesmo produto e vendedor, no mesmo dia e em horários diferentes, seriam tratadas como iguais.

Por isso o pipeline gera `id_venda` como SHA-256 do conteúdo completo, incluindo o timestamp, e deduplica apenas por essa chave. Com isso:

- vendas no mesmo dia em horários diferentes são preservadas;
- apenas duplicatas exatas são removidas (0 na base atual);
- a tabela tem 30.000 linhas e 30.000 IDs únicos;
- a chave é estável entre execuções, independentemente da ordem dos arquivos.

`id_venda` é derivado do conteúdo do registro, não de um identificador da origem. Duas vendas idênticas no mesmo segundo produzem o mesmo hash e uma delas é descartada. Quando a fonte expuser um `id_venda` próprio, ele substitui o hash.

### Validações antes da carga

O módulo `d_validate.py` interrompe o pipeline quando encontra:

- colunas obrigatórias ausentes;
- valores nulos em campos-chave;
- `quantidade` não inteira ou menor/igual a zero;
- `preco_unitario` menor/igual a zero;
- `faturamento` negativo;
- datas inválidas;
- `id_venda` duplicado.

O banco reforça as regras com `PRIMARY KEY` e `CHECK` constraints, evitando que dados inválidos entrem por outro caminho.

### Idempotência da carga

O `c_load.py` usa `if_exists="replace"` dentro de `engine.begin()`:

```python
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
```

No PostgreSQL, `DROP`/`CREATE`/`INSERT` e as restrições acontecem em uma única transação: leitores continuam vendo a versão anterior até o commit e reexecuções não duplicam dados.

A DAG também define `catchup=False`, `max_active_runs=1`, `retries=2` e `retry_delay` de 5 minutos. O carregamento valida DataFrame vazio e variáveis de ambiente ausentes, e a conexão é montada com `sqlalchemy.URL.create` para suportar senhas com caracteres especiais.

### Encoding

Os CSVs estão em UTF-8 e são lidos corretamente pelo Pandas. A exibição de acentos corrompidos no console do Windows é efeito do code page do terminal, não dos dados.

## Dashboard

### Indicadores

| Métrica | Valor |
|---|---:|
| Vendas | 30.000 |
| Unidades vendidas | 72.831 |
| Faturamento total | R$ 72.592.489,11 |
| Ticket médio | R$ 2.419,75 |

![Dashboard de vendas](./dashboard/dashboard_vendas.png)

O painel permite analisar:

- Faturamento por loja.
- Faturamento por categoria.
- Top 5 produtos por faturamento.
- Desempenho dos vendedores.
- Indicadores gerais de vendas.
- Segmentações por loja, vendedor, período e categoria.

No gráfico de faturamento ao longo do tempo, os marcadores indicam o dia acima (verde) ou abaixo (vermelho) de R$ 2,4 mi.

As consultas usadas como fonte estão em [`dashboard/consultas_powerbi.sql`](./dashboard/consultas_powerbi.sql).

O card **"Qtd. de Vendas"** apresenta `SUM(quantidade)`, ou seja, unidades vendidas. A contagem de vendas é `COUNT(*)`; o rótulo correto para o card é "Unidades vendidas".

## Competências demonstradas

- Desenvolvimento de pipelines ETL com Python.
- Manipulação de dados com Pandas.
- Orquestração de processos com Apache Airflow.
- Modelagem e persistência em PostgreSQL com chave primária, checks e índices.
- Validação de qualidade de dados e fail-fast.
- Carga idempotente e diagnóstico de duplicação.
- Testes automatizados com Pytest e cobertura monitorada.
- Lint, formatação e hooks de pré-commit com Ruff.
- Containerização com Docker Compose e integração contínua no GitHub Actions.
- Consultas e validação de dados com SQL.
- Integração entre banco de dados e Power BI.
- Documentação de decisões técnicas.

## Licença

Distribuído sob a licença MIT. Consulte [`LICENSE`](./LICENSE).

© 2026 Breno Fontes.
