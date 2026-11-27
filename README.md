# Pipeline ETL de Vendas — Python, Apache Airflow e PostgreSQL

[![CI](https://github.com/brenofontes78-hash/etl-airflow/actions/workflows/ci.yml/badge.svg)](https://github.com/brenofontes78-hash/etl-airflow/actions/workflows/ci.yml)
[![Licença: MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-green.svg)](./LICENSE)

Pipeline de dados em Python que consolida os registros de vendas de três lojas (arquivos CSV), trata os dados com Pandas, valida a qualidade e carrega o resultado em uma tabela PostgreSQL. A orquestração é feita pelo Apache Airflow e a tabela final alimenta um dashboard no Power BI.

> **Projeto independente de demonstração técnica para portfólio.** O cenário simula uma operação de varejo; não representa uma implantação em empresa real.

## Sumário

- [Resultado](#resultado)
- [Cenário e objetivo](#cenário-e-objetivo)
- [Arquitetura](#arquitetura)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Tecnologias](#tecnologias)
- [Implementação](#implementação)
- [Modelo de dados](#modelo-de-dados)
- [Como executar](#como-executar)
- [Ambiente reproduzível com Docker](#ambiente-reproduzível-com-docker)
- [Testes automatizados](#testes-automatizados)
- [Qualidade de código e CI](#qualidade-de-código-e-ci)
- [Qualidade dos dados e decisões técnicas](#qualidade-dos-dados-e-decisões-técnicas)
- [Idempotência e estado atual da tabela](#idempotência-e-estado-atual-da-tabela)
- [Dashboard](#dashboard)
- [Limitações e próximos passos](#limitações-e-próximos-passos)
- [Competências demonstradas](#competências-demonstradas)

## Resultado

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
| Testes automatizados | 31 passando (+1 ignorado por falta de Airflow local) |
| Cobertura dos módulos do ETL | 100% |
| Banco de dados | PostgreSQL |
| Consumo analítico | Power BI |
| Execução reproduzível | Docker Compose (Postgres + Airflow) |

A execução da task `executar_main` foi validada pelo CLI do Airflow e o volume foi conferido diretamente no PostgreSQL. Duas execuções consecutivas mantiveram exatamente os mesmos totais, confirmando a idempotência da carga.

> **Correção aplicada:** o carregamento original usava `if_exists="append"` e acumulou 89.997 linhas em 3 execuções. Hoje a carga é transacional e idempotente (`replace`), a tabela tem 30.000 linhas e o pipeline possui chave única, validações e testes. A captura do dashboard é anterior à correção e ainda mostra os totais triplicados; veja [Dashboard](#dashboard).

## Cenário e objetivo

O projeto simula uma empresa varejista com três unidades comerciais que disponibilizam seus registros de vendas em arquivos CSV separados (`loja_centro.csv`, `loja_norte.csv`, `loja_sul.csv`).

A consolidação manual dos arquivos dificultaria a geração de relatórios e a análise conjunta dos resultados das lojas. A solução centraliza os dados em uma única tabela, estabelecendo um fluxo de extração, transformação, validação e carregamento que permite utilizar as informações em consultas SQL e análises no Power BI.

**Objetivo técnico:** desenvolver e orquestrar um pipeline ETL que integre diferentes fontes de dados, padronize os registros, valide a qualidade e disponibilize uma base consolidada para análise.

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
4. **Carregamento:** recriação transacional da tabela `vendas_limpas`, com chave primária, checks e índices.
5. **Disponibilização:** uso da tabela consolidada como fonte de consultas e visualizações no Power BI.

O Apache Airflow orquestra o processo por meio da DAG `vendas_pipeline`, que aciona a task `executar_main`.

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
├── CHANGELOG.md
├── Dockerfile
├── docker-compose.yml              # Airflow + PostgreSQL
├── LICENSE                         # MIT
├── pyproject.toml                  # configuração do ruff e da cobertura
├── pytest.ini
├── requirements.txt                # dependências do ETL (fixadas)
├── requirements-dev.txt            # dependências de teste e lint
└── README.md
```

## Tecnologias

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

As dependências do ETL e dos testes estão fixadas em `requirements.txt` e `requirements-dev.txt`. O Apache Airflow é instalado separadamente — ou vem pronto na imagem Docker.

## Implementação

As responsabilidades do processo foram separadas em módulos Python:

| Arquivo | Responsabilidade |
|---|---|
| `a_extract.py` | Lê os `data/raw/*.csv` em ordem, deriva `loja` do nome do arquivo e adiciona `arquivo_origem` e `linha_origem` para rastreabilidade. |
| `b_transform.py` | Converte `data_venda` em timestamp, mantém `data_venda` como data, calcula `faturamento`, padroniza textos e gera `id_venda` por hash SHA-256 do conteúdo. |
| `d_validate.py` | Valida colunas obrigatórias, nulos, tipo de `quantidade`, valores positivos, datas e unicidade de `id_venda`. Falha antes de qualquer carga inválida. |
| `c_load.py` | Monta a conexão com `URL.create`, recria `vendas_limpas` em transação, aplica tipos e cria PK, checks e índices. |
| `main.py` | Orquestra extração → transformação → validação → carga, com log em arquivo e console. |

A separação facilita a manutenção e deixa explícita a responsabilidade de cada etapa. O `main.py` também pode ser executado sem Airflow, o que ajuda no desenvolvimento local.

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

> **Atalho:** se você só quer ver o projeto rodando, pule direto para [Ambiente reproduzível com Docker](#ambiente-reproduzível-com-docker) — é um comando e não exige Python, Airflow ou PostgreSQL instalados.

### Pré-requisitos

- Python 3.11+ (validado em 3.14; o Pandas 3.0 exige 3.11+).
- Apache Airflow 3.x configurado.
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

O `.env` deve ficar na raiz do projeto e já está no `.gitignore`. Nunca versione esse arquivo: use o `.env.example` como referência.

Instale as dependências:

```bash
python -m venv .venv
source .venv/bin/activate   # Linux/WSL
pip install -r requirements.txt

# opcional, para rodar os testes
pip install -r requirements-dev.txt
```

> O Apache Airflow não está no `requirements.txt` porque costuma ser instalado à parte. A DAG executa o ETL com o mesmo interpretador do Airflow (`sys.executable`); se as dependências estiverem em outro venv, defina `ETL_PYTHON` com o caminho desse interpretador.

### Opção A — execução local, sem Airflow

```bash
cd scripts
python main.py
```

O log é gravado em `scripts/logs/pipeline.log` e também exibido no console.

### Opção B — execução pelo Airflow

1. Aponte o `dags_folder` do Airflow para a pasta `airflow/dags` do projeto (ou copie `vendas_pipeline.py` para a pasta de DAGs configurada).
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

> **Caminho do projeto:** a DAG deriva a raiz de `Path(__file__).resolve().parents[2]`. Se o arquivo for copiado para fora do repositório, defina `ETL_PROJECT_DIR` com o caminho da raiz. Para usar um interpretador diferente do Airflow, defina `ETL_PYTHON`.

> **`catchup` desativado:** a DAG usa `catchup=False` e `max_active_runs=1`, além de `retries=2` com intervalo de 5 minutos. Assim, ativar a DAG não dispara o histórico desde `2026-09-01` nem execuções concorrentes.

### Validação no PostgreSQL

```sql
SELECT
    COUNT(*)                 AS linhas,
    COUNT(DISTINCT id_venda) AS ids_unicos,
    SUM(quantidade)          AS unidades,
    SUM(faturamento)         AS faturamento
FROM vendas_limpas;
```

Valores esperados para **uma carga**:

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

## Ambiente reproduzível com Docker

O `docker-compose.yml` sobe o PostgreSQL e o Airflow já configurados, com as DAGs e o projeto montados como volume. É a forma mais rápida de rodar tudo do zero:

```bash
docker compose up -d --build
```

O que acontece:

| Serviço | Imagem | Função |
|---|---|---|
| `postgres` | `postgres:16-alpine` | Metadados do Airflow + banco `vendas` consumido pelo ETL |
| `airflow` | build local de `apache/airflow:3.3.0-python3.12` | `airflow db migrate && airflow standalone` |

- Airflow: <http://localhost:8080>
- A senha do usuário `admin` é gerada no start; aparece no log do container:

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

> O container não foi executado nesta máquina (Docker não instalado no ambiente de desenvolvimento). O job `docker` da CI valida `docker compose config` e o build da imagem a cada push.
>
> **Porta 5432 ocupada:** se você já tem um PostgreSQL local rodando, mude o mapeamento em `docker-compose.yml` (por exemplo `"5433:5432"`). Dentro da rede do Compose o ETL continua usando `postgres:5432`.

## Testes automatizados

A suíte cobre extração, transformação, validação, carga, orquestração e a configuração da DAG:

```bash
python -m pytest
```

Resultado atual: **31 passed, 1 skipped**, com **100% de cobertura** dos módulos em `scripts/`. O teste ignorado é o de importação real da DAG pelo Airflow, que só roda quando o pacote `airflow` está instalado (na CI ele é pulado; no container, roda).

| Arquivo | O que cobre |
|---|---|
| `tests/test_extract.py` | Leitura de múltiplos CSVs, metadados de origem e pasta vazia. |
| `tests/test_transform.py` | Timestamp, faturamento, `id_venda`, duplicata exata e data inválida. |
| `tests/test_validate.py` | Nulos, quantidade/preço inválidos, colunas ausentes, DataFrame vazio, data inválida e `id_venda` duplicado. |
| `tests/test_load.py` | Carga idempotente em SQLite, DataFrame vazio, URL de conexão, DDL no PostgreSQL e erro de conexão. |
| `tests/test_pipeline.py` | Fluxo completo (extração → transformação → validação → carga) em SQLite. |
| `tests/test_main.py` | Ordem das etapas do `main.py` e propagação de erro. |
| `tests/test_dag.py` | Sintaxe, `dag_id`, `schedule`, `catchup`, `max_active_runs`, retentativas e a task `executar_main`. |

O teste de carga usa SQLite em memória, sem tocar no PostgreSQL real. A cobertura é verificada pelo `pytest.ini` e o build falha se cair abaixo de 90%:

```ini
addopts = -q --cov=scripts --cov-report=term-missing --cov-fail-under=90
```

## Qualidade de código e CI

### Lint e formatação (ruff)

Configurado em `pyproject.toml` com as regras `E`, `F`, `W`, `I` (ordem de imports), `UP` (sintaxe moderna), `B` (bugs comuns), `SIM`, `LOG` (logger por módulo) e `ISC`:

```bash
python -m ruff check .        # lint
python -m ruff format .       # formata
python -m ruff check --fix .  # corrige o que for seguro
```

Os módulos usam `logger = logging.getLogger(__name__)`, com o `basicConfig` centralizado no `main.py` — assim cada etapa aparece identificada no log.

### Pre-commit

Instale uma vez e os hooks passam a rodar em todo commit:

```bash
pip install pre-commit
pre-commit install
```

`.pre-commit-config.yaml` executa `ruff --fix`, `ruff-format`, correção de fim de arquivo/espaços, validação de YAML e bloqueio de arquivos acima de 1 MB.

### CI (GitHub Actions)

`.github/workflows/ci.yml` roda em push para `main` e em pull requests, com dois jobs:

| Job | Etapas |
|---|---|
| `qualidade` | matriz Python 3.11 e 3.12 → instala `requirements-dev.txt` → `ruff check` → `ruff format --check` → `pytest` |
| `docker` | `docker compose config -q` e `docker build` da imagem |

### Arquivos de apoio

- `.editorconfig` e `.gitattributes`: padronizam indentação, fim de linha (LF) e encoding entre editores e sistemas.
- `.dockerignore`: mantém o contexto de build enxuto.
- `CHANGELOG.md`: histórico de mudanças no formato Keep a Changelog.

## Qualidade dos dados e decisões técnicas

### Chave única e deduplicação

Os arquivos de origem somam 30.000 linhas e **não possuem duplicatas exatas**. Na primeira versão, a transformação convertia `data_venda` para `DATE` antes de deduplicar. Duas vendas da loja Norte, do mesmo produto e vendedor, em horários diferentes do mesmo dia, passaram a parecer iguais:

| Linha | `data_venda` original | Produto | Qtd. | Preço | Vendedor |
|---|---|---|---:|---:|---|
| 17.394 | `2026-08-13 05:02:48` | Teclado | 2 | 446,83 | Juliana Alves |
| 17.489 | `2026-08-13 11:32:20` | Teclado | 2 | 446,83 | Juliana Alves |

O `drop_duplicates()` removia uma delas, resultando em 29.999 linhas — possivelmente descartando uma venda legítima.

**Correção:** o pipeline agora gera `id_venda` como SHA-256 do conteúdo completo, incluindo o timestamp, e deduplica apenas por essa chave. Assim:

- vendas no mesmo dia em horários diferentes são preservadas;
- apenas duplicatas exatas são removidas (0 na base atual);
- a tabela tem 30.000 linhas e 30.000 IDs únicos;
- a chave é estável entre execuções, independentemente da ordem dos arquivos.

**Limitação:** `id_venda` é derivado do conteúdo, não de um identificador da origem. Se a fonte passar a ter um `id_venda` real, ele deve substituir o hash. Duas vendas absolutamente idênticas no mesmo segundo também gerariam o mesmo hash.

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

### Encoding

Os CSVs estão em UTF-8 e são lidos corretamente pelo Pandas. A exibição de acentos corrompidos no console do Windows é apenas efeito do code page do terminal, não um problema nos dados.

## Idempotência e estado atual da tabela

O carregamento original usava:

```python
data.to_sql(name="vendas_limpas", if_exists="append", ...)
```

Com `append`, cada execução **adicionava** 29.999 linhas. Três execuções deixaram a tabela com **89.997 linhas** e os totais três vezes maiores:

- `SUM(faturamento)` = **217.774.786,35** (3 × 72.591.595,45);
- `SUM(quantidade)` = **218.487** (3 × 72.829);
- o dashboard exibia **217,8 mi** e **218.487** unidades, confirmando a triplicação.

### Correção aplicada

O `c_load.py` agora usa `if_exists="replace"` dentro de `engine.begin()`:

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

Também foram adicionados:

- `catchup=False` e `max_active_runs=1` na DAG;
- `retries=2` e `retry_delay` de 5 minutos;
- validação de DataFrame vazio e de variáveis de ambiente ausentes;
- conexão montada com `sqlalchemy.URL.create`, para que senhas com caracteres especiais não quebrem a URL;
- schema explícito, PK, checks e índices recriados a cada carga.

**Validação:** a tabela foi recarregada e duas execuções consecutivas mantiveram **30.000 linhas**, `SUM(faturamento) = 72.592.489,11` e `SUM(quantidade) = 72.831`.

> Para volumes maiores, o próximo passo seria carregar em uma tabela de staging e trocar as tabelas por `RENAME`/partição, reduzindo o tempo de bloqueio do `replace`.

## Dashboard

### Indicadores atuais (após a correção)

| Métrica | Valor |
|---|---:|
| Vendas | 30.000 |
| Unidades vendidas | 72.831 |
| Faturamento total | R$ 72.592.489,11 |
| Ticket médio | R$ 2.419,75 |

> A imagem abaixo é **histórica**: foi capturada quando a tabela ainda tinha 3 cargas acumuladas. Os números atuais são os da tabela acima.

![Dashboard de vendas](./dashboard/dashboard_vendas.png)

O painel permite analisar:

- Faturamento por loja.
- Faturamento por categoria.
- Top 5 produtos por faturamento.
- Desempenho dos vendedores.
- Indicadores gerais de vendas.
- Segmentações por loja, vendedor, período e categoria.

As consultas usadas como fonte estão em [`dashboard/consultas_powerbi.sql`](./dashboard/consultas_powerbi.sql).

> A captura acima é anterior à correção de idempotência e mostra os totais de 3 cargas acumuladas (R$ 217,8 mi e 218.487 unidades). A tabela já foi recarregada com uma carga limpa (R$ 72,6 mi e 72.831 unidades); falta atualizar a fonte no Power BI.
>
> Observação: o card **"Qtd. de Vendas"** exibe `SUM(quantidade)` — ou seja, unidades vendidas — e não a contagem de linhas. O rótulo pode ser ajustado para "Unidades vendidas", usando `COUNT(*)` para o número de vendas.

## Limitações e próximos passos

### Prioridade alta

- [x] Corrigir a idempotência do carregamento (`append` → `replace` transacional).
- [x] Recarregar a tabela com uma única carga (30.000 linhas).
- [x] Remover o caminho absoluto da DAG (derivado de `Path(__file__)`, com `ETL_PROJECT_DIR` como override).
- [x] Definir `catchup=False`, `max_active_runs=1`, `retries` e `retry_delay`.
- [x] Preencher o `.gitignore` e montar a conexão com `sqlalchemy.URL.create`.
- [x] Criar `id_venda`, validar nulos/tipos/valores e aplicar PK, checks e índices.
- [x] Criar testes automatizados (31 passando, 100% de cobertura) e fixar versões.
- [ ] Rotacionar a senha que estava no `.env` e confirmar que o arquivo não foi versionado.
- [ ] Atualizar a fonte no Power BI e substituir a captura do dashboard.

### Prioridade média

- [x] Adicionar `Dockerfile`/`docker-compose.yml` com Airflow + PostgreSQL para reprodutibilidade.
- [x] Adicionar CI (lint + testes) no GitHub Actions.
- [x] Adicionar lint e formatação (`ruff`) com pre-commit.
- [x] Publicar o projeto em repositório Git com licença MIT e `CHANGELOG`.
- [ ] Usar uma conexão do Airflow (`AIRFLOW_CONN_*`) ou um gerenciador de segredos em vez do `.env`.
- [ ] Criar testes de integração com PostgreSQL real (Testcontainers ou serviço do CI).
- [ ] Adicionar alertas de falha (e-mail/Slack) na DAG.
- [ ] Avaliar carga incremental/particionada por data.

### Prioridade baixa

- [ ] Incluir camada analítica versionada (dbt ou views).
- [ ] Documentar um catálogo de dados e dicionário de métricas.
- [ ] Separar a DAG em tasks por etapa (extract → transform → validate → load).

## Competências demonstradas

- Desenvolvimento de pipelines ETL com Python.
- Manipulação de dados utilizando Pandas.
- Orquestração de processos com Apache Airflow.
- Modelagem e persistência em PostgreSQL com chave primária, checks e índices.
- Validação de qualidade de dados e fail-fast.
- Carga idempotente e diagnóstico de duplicação.
- Testes automatizados com Pytest e cobertura monitorada.
- Lint, formatação e hooks de pré-commit com Ruff.
- Containerização com Docker Compose e integração contínua no GitHub Actions.
- Consultas e validação de dados com SQL.
- Integração entre banco de dados e Power BI.
- Documentação de decisões técnicas e limitações.

---

**Projeto desenvolvido de forma independente para fins de aprendizado e demonstração de habilidades em Engenharia de Dados.**

Licença: [MIT](./LICENSE) © 2026 Breno Fontes.
