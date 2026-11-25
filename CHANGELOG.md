# Changelog

Todas as mudanças relevantes deste projeto são registradas aqui.
O formato segue o [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/)
e o projeto adere ao [Versionamento Semântico](https://semver.org/lang/pt-BR/).

## [1.0.0] - 2026-11-25

### Adicionado

- Pipeline ETL modular (extração, transformação, validação e carga) com logging.
- DAG `vendas_pipeline` no Apache Airflow 3, com `catchup=False`, `max_active_runs=1`,
  retentativas e timeout.
- Chave única determinística `id_venda` (SHA-256) e rastreabilidade por
  `arquivo_origem` / `linha_origem`.
- Validação de qualidade antes da carga (`d_validate.py`).
- Schema no PostgreSQL com `PRIMARY KEY`, `CHECK` e índices.
- Carga idempotente e transacional (`replace`).
- Suíte de testes com Pytest e 100% de cobertura dos módulos do ETL.
- Docker Compose com PostgreSQL e Airflow para execução local reproduzível.
- CI no GitHub Actions (ruff, `ruff format --check`, testes e build da imagem).
- Pre-commit com ruff, padronização de arquivos e verificação de YAML.
- Consultas SQL do Power BI versionadas em `dashboard/consultas_powerbi.sql`.
- Licença MIT.

### Corrigido

- Carregamento com `append` que triplicava os dados a cada execução.
- Deduplicação que descartava vendas legítimas do mesmo dia em horários diferentes.
- Caminho absoluto na DAG, substituído por caminho derivado do arquivo.
- Conexão com o banco montada via `URL.create`, suportando senhas com caracteres especiais.
