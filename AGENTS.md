# AGENTS.md

## Purpose
This repository contains a Bronze-zone data ingestion pipeline that loads IBGE and SIDRA public data into SQL Server.

Use this file as the default operating guide for AI coding agents working in this workspace.

## First Steps
1. Read README for overall context: [README.md](README.md)
2. Read environment contract: [.env.example](.env.example)
3. Inspect active ingestors and execution flow: [main.py](main.py)

## Setup And Run
Run from repository root.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python main.py
```

## Architecture Map
- Entry point and orchestration: [main.py](main.py)
- ETL framework and extension points: [pipeline/etl.py](pipeline/etl.py)
- API connectors (retry, timeout, HTTP errors): [connectors/api_client.py](connectors/api_client.py)
- DB lifecycle and writes: [config/database.py](config/database.py)
- Runtime configuration: [config/config.py](config/config.py)
- Logging setup: [logger.py](logger.py)
- Optional manual DDL baseline: [sql/create_bronze_tables.sql](sql/create_bronze_tables.sql)

## Conventions To Preserve
- Add or remove sources only through `build_ingestors()` in [main.py](main.py).
- Keep ingestion flow centralized in `BaseIngestor.run()` in [pipeline/etl.py](pipeline/etl.py); avoid duplicating orchestration logic in subclasses.
- Keep normalized column naming behavior from `normalize_columns()` in [pipeline/etl.py](pipeline/etl.py).
- Preserve Bronze audit columns from [config/config.py](config/config.py): `dt_ingestao`, `origem_api`, `status_carga`.
- Prefer append semantics unless a change explicitly requires replace semantics.

## Environment Pitfalls
- This project defaults to `DB_TRUSTED_CONNECTION=true`. On Linux, this often fails unless Kerberos/AD is configured. Use SQL auth variables in [.env.example](.env.example) when needed.
- `DB_DRIVER` must exactly match an installed ODBC driver name.
- README contains `cd bronze_zone`; in this workspace, run commands from repository root.
- The SQL script and runtime-created tables are not fully aligned. If modifying table schemas, verify compatibility with DataFrame writes in [config/database.py](config/database.py).

## Change Workflow For Agents
1. Make minimal, scoped edits.
2. If changing ingestion scope, update [main.py](main.py) and ensure table naming remains consistent.
3. If changing API behavior, keep retry/timeout semantics in [connectors/api_client.py](connectors/api_client.py).
4. If changing DB write behavior, verify both `insert_dataframe` and `replace_dataframe` paths in [config/database.py](config/database.py).
5. Run the pipeline entrypoint for validation when possible:

```bash
python main.py
```

## Notes On Testing
- No dedicated automated test suite is currently present.
- For validation, rely on pipeline run success, generated logs, and database write outcomes.