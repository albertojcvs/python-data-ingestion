"""
config.py
---------
Centraliza todas as configurações do projeto.
Lê variáveis de ambiente via os.getenv com fallback para valores padrão.
"""

import os
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# API IBGE / SIDRA
# ---------------------------------------------------------------------------
IBGE_BASE_URL: str = os.getenv("IBGE_BASE_URL", "https://servicodados.ibge.gov.br/api/v1")
SIDRA_BASE_URL: str = os.getenv("SIDRA_BASE_URL", "https://apisidra.ibge.gov.br")
ARBOVIROSES_S3_BASE_URL: str = os.getenv(
    "ARBOVIROSES_S3_BASE_URL", "https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br"
)

REQUEST_TIMEOUT: int = int(os.getenv("REQUEST_TIMEOUT", "30"))
REQUEST_MAX_RETRIES: int = int(os.getenv("REQUEST_MAX_RETRIES", "3"))
REQUEST_BACKOFF_FACTOR: float = float(os.getenv("REQUEST_BACKOFF_FACTOR", "0.5"))

# Timeout maior para os ZIPs de arboviroses (SINAN), que podem ter centenas de MB —
# o REQUEST_TIMEOUT padrão (30s) é dimensionado para as respostas JSON pequenas do
# IBGE/SIDRA e causaria timeouts espúrios aqui.
ARBOVIROSES_REQUEST_TIMEOUT: int = int(os.getenv("ARBOVIROSES_REQUEST_TIMEOUT", "300"))

# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------
DB_SERVER: str = os.getenv("DB_SERVER", "localhost")
DB_PORT: str = os.getenv("DB_PORT", "5432")
DB_NAME: str = os.getenv("DB_NAME", "faculdade_db")
DB_SCHEMA: str = os.getenv("DB_SCHEMA", "bronze")

# Schema prata (silver) — camada com colunas normalizadas (snake_case) e metadados de
# auditoria, alimentada pelos ingestores IBGE/SIDRA a partir da mesma extração usada
# para a camada bronze (ver BaseIngestor.dual_layer em pipeline/etl.py).
DB_SCHEMA_SILVER: str = os.getenv("DB_SCHEMA_SILVER", "prata")

# Schema ouro (gold) — tabela única consolidada por município, construída a partir das
# tabelas prata (ver pipeline/transform.py).
DB_SCHEMA_GOLD: str = os.getenv("DB_SCHEMA_GOLD", "ouro")

DB_USER: str = os.getenv("DB_USER", "postgres")
DB_PASSWORD: str = os.getenv("DB_PASSWORD", "postgres")

# Banco usado apenas para conectar e emitir CREATE DATABASE (Postgres não permite
# criar/dropar o banco em uso na própria conexão — precisa de um banco "admin"
# que sempre existe, tipicamente o banco padrão "postgres").
DB_ADMIN_DATABASE: str = os.getenv("DB_ADMIN_DATABASE", "postgres")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")
LOG_DIR: str = os.getenv("LOG_DIR", "logs")
LOG_FILENAME: str = os.getenv("LOG_FILENAME", "app.log")
LOG_MAX_BYTES: int = int(os.getenv("LOG_MAX_BYTES", str(5 * 1024 * 1024)))  # 5 MB
LOG_BACKUP_COUNT: int = int(os.getenv("LOG_BACKUP_COUNT", "5"))

# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------
BRONZE_AUDIT_COLUMN_INGESTION_DATE: str = "dt_ingestao"
BRONZE_AUDIT_COLUMN_SOURCE: str = "origem_api"
BRONZE_AUDIT_COLUMN_STATUS: str = "status_carga"

# Diretório onde as cópias CSV serão salvas
CSV_OUTPUT_DIR: str = os.getenv("CSV_OUTPUT_DIR", "data/csv")
