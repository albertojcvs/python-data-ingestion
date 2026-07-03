"""
database.py
-----------
Módulo responsável por toda a infraestrutura de banco de dados do projeto.

Responsabilidades:
  - Criar o banco de dados caso não exista
  - Gerenciar a Engine SQLAlchemy (Singleton via lru_cache)
  - Criar e validar schemas (bronze, prata, ...)
  - Expor um DatabaseManager (context manager) para operações de escrita
  - Inserir e substituir DataFrames do pandas no PostgreSQL, em qualquer schema

Uso típico:
    with DatabaseManager() as db:
        db.insert_dataframe(df, "minha_tabela")
        db.replace_dataframe(df, "outra_tabela")
"""

from __future__ import annotations

import io
import logging
from contextlib import contextmanager
from functools import lru_cache
from typing import Generator

import pandas as pd
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Connection, Engine, URL
from sqlalchemy.exc import SQLAlchemyError

from config.config import (
    DB_ADMIN_DATABASE,
    DB_NAME,
    DB_PASSWORD,
    DB_PORT,
    DB_SCHEMA,
    DB_SERVER,
    DB_USER,
)

logger = logging.getLogger(__name__)

__all__ = [
    "get_engine",
    "ensure_schema",
    "ensure_database",
    "test_connection",
    "DatabaseManager",
]


# ---------------------------------------------------------------------------
# Construção da connection string
# ---------------------------------------------------------------------------

def _build_database_url(database: str = DB_NAME) -> URL:
    """
    Monta a URL de conexão SQLAlchemy para PostgreSQL (driver psycopg2).

    O argumento `database` permite apontar para DB_ADMIN_DATABASE ao criar o
    banco de dados de destino, e para DB_NAME no uso normal do pipeline.

    Returns:
        URL: objeto de URL do SQLAlchemy pronto para create_engine().
    """
    return URL.create(
        "postgresql+psycopg2",
        username=DB_USER,
        password=DB_PASSWORD,
        host=DB_SERVER,
        port=int(DB_PORT),
        database=database,
    )


# ---------------------------------------------------------------------------
# Criação automática do banco de dados
# ---------------------------------------------------------------------------

def ensure_database() -> None:
    """
    Cria o banco de dados no PostgreSQL caso ele ainda não exista.

    Estratégia: conecta ao banco administrativo (DB_ADMIN_DATABASE, tipicamente
    "postgres" — sempre disponível) e executa um CREATE DATABASE condicional.
    Usa AUTOCOMMIT porque CREATE DATABASE não pode rodar dentro de uma
    transação no PostgreSQL.

    Deve ser chamada uma única vez, antes de get_engine().
    """
    admin_url = _build_database_url(database=DB_ADMIN_DATABASE)

    # isolation_level="AUTOCOMMIT" é obrigatório para CREATE DATABASE
    admin_engine = create_engine(
        admin_url,
        isolation_level="AUTOCOMMIT",
        pool_pre_ping=True,
    )

    try:
        with admin_engine.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :dbname"),
                {"dbname": DB_NAME},
            ).scalar()

            if not exists:
                # Identificador entre aspas duplas previne SQL Injection no nome do banco
                conn.execute(text(f'CREATE DATABASE "{DB_NAME}"'))
                logger.info("Banco de dados '%s' criado com sucesso.", DB_NAME)
            else:
                logger.debug("Banco de dados '%s' já existe. Nenhuma ação necessária.", DB_NAME)

    except SQLAlchemyError as exc:
        logger.error("Erro ao verificar/criar o banco de dados '%s': %s", DB_NAME, exc)
        raise
    finally:
        admin_engine.dispose()


# ---------------------------------------------------------------------------
# Engine Singleton
# ---------------------------------------------------------------------------

@lru_cache(maxsize=1)
def get_engine() -> Engine:
    """
    Retorna a Engine SQLAlchemy como Singleton.

    O decorador @lru_cache garante que apenas uma instância seja criada
    por processo, evitando múltiplas conexões desnecessárias ao pool.

    Configurações relevantes:
      - pool_pre_ping=True    : executa um SELECT 1 antes de entregar uma
                                conexão do pool, descartando conexões mortas.
      - pool_size=5           : número de conexões mantidas abertas.
      - max_overflow=10       : conexões extras permitidas além do pool_size.

    Returns:
        Engine: instância configurada e pronta para uso.
    """
    connection_url = _build_database_url(database=DB_NAME)

    engine = create_engine(
        connection_url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
        echo=False,
    )

    logger.debug(
        "Engine criada | servidor=%s:%s | banco=%s | schema=%s",
        DB_SERVER, DB_PORT, DB_NAME, DB_SCHEMA,
    )
    return engine


# ---------------------------------------------------------------------------
# Schema Bronze
# ---------------------------------------------------------------------------

def ensure_schema(engine: Engine | None = None, schema: str = DB_SCHEMA) -> None:
    """
    Cria um schema no banco de dados caso não exista.

    Um schema é o namespace que isola as tabelas de uma camada (ex: bronze,
    prata, ouro) das demais. Deve ser chamado na inicialização do pipeline,
    após ensure_database() — uma vez por camada (ver `main.py:_run_preflight`,
    que chama esta função para DB_SCHEMA e DB_SCHEMA_SILVER).

    Args:
        engine: Engine opcional. Usa o Singleton se não informado.
        schema: nome do schema a criar. Usa DB_SCHEMA (bronze) se omitido.
    """
    engine = engine or get_engine()

    try:
        with engine.begin() as conn:
            conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema}"'))
        logger.info("Schema '%s' verificado/criado com sucesso.", schema)

    except SQLAlchemyError as exc:
        logger.error("Erro ao criar o schema '%s': %s", schema, exc)
        raise


# ---------------------------------------------------------------------------
# Verificação de conexão
# ---------------------------------------------------------------------------

def test_connection(engine: Engine | None = None) -> bool:
    """
    Verifica se a Engine consegue estabelecer uma conexão ativa.

    Executa um SELECT 1 simples. Útil na inicialização do pipeline para
    identificar problemas de rede ou credenciais antes de processar dados.

    Args:
        engine: Engine opcional. Usa o Singleton se não informado.

    Returns:
        bool: True se a conexão está funcional, False caso contrário.
    """
    engine = engine or get_engine()
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("Conexão com PostgreSQL verificada com sucesso.")
        return True
    except SQLAlchemyError as exc:
        logger.error("Falha ao conectar ao PostgreSQL: %s", exc)
        return False


# ---------------------------------------------------------------------------
# Context Manager de conexão interna
# ---------------------------------------------------------------------------

@contextmanager
def _managed_connection(engine: Engine) -> Generator[Connection, None, None]:
    """
    Context manager interno que abre uma conexão transacional.

    Faz commit automático ao final do bloco `with` e rollback em caso de
    exceção, garantindo atomicidade nas operações de escrita.

    Yields:
        Connection: conexão ativa dentro de uma transação.
    """
    with engine.begin() as conn:
        yield conn


# ---------------------------------------------------------------------------
# DatabaseManager — interface principal de escrita
# ---------------------------------------------------------------------------

class DatabaseManager:
    """
    Interface de alto nível para operações de banco de dados.

    Deve ser usada como context manager para garantir que os recursos
    (conexões, transações) sejam liberados corretamente.

    Exemplo:
        with DatabaseManager() as db:
            db.insert_dataframe(df, "populacao")
            db.replace_dataframe(df_novo, "pib")

    Args:
        engine: Engine opcional. Usa o Singleton se não informado.
    """

    def __init__(self, engine: Engine | None = None) -> None:
        self._engine: Engine = engine or get_engine()

    # -- Context Manager -----------------------------------------------------

    def __enter__(self) -> "DatabaseManager":
        """Abre o DatabaseManager e valida a conexão."""
        logger.debug("DatabaseManager iniciado.")
        return self

    def __exit__(self, exc_type: type | None, exc_val: Exception | None, exc_tb: object) -> bool:
        """
        Encerra o DatabaseManager.
        Não suprime exceções (retorna False), apenas registra no log.
        """
        if exc_type is not None:
            logger.error(
                "DatabaseManager encerrado com erro: %s — %s", exc_type.__name__, exc_val
            )
        else:
            logger.debug("DatabaseManager encerrado normalmente.")
        return False  # Propaga a exceção original

    # -- Consultas auxiliares ------------------------------------------------

    def table_exists(self, table_name: str, schema: str = DB_SCHEMA) -> bool:
        """
        Verifica se uma tabela existe no schema informado.

        Usa o SQLAlchemy Inspector, que consulta os metadados do banco sem
        executar queries manuais, tornando o código portável.

        Args:
            table_name: nome da tabela (sem o schema).
            schema    : schema a consultar. Usa DB_SCHEMA (bronze) se omitido.

        Returns:
            bool: True se a tabela existe no schema informado.
        """
        inspector = inspect(self._engine)
        exists = inspector.has_table(table_name, schema=schema)
        logger.debug(
            "table_exists('%s.%s') → %s", schema, table_name, exists
        )
        return exists

    def get_row_count(self, table_name: str, schema: str = DB_SCHEMA) -> int:
        """
        Retorna o total de linhas de uma tabela no schema informado.

        Útil para validação pós-carga: confirmar que os registros foram
        persistidos corretamente.

        Args:
            table_name: nome da tabela (sem o schema).
            schema    : schema a consultar. Usa DB_SCHEMA (bronze) se omitido.

        Returns:
            int: número de linhas na tabela.
        """
        with _managed_connection(self._engine) as conn:
            result = conn.execute(
                text(f'SELECT COUNT(1) FROM "{schema}"."{table_name}"')
            ).scalar()
        count = int(result or 0)
        logger.debug("get_row_count('%s.%s') → %d", schema, table_name, count)
        return count

    # -- Operações de escrita ------------------------------------------------

    def truncate_table(self, table_name: str, schema: str = DB_SCHEMA) -> None:
        """
        Esvazia uma tabela (TRUNCATE) se ela existir; no-op se ainda não existir —
        nesse caso a tabela será criada normalmente pela primeira escrita.

        Extraído de replace_dataframe() para ser reutilizável por fluxos que
        precisam do mesmo efeito de "replace" (recalcular do zero) mas gravam em
        vários lotes via copy_dataframe() em vez de um único insert_dataframe()/
        replace_dataframe() (ex: build_prata_arboviroses() em pipeline/transform.py,
        que faz TRUNCATE uma vez antes de iterar os lotes).

        Args:
            table_name: nome da tabela (sem schema).
            schema    : schema da tabela. Usa DB_SCHEMA (bronze) se omitido.
        """
        if self.table_exists(table_name, schema=schema):
            with _managed_connection(self._engine) as conn:
                conn.execute(text(f'TRUNCATE TABLE "{schema}"."{table_name}"'))
            logger.debug('TRUNCATE TABLE "%s"."%s" executado.', schema, table_name)

    def insert_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        schema: str = DB_SCHEMA,
        chunksize: int = 1000,
    ) -> int:
        """
        Insere um DataFrame no PostgreSQL usando a estratégia APPEND.

        Preserva todos os dados históricos: cada execução adiciona novas
        linhas sem remover as existentes. Se a tabela não existir, ela
        é criada automaticamente pelo pandas/SQLAlchemy com base nos
        tipos do DataFrame.

        Args:
            df        : DataFrame com os dados a inserir.
            table_name: nome da tabela de destino (sem schema).
            schema    : schema de destino. Usa DB_SCHEMA (bronze) se omitido.
            chunksize : número de linhas por batch de inserção.

        Returns:
            int: número de linhas inseridas.

        Raises:
            SQLAlchemyError: em caso de falha na inserção.
            ValueError: se o DataFrame estiver vazio.
        """
        if df.empty:
            logger.warning("insert_dataframe: DataFrame vazio. Nenhum dado inserido em '%s'.", table_name)
            return 0

        try:
            df.to_sql(
                name=table_name,
                con=self._engine,
                schema=schema,
                if_exists="append",
                index=False,
                chunksize=chunksize,
            )
            logger.info(
                "INSERT | %d linha(s) → \"%s\".\"%s\"",
                len(df), schema, table_name,
            )
            return len(df)

        except SQLAlchemyError as exc:
            logger.error(
                "Erro no INSERT em '\"%s\".\"%s\"': %s", schema, table_name, exc
            )
            raise

    def replace_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        schema: str = DB_SCHEMA,
        chunksize: int = 1000,
        recreate: bool = False,
    ) -> int:
        """
        Substitui os dados de uma tabela.

        Duas estratégias, escolhidas por `recreate`:

        - `recreate=False` (padrão) — TRUNCATE + INSERT. Diferente de
          `if_exists="replace"` do pandas (que faz DROP + CREATE e destrói
          índices e constraints), esta abordagem apenas limpa as linhas e
          reinsere os novos dados, preservando a estrutura da tabela. Mas
          por preservar a estrutura, colunas que o novo DataFrame não traz
          mais permanecem na tabela como `NULL` para sempre — TRUNCATE não
          remove colunas.
        - `recreate=True` — DROP TABLE IF EXISTS + `to_sql(if_exists="fail")`
          (o pandas recria a tabela do zero a partir do DataFrame atual).
          Usar apenas para tabelas inteiramente derivadas/recalculadas a
          cada execução, sem índice manual a preservar — ex: as tabelas
          prata-bloco e ouro-perfil de `pipeline/transform.py`, onde a
          composição de colunas muda quando uma fonte é adicionada/removida
          e o TRUNCATE deixaria colunas mortas para trás.

        Se a tabela não existir, ela será criada automaticamente em ambos os
        casos.

        Args:
            df        : DataFrame com os dados substitutos.
            table_name: nome da tabela de destino (sem schema).
            schema    : schema de destino. Usa DB_SCHEMA (bronze) se omitido.
            chunksize : número de linhas por batch de inserção.
            recreate  : se True, DROP+CREATE em vez de TRUNCATE+INSERT (ver acima).

        Returns:
            int: número de linhas inseridas após a substituição.

        Raises:
            SQLAlchemyError: em caso de falha no truncate/drop ou na inserção.
            ValueError: se o DataFrame estiver vazio.
        """
        if df.empty:
            logger.warning("replace_dataframe: DataFrame vazio. Operação cancelada em '%s'.", table_name)
            return 0

        try:
            if recreate:
                with _managed_connection(self._engine) as conn:
                    conn.execute(text(f'DROP TABLE IF EXISTS "{schema}"."{table_name}"'))
                logger.debug('DROP TABLE IF EXISTS "%s"."%s" executado.', schema, table_name)
            else:
                self.truncate_table(table_name, schema=schema)

            df.to_sql(
                name=table_name,
                con=self._engine,
                schema=schema,
                if_exists="append",
                index=False,
                chunksize=chunksize,
            )
            logger.info(
                'REPLACE (%s) | %d linha(s) → "%s"."%s"',
                "DROP+CREATE" if recreate else "TRUNCATE+INSERT", len(df), schema, table_name,
            )
            return len(df)

        except SQLAlchemyError as exc:
            logger.error(
                'Erro no REPLACE em \'"%s"."%s"\': %s', schema, table_name, exc
            )
            raise

    def copy_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        schema: str = DB_SCHEMA,
    ) -> int:
        """
        Insere um DataFrame via COPY do PostgreSQL — 10-50x mais rápido que
        insert_dataframe() (INSERT em lote) para volumes grandes. Usado pelo
        ArbovirosesIngestor para os lotes gerados por
        ArbovirosesClient.iter_casos() (anos de dengue com milhões de casos
        tornam o INSERT em lote proibitivamente lento).

        Fluxo:
            1. Se a tabela não existe, cria a partir do dtype do DataFrame
               (mesma inferência de tipos que insert_dataframe já usa).
            2. Se a tabela existe mas o DataFrame tem colunas que ela não tem
               — lotes diferentes do mesmo ano de arbovirose podem ter campos
               opcionais distintos, já visto na prática — adiciona as colunas
               faltantes via ALTER TABLE (ver _add_missing_columns()).
            3. Serializa o DataFrame como CSV em memória e usa
               cursor.copy_expert() para carregá-lo via COPY FROM STDIN.

        Args:
            df        : DataFrame com os dados a inserir (estratégia sempre
                        append — COPY não tem conceito de upsert).
            table_name: nome da tabela de destino (sem schema).
            schema    : schema de destino. Usa DB_SCHEMA (bronze) se omitido.

        Returns:
            int: número de linhas inseridas.

        Raises:
            Exception: qualquer falha do COPY é propagada após rollback.
        """
        if df.empty:
            logger.warning("copy_dataframe: DataFrame vazio. Nenhum dado inserido em '%s'.", table_name)
            return 0

        if not self.table_exists(table_name, schema=schema):
            df.head(0).to_sql(
                name=table_name, con=self._engine, schema=schema,
                if_exists="append", index=False,
            )
            logger.debug('Tabela "%s"."%s" criada a partir do dtype do DataFrame.', schema, table_name)
        else:
            self._add_missing_columns(df, table_name, schema=schema)

        # na_rep="\N" marca só os NaN reais do pandas como NULL do Postgres —
        # strings vazias do SINAN ("" literal, não NaN) continuam como "" no
        # CSV e chegam como '' no banco, não como NULL (invariante de dados
        # do projeto: sentinelas da fonte são preservados verbatim).
        buffer = io.StringIO()
        df.to_csv(buffer, index=False, header=False, na_rep="\\N")
        buffer.seek(0)

        columns_sql = ", ".join(f'"{c}"' for c in df.columns)
        copy_sql = (
            f'COPY "{schema}"."{table_name}" ({columns_sql}) '
            f"FROM STDIN WITH (FORMAT csv, NULL '\\N')"
        )

        raw_conn = self._engine.raw_connection()
        try:
            with raw_conn.cursor() as cursor:
                cursor.copy_expert(copy_sql, buffer)
            raw_conn.commit()
        except Exception as exc:
            raw_conn.rollback()
            logger.error('Erro no COPY em \'"%s"."%s"\': %s', schema, table_name, exc)
            raise
        finally:
            raw_conn.close()

        logger.info('COPY | %d linha(s) → "%s"."%s"', len(df), schema, table_name)
        return len(df)

    def _add_missing_columns(self, df: pd.DataFrame, table_name: str, schema: str) -> None:
        """
        Adiciona à tabela, via ALTER TABLE ADD COLUMN (sempre TEXT — mesmo
        invariante de tipo do resto do pipeline), qualquer coluna do
        DataFrame que ainda não exista nela. Usado por copy_dataframe() antes
        do COPY, já que este (diferente de insert_dataframe()/to_sql) não
        tolera uma lista de colunas que não bate exatamente com a tabela.
        """
        inspector = inspect(self._engine)
        existing = {c["name"] for c in inspector.get_columns(table_name, schema=schema)}
        missing = [c for c in df.columns if c not in existing]
        if not missing:
            return

        with _managed_connection(self._engine) as conn:
            for col in missing:
                conn.execute(text(f'ALTER TABLE "{schema}"."{table_name}" ADD COLUMN "{col}" TEXT'))
        logger.info('ALTER TABLE "%s"."%s" ADD COLUMN: %s', schema, table_name, missing)

    def execute_ddl(self, sql: str) -> None:
        """
        Executa uma instrução DDL arbitrária no banco de dados.

        Útil para criação manual de tabelas com tipos específicos,
        criação de índices ou constraints que o pandas não gera
        automaticamente.

        Args:
            sql: instrução DDL completa (ex: CREATE TABLE, CREATE INDEX).

        Raises:
            SQLAlchemyError: se a instrução DDL falhar.
        """
        try:
            with _managed_connection(self._engine) as conn:
                conn.execute(text(sql))
            logger.debug("DDL executado com sucesso.")
        except SQLAlchemyError as exc:
            logger.error("Erro ao executar DDL: %s | SQL: %.200s", exc, sql)
            raise
