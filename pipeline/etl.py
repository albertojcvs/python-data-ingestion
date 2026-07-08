"""
etl.py
------
Módulo central do pipeline de ingestão — Zona Bronze.

Estrutura:
    Funções utilitárias  — json_to_dataframe, normalize_columns, save_csv
    BaseIngestor         — contrato abstrato com o ciclo completo do pipeline
    IBGEIngestor         — ingestor genérico para qualquer endpoint IBGE REST
    SIDRAIngestor        — ingestor genérico para qualquer tabela SIDRA
    Orchestrator         — coordena a execução de múltiplos ingestores

Fluxo por ingestor:
    extract()            → JSON da API → DataFrame bruto
    normalize_columns()  → nomes de colunas padronizados
    _add_audit_columns() → metadados de rastreabilidade
    _load()              → persiste no PostgreSQL via DatabaseManager
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
import unicodedata
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Literal, final

import pandas as pd
from sqlalchemy.engine import Engine

from config.config import (
    BRONZE_AUDIT_COLUMN_INGESTION_DATE,
    BRONZE_AUDIT_COLUMN_SOURCE,
    BRONZE_AUDIT_COLUMN_STATUS,
    CSV_OUTPUT_DIR,
    DB_SCHEMA,
    DB_SCHEMA_SILVER,
)
from config.database import DatabaseManager, get_engine
from connectors.api_client import ArbovirosesClient, IBGEClient, SIDRAClient
from pipeline.arboviroses_columns import relevant_columns

logger = logging.getLogger(__name__)

__all__ = [
    "json_to_dataframe",
    "normalize_columns",
    "_slugify_column",
    "_safe_column_name",
    "save_csv",
    "IngestorResult",
    "BaseIngestor",
    "IBGEIngestor",
    "SIDRAIngestor",
    "ArbovirosesIngestor",
    "Orchestrator",
]


# ===========================================================================
# IngestorResult — resultado estruturado de cada execução
# ===========================================================================

@dataclass
class IngestorResult:
    """
    Captura o resultado completo de um único ingestor após run().

    Atributos:
        name         : nome da classe do ingestor (ex: "IBGEIngestor").
        table        : nome da tabela bronze de destino.
        success      : True se o pipeline foi concluído sem erros.
        rows_loaded  : número de linhas persistidas no PostgreSQL.
        csv_path     : caminho do arquivo CSV exportado ("" se não exportado —
                       bronze/prata não exportam mais CSV; usado apenas pelas
                       tabelas ouro, ver pipeline/transform.py).
        duration_sec : tempo de execução em segundos.
        error        : mensagem de erro (apenas quando success=False).
    """
    name: str
    table: str
    success: bool
    rows_loaded: int = field(default=0)
    csv_path: str = field(default="")
    duration_sec: float = field(default=0.0)
    error: str = field(default="")


# ===========================================================================
# Funções utilitárias — standalone e reutilizáveis
# ===========================================================================

def json_to_dataframe(
    data: list[dict[str, Any]] | dict[str, Any],
    sidra_format: bool = False,
) -> pd.DataFrame:
    """
    Converte o JSON retornado por qualquer endpoint do IBGE em DataFrame.

    Suporta dois formatos de resposta:

    **Formato IBGE REST** (lista de dicts planos ou aninhados):
        [{"id": 11, "sigla": "RO", "regiao": {"id": 1, "nome": "Norte"}}, ...]
        → pd.json_normalize() achata os campos aninhados automaticamente.
          Ex: "regiao.id", "regiao.nome".

    **Formato SIDRA** (primeira linha é cabeçalho de nomes):
        [{"D1C": "Grande Região", "V": "Valor"},   ← linha de cabeçalho
         {"D1C": "Norte",          "V": "9318"},    ← dado real
         ...]
        → O primeiro item define o mapeamento de chaves → nomes descritivos.
          Os demais itens são os registros reais, com colunas renomeadas.

    Args:
        data         : JSON decodificado retornado pela API (list ou dict).
        sidra_format : True para APIs do SIDRA; False para demais endpoints IBGE.

    Returns:
        pd.DataFrame: dados prontos para normalização e auditoria.
                      Retorna DataFrame vazio se `data` for vazio.
    """
    if not data:
        logger.warning("json_to_dataframe: dado de entrada vazio.")
        return pd.DataFrame()

    if sidra_format:
        if not isinstance(data, list) or len(data) < 2:
            logger.warning("json_to_dataframe (SIDRA): esperado list com >= 2 itens.")
            return pd.DataFrame()

        # Primeiro item: dict onde cada VALOR é o nome descritivo da coluna
        # Ex: {"D1C": "Grande Região", "V": "Valor"} → renomeia D1C → "Grande Região"
        col_map: dict[str, str] = {k: str(v) for k, v in data[0].items()}
        records = data[1:]  # Ignora a linha de cabeçalho

        df = pd.DataFrame(records).rename(columns=col_map)
        logger.debug("json_to_dataframe (SIDRA): %d registro(s), %d coluna(s).", len(df), len(df.columns))
        return df

    # Formato IBGE REST: achata dicionários aninhados com json_normalize
    raw = data if isinstance(data, list) else [data]
    df = pd.json_normalize(raw)
    logger.debug("json_to_dataframe (IBGE): %d registro(s), %d coluna(s).", len(df), len(df.columns))
    return df


def _slugify_column(name: str) -> str:
    """
    Reduz um nome de coluna/categoria a snake_case sem acentos.

    Exemplos:
        "Nome do Município"  → "nome_do_municipio"
        "regiao.id"          → "regiao_id"
        "PIB (R$)"           → "pib_r"
        "Grande Região"      → "grande_regiao"

    Usado por normalize_columns() para nomes de coluna e por pipeline/transform.py
    para nomear colunas derivadas de categorias de classificação SIDRA (pivot).
    """
    # 1. Decompõe e remove marcas de acentuação (categoria Unicode "Mn")
    normalized = unicodedata.normalize("NFD", str(name))
    no_accents = "".join(c for c in normalized if unicodedata.category(c) != "Mn")
    # 2. Minúsculas
    lower = no_accents.lower().strip()
    # 3. Substitui tudo que não for letra/dígito por underscore
    snake = re.sub(r"[^a-z0-9]+", "_", lower)
    # 4. Remove underscores nas pontas
    return snake.strip("_") or "col"


# PostgreSQL trunca identificadores em 63 bytes (NAMEDATALEN=64) — dimensões de
# classificação da SIDRA com nome longo (ex: "Tempo habitual de deslocamento do
# domicílio para o trabalho principal") geram duas colunas quase idênticas após
# normalize_columns(), "<nome>" e "<nome>_codigo", que só se distinguem depois
# do byte 63 — truncadas cegamente pelo Postgres, as duas colidem no mesmo nome
# e o CREATE TABLE falha (coluna duplicada), derrubando o ingestor inteiro antes
# mesmo de gravar uma linha. _safe_column_name() trunca com um sufixo hash da
# string *completa* (não só do prefixo comum), preservando unicidade mesmo
# quando dois nomes compartilham um prefixo longo. Reaproveitada por
# pipeline/transform.py para o mesmo problema nas colunas geradas por pivot.
_POSTGRES_MAX_IDENTIFIER = 63


def _safe_column_name(name: str) -> str:
    """Trunca `name` para caber no limite de identificador do PostgreSQL,
    preservando unicidade via um sufixo hash quando o truncamento é necessário."""
    if len(name) <= _POSTGRES_MAX_IDENTIFIER:
        return name
    digest = hashlib.md5(name.encode("utf-8")).hexdigest()[:6]
    return f"{name[:_POSTGRES_MAX_IDENTIFIER - 7]}_{digest}"


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Padroniza nomes de colunas para o padrão snake_case sem acentos, via
    _slugify_column(), truncando (com sufixo hash) qualquer nome que passe do
    limite de identificador do PostgreSQL (ver _safe_column_name()). Colunas
    duplicadas — por nome ou por colisão pós-truncamento — recebem sufixo
    numérico (_1, _2 ...).

    Args:
        df: DataFrame com colunas a normalizar.

    Returns:
        pd.DataFrame: cópia do DataFrame com colunas padronizadas.
    """
    df = df.copy()
    cleaned: list[str] = [_safe_column_name(_slugify_column(c)) for c in df.columns]

    # Resolve duplicatas adicionando sufixo incremental
    seen: dict[str, int] = {}
    unique: list[str] = []
    for col in cleaned:
        if col in seen:
            seen[col] += 1
            unique.append(f"{col}_{seen[col]}")
        else:
            seen[col] = 0
            unique.append(col)

    df.columns = unique
    return df


def save_csv(
    df: pd.DataFrame,
    table_name: str,
    output_dir: str | None = None,
) -> Path:
    """
    Salva o DataFrame como arquivo CSV com timestamp no nome.

    Nome gerado: {table_name}_{YYYYMMDD_HHMMSS}UTC.csv
    Codificação: UTF-8 com BOM (utf-8-sig) para compatibilidade com Excel.

    Args:
        df         : DataFrame a exportar.
        table_name : nome base do arquivo (sem extensão).
        output_dir : diretório de destino. Usa CSV_OUTPUT_DIR do config se omitido.

    Returns:
        Path: caminho absoluto do arquivo gerado.

    Raises:
        OSError: se não for possível criar o diretório ou gravar o arquivo.
    """
    directory = Path(output_dir or CSV_OUTPUT_DIR)
    directory.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now(tz=timezone.utc).strftime("%Y%m%d_%H%M%S")
    filepath = directory / f"{table_name}_{timestamp}UTC.csv"

    df.to_csv(filepath, index=False, encoding="utf-8-sig")

    logger.info("CSV exportado → %s (%d linha(s))", filepath, len(df))
    return filepath


# ===========================================================================
# BaseIngestor — contrato abstrato do pipeline
# ===========================================================================

class BaseIngestor(ABC):
    """
    Contrato de ingestão para a Zona Bronze.

    Subclasses concretas devem implementar apenas:
        - table_name (property) → nome da tabela de destino
        - extract()             → DataFrame com os dados brutos da API

    O método run() orquestra o ciclo completo e não deve ser sobrescrito
    (marcado com @final). A extensão é feita sobrescrevendo _source_url()
    ou os atributos de classe abaixo.

    Atributos configuráveis por subclasse:
        load_strategy ("append" | "replace")     : estratégia de persistência.
        dual_layer    (bool)                     : ver run() — grava também uma
                                                    cópia crua em DB_SCHEMA (bronze)
                                                    antes de normalizar as colunas.
    """

    load_strategy: Literal["append", "replace"] = "append"
    dual_layer: bool = False

    def __init__(self, engine: Engine | None = None) -> None:
        self._engine: Engine = engine or get_engine()

    # -- Interface obrigatória -----------------------------------------------

    @property
    @abstractmethod
    def table_name(self) -> str:
        """Nome da tabela bronze de destino (sem schema)."""

    @abstractmethod
    def extract(self) -> pd.DataFrame:
        """
        Consulta a API e retorna os dados brutos como DataFrame.
        Deve chamar json_to_dataframe() internamente.
        Não aplica regras de negócio.
        """

    # -- Pipeline principal (não sobrescrever) --------------------------------

    @final
    def run(self) -> "IngestorResult":
        """
        Executa o pipeline completo e retorna métricas estruturadas.

            1. extract()            → DataFrame bruto da API
            2. _load_raw()          → se dual_layer=True, grava o DataFrame bruto
                                       (colunas originais da API + auditoria) em
                                       DB_SCHEMA (bronze), antes de normalizar
            3. normalize_columns()  → padroniza nomes de colunas
            3.5 _select_columns()   → projeta para as colunas consumidas por
                                       prata/ouro (bronze enxuto); default no-op
            4. _add_audit_columns() → adiciona metadados de rastreabilidade
            5. _load()              → persiste no PostgreSQL — em DB_SCHEMA_SILVER
                                       (prata) se dual_layer=True, senão DB_SCHEMA
                                       (bronze, comportamento padrão)

        Ingestores com dual_layer=False (o padrão — ex: ArbovirosesIngestor) mantêm
        o comportamento original: uma única gravação, em DB_SCHEMA (bronze).

        Bronze e prata não são exportados em CSV — apenas persistidos no
        PostgreSQL. `save_csv()` continua disponível como utilitário standalone
        para as tabelas ouro (ver pipeline/transform.py).

        Retorna IngestorResult com status, linhas carregadas e duração.
        Exceções são capturadas e registradas sem propagar.
        """
        start = time.monotonic()
        logger.info("[%s] ▶ Iniciando ingestão → %s", self.__class__.__name__, self.table_name)

        try:
            # Etapa 1 — Extração
            raw_df = self.extract()
            if raw_df.empty:
                logger.warning("[%s] API retornou dados vazios. Ingestão cancelada.", self.__class__.__name__)
                return IngestorResult(
                    name=self.__class__.__name__,
                    table=self.table_name,
                    success=False,
                    error="API retornou dados vazios.",
                    duration_sec=time.monotonic() - start,
                )
            logger.debug("[%s] extract: %d linha(s), %d coluna(s).", self.__class__.__name__, len(raw_df), len(raw_df.columns))

            # Etapa 2 — Cópia crua na camada bronze (somente ingestores dual_layer)
            if self.dual_layer:
                self._load_raw(raw_df)

            # Etapa 3 — Normalização de colunas
            df = normalize_columns(raw_df)

            # Etapa 3.5 — Projeção para as colunas consumidas por prata/ouro
            df = self._select_columns(df)

            # Etapa 4 — Colunas de auditoria
            df = self._add_audit_columns(df)

            # Etapa 5 — Persistência no PostgreSQL
            target_schema = DB_SCHEMA_SILVER if self.dual_layer else DB_SCHEMA
            rows_loaded = self._load(df, schema=target_schema)
            logger.info(
                "[%s] ✔ %d registro(s) → \"%s\".\"%s\"",
                self.__class__.__name__, rows_loaded, target_schema, self.table_name,
            )

            return IngestorResult(
                name=self.__class__.__name__,
                table=self.table_name,
                success=True,
                rows_loaded=rows_loaded,
                duration_sec=time.monotonic() - start,
            )

        except Exception as exc:
            logger.error(
                "[%s] ✘ Falha na ingestão: %s",
                self.__class__.__name__, exc, exc_info=True,
            )
            return IngestorResult(
                name=self.__class__.__name__,
                table=self.table_name,
                success=False,
                error=str(exc),
                duration_sec=time.monotonic() - start,
            )

    # -- Métodos internos (sobrescrevíveis) -----------------------------------

    def _select_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Hook de projeção de colunas antes da persistência. O padrão não filtra
        nada (retorna o DataFrame inteiro). Subclasses sobrescrevem para manter
        apenas as colunas que a prata/ouro consome — bronze enxuto (só o que é
        usado a jusante), em vez do payload completo da API.

        Chamado por run() entre normalize_columns() e _add_audit_columns(), então
        as três colunas de auditoria entram de qualquer forma (não precisam constar
        da keep-list da subclasse).
        """
        return df

    def _add_audit_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Adiciona três colunas de auditoria ao DataFrame antes da carga.

            dt_ingestao  : timestamp UTC do momento da carga.
            origem_api   : URL consultada (via _source_url()).
            status_carga : sempre "SUCESSO" neste ponto; erros são capturados em run().
        """
        df = df.copy()
        # Naive datetime (sem tzinfo) — mapeado pelo pandas/SQLAlchemy para
        # TIMESTAMP WITHOUT TIME ZONE no PostgreSQL, evitando ambiguidade de
        # fuso horário na coluna (o valor já está em UTC).
        df[BRONZE_AUDIT_COLUMN_INGESTION_DATE] = datetime.now(tz=timezone.utc).replace(tzinfo=None)
        df[BRONZE_AUDIT_COLUMN_SOURCE] = self._source_url()
        df[BRONZE_AUDIT_COLUMN_STATUS] = "SUCESSO"
        return df

    def _load_raw(self, raw_df: pd.DataFrame) -> int:
        """
        Persiste o DataFrame bruto (colunas exatamente como retornadas pela API,
        sem normalize_columns()) em DB_SCHEMA (bronze), com as mesmas colunas de
        auditoria da carga processada. Usado apenas por ingestores dual_layer=True,
        chamado por run() antes da normalização de colunas.

        Returns:
            int: número de linhas persistidas.
        """
        df = self._add_audit_columns(raw_df)
        with DatabaseManager(self._engine) as db:
            if self.load_strategy == "replace":
                return db.replace_dataframe(df, self.table_name, schema=DB_SCHEMA)
            return db.insert_dataframe(df, self.table_name, schema=DB_SCHEMA)

    def _load(self, df: pd.DataFrame, schema: str = DB_SCHEMA) -> int:
        """
        Persiste o DataFrame no PostgreSQL via DatabaseManager.

        Estratégias disponíveis (definidas pelo atributo load_strategy):
          "append"  → adiciona linhas. Cria a tabela se não existir.
          "replace" → TRUNCATE + INSERT. Preserva schema e índices.

        Args:
            df    : DataFrame já normalizado/auditado a persistir.
            schema: schema de destino. Usa DB_SCHEMA (bronze) se omitido —
                    ingestores dual_layer=True passam DB_SCHEMA_SILVER (prata).

        Returns:
            int: número de linhas persistidas.
        """
        with DatabaseManager(self._engine) as db:
            if self.load_strategy == "replace":
                return db.replace_dataframe(df, self.table_name, schema=schema)
            return db.insert_dataframe(df, self.table_name, schema=schema)

    def _source_url(self) -> str:
        """
        URL de origem consultada. Sobrescreva nas subclasses para rastreabilidade.
        """
        return "N/A"


# ===========================================================================
# IBGEIngestor — genérico para qualquer endpoint da API IBGE REST
# ===========================================================================

class IBGEIngestor(BaseIngestor):
    """
    Ingestor genérico para qualquer endpoint da API REST do IBGE.

    Em vez de criar uma subclasse por endpoint, este ingestor aceita
    uma função callable que recebe um IBGEClient e retorna os dados.
    Isso elimina duplicação de código para endpoints com estrutura similar.

    Args:
        table      : nome da tabela Bronze de destino.
        fetch_fn   : callable que recebe IBGEClient e retorna list[dict].
                     Exemplo: lambda client: client.get_estados()
        source_url : URL consultada (para auditoria).
        engine     : Engine SQLAlchemy opcional (usa Singleton se omitido).

    Exemplo de uso:
        from connectors.api_client import IBGEClient

        municipios_sp = IBGEIngestor(
            table="municipios_sp",
            fetch_fn=lambda c: c.get_municipios_por_uf(35),
            source_url="https://servicodados.ibge.gov.br/api/v1/localidades/estados/35/municipios",
        )
    """

    dual_layer: bool = True

    def __init__(
        self,
        table: str,
        fetch_fn: Callable[[IBGEClient], list[dict[str, Any]]],
        source_url: str = "",
        engine: Engine | None = None,
    ) -> None:
        super().__init__(engine)
        self._table = table
        self._fetch_fn = fetch_fn
        self._url = source_url

    @property
    def table_name(self) -> str:
        return self._table

    def extract(self) -> pd.DataFrame:
        """
        Executa fetch_fn usando IBGEClient como context manager,
        garantindo que a Session HTTP seja sempre fechada ao final.

        Converte o retorno (list[dict]) em DataFrame via json_to_dataframe(),
        que achata automaticamente campos aninhados com pd.json_normalize().
        """
        logger.debug("[IBGEIngestor:%s] Abrindo IBGEClient...", self._table)
        with IBGEClient() as client:
            raw: list[dict[str, Any]] = self._fetch_fn(client)

        return json_to_dataframe(raw, sidra_format=False)

    def _source_url(self) -> str:
        return self._url


# ===========================================================================
# SIDRAIngestor — genérico para qualquer tabela do SIDRA
# ===========================================================================

class SIDRAIngestor(BaseIngestor):
    """
    Ingestor genérico para qualquer tabela da API SIDRA do IBGE.

    Todos os parâmetros da URL SIDRA são configuráveis no construtor,
    permitindo ingerir qualquer tabela sem criar novas subclasses.

    Args:
        table         : nome da tabela Bronze de destino.
        tabela        : código numérico da tabela SIDRA (ex: "1612").
        nivel         : nível territorial com prefixo n (ex: "n1", "n3", "n6").
                        Use SIDRAClient.NIVEIS para referência.
        localidade    : código IBGE da localidade ou "all" para todas.
        variavel      : código da variável ou "allxp" para todas sem percentual.
        periodo       : código do período ou "last" para o mais recente.
        classificacao : filtro de classificação opcional.
        dual_layer    : sobrescreve o padrão da classe (True — grava bronze bruto
                        + prata normalizada). Usado com False pelas tabelas do
                        Censo 2022 cuja camada prata é construída depois, por
                        consolidação de várias tabelas bronze (ver
                        pipeline/transform.py) em vez de 1:1 por ingestor.
        keep_columns  : se definido, o bronze guarda apenas estas colunas
                        (normalizadas) + as de auditoria — o subconjunto que a
                        prata/ouro consome, em vez de toda a resposta SIDRA. None
                        (padrão) mantém todas as colunas (comportamento anterior).
                        As tabelas do Censo 2022 passam a lista computada de cada
                        _CensoTable em main.py (ver _censo_keep_columns).
        engine        : Engine SQLAlchemy opcional.

    Exemplos:
        # População residente por estado — último censo
        SIDRAIngestor(
            table="populacao_por_estado",
            tabela="1612",
            nivel="n3",
        )

        # PIB municipal para todos os municípios
        SIDRAIngestor(
            table="pib_municipios",
            tabela="5938",
            nivel="n6",
            variavel="37",
        )
    """

    dual_layer: bool = True

    def __init__(
        self,
        table: str,
        tabela: str,
        nivel: str = "n1",
        localidade: str = "all",
        variavel: str = "allxp",
        periodo: str = "last",
        classificacao: str | None = None,
        dual_layer: bool | None = None,
        keep_columns: list[str] | None = None,
        engine: Engine | None = None,
    ) -> None:
        super().__init__(engine)
        self._table = table
        self._tabela = tabela
        self._nivel = nivel
        self._localidade = localidade
        self._variavel = variavel
        self._periodo = periodo
        self._classificacao = classificacao
        self._keep_columns = keep_columns
        if dual_layer is not None:
            self.dual_layer = dual_layer

    @property
    def table_name(self) -> str:
        return self._table

    def _select_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Mantém só as colunas de keep_columns que existem no DataFrame (bronze
        enxuto). Se keep_columns for None, não filtra — retorna o DataFrame inteiro.
        A checagem de existência tolera fontes onde alguma coluna esperada faltar
        (ex: variação de schema entre tabelas SIDRA)."""
        if self._keep_columns is None:
            return df
        keep = [c for c in self._keep_columns if c in df.columns]
        return df[keep]

    def extract(self) -> pd.DataFrame:
        """
        Consulta a tabela SIDRA configurada e converte o resultado em DataFrame.

        A API SIDRA retorna a primeira linha como cabeçalho de nomes de colunas.
        json_to_dataframe(sidra_format=True) trata esse formato automaticamente:
            - Linha 0: mapeamento de chaves → nomes descritivos das colunas
            - Linhas 1+: registros reais com colunas renomeadas
        """
        logger.debug(
            "[SIDRAIngestor:%s] tabela=%s | nivel=%s | periodo=%s",
            self._table, self._tabela, self._nivel, self._periodo,
        )
        with SIDRAClient() as client:
            raw: list[dict[str, Any]] = client.get_tabela(
                tabela=self._tabela,
                nivel=self._nivel,
                localidade=self._localidade,
                variavel=self._variavel,
                periodo=self._periodo,
                classificacao=self._classificacao,
            )

        return json_to_dataframe(raw, sidra_format=True)

    def _source_url(self) -> str:
        """Reconstrói a URL SIDRA consultada para registro de auditoria."""
        from config.config import SIDRA_BASE_URL
        return (
            f"{SIDRA_BASE_URL}/values/t/{self._tabela}"
            f"/{self._nivel}/{self._localidade}"
            f"/v/{self._variavel}/p/{self._periodo}"
        )


# ===========================================================================
# ArbovirosesIngestor — genérico para uma doença/ano das bases de arboviroses
# ===========================================================================

class ArbovirosesIngestor(BaseIngestor):
    """
    Ingestor genérico para uma doença/ano das bases de arboviroses (SINAN/S3).

    Cada doença (dengue, chikungunya, zika) é distribuída pelo Ministério da
    Saúde como um ZIP por ano. Uma instância desta classe cobre um único par
    (doença, ano); múltiplas instâncias — uma por ano — alimentam a mesma
    tabela.

    Diferente dos demais ingestores, processa em **lotes** (via
    ArbovirosesClient.iter_casos() + DatabaseManager.copy_dataframe()) em vez
    de montar um único DataFrame com o ano inteiro — anos de epidemia grande
    de dengue (2016, 2019, 2024) chegam a milhões de casos; um DataFrame
    único desse tamanho já foi medido em ~6-7GB de RSS para um ano bem menor
    (2020, 1,5M casos), e a inserção via INSERT em lote levou ~27min só para
    esse ano. Por isso run() é sobrescrito (ver docstring de run() abaixo).

    Args:
        doenca    : chave da doença ("dengue", "chikungunya" ou "zika").
        ano       : ano da base a ingerir (ex: 2020).
        batch_size: registros por lote processado/gravado por vez — controla
                    o pico de memória (independente do tamanho do ano).
        engine    : Engine SQLAlchemy opcional (usa Singleton se omitido).

    Exemplo de uso:
        ArbovirosesIngestor(doenca="dengue", ano=2020)
    """

    # Campos de controle interno do SINAN (ficha genérica "Notificação
    # Individual") sem relevância para arboviroses, ou responsáveis por
    # divergência de colunas entre lotes de um mesmo ano — IN_VINCULA indica
    # vinculação a notificações de hanseníase/tuberculose; CS_SUSPEIT
    # especifica a suspeita para sarampo/rubéola/meningite/AIDS; os demais
    # (CS_FLXRET, FLXRECEBI, TPUNINOT, DT_NASC) são campos de fluxo/controle
    # nem sempre presentes no mesmo conjunto de registros. Removidos do
    # DataFrame antes de qualquer persistência, quando presentes.
    _EXCLUDED_COLUMNS: tuple[str, ...] = (
        "IN_VINCULA", "CS_SUSPEIT", "CS_FLXRET", "FLXRECEBI", "TPUNINOT", "DT_NASC",
    )

    def __init__(
        self,
        doenca: str,
        ano: int,
        batch_size: int = 50_000,
        engine: Engine | None = None,
    ) -> None:
        super().__init__(engine)
        self._doenca = doenca
        self._ano = ano
        self._batch_size = batch_size

    @property
    def table_name(self) -> str:
        return f"arboviroses_{self._doenca}"

    def _clean_batch(self, records: list[dict[str, Any]]) -> pd.DataFrame:
        """Converte um lote de registros brutos em DataFrame pronto para persistir:
        normaliza os nomes de coluna, projeta para a keep-list SINAN relevante
        (bronze enxuto — só o que a prata/ouro consome, ver
        pipeline/arboviroses_columns.relevant_columns) e adiciona as colunas de
        auditoria — etapas 3, 3.5 e 4 de BaseIngestor.run(), aplicadas por lote em
        vez de sobre o ano inteiro de uma vez.

        A projeção positiva torna o antigo drop de _EXCLUDED_COLUMNS desnecessário
        (esses campos simplesmente não constam da keep-list); _EXCLUDED_COLUMNS
        permanece definido só para o extract() avulso."""
        df = json_to_dataframe(records, sidra_format=False)
        df = normalize_columns(df)
        keep = relevant_columns(df.columns, self._doenca)
        return self._add_audit_columns(df[keep])

    def run(self) -> "IngestorResult":
        """
        Sobrescreve BaseIngestor.run() — única exceção deliberada ao ciclo
        padrão (extract() único → normalize → audit → load único) nesta
        classe. Em vez disso, itera ArbovirosesClient.iter_casos() em lotes:
        cada lote é limpo (_clean_batch) e gravado via
        DatabaseManager.copy_dataframe() antes do próximo ser lido — o pico
        de memória fica limitado ao tamanho de um lote, não ao ano inteiro,
        e o COPY é bem mais rápido que o INSERT em lote usado pelos demais
        ingestores.

        dual_layer não se aplica aqui (sempre False, herdado de BaseIngestor)
        — como antes, grava só em bronze.

        Retorna IngestorResult com o total de linhas somado de todos os lotes.
        Exceções são capturadas e registradas sem propagar, como no run() padrão.
        """
        start = time.monotonic()
        logger.info("[%s] ▶ Iniciando ingestão em lotes → %s", self.__class__.__name__, self.table_name)

        total_rows = 0
        try:
            with ArbovirosesClient() as client:
                for i, records in enumerate(
                    client.iter_casos(self._doenca, self._ano, batch_size=self._batch_size), start=1,
                ):
                    df = self._clean_batch(records)
                    with DatabaseManager(self._engine) as db:
                        rows = db.copy_dataframe(df, self.table_name, schema=DB_SCHEMA)
                    total_rows += rows
                    logger.info(
                        "[%s] lote %d: %d linha(s) (%d total até agora)",
                        self.table_name, i, rows, total_rows,
                    )

            if total_rows == 0:
                logger.warning("[%s] API retornou dados vazios. Ingestão cancelada.", self.__class__.__name__)
                return IngestorResult(
                    name=self.__class__.__name__,
                    table=self.table_name,
                    success=False,
                    error="API retornou dados vazios.",
                    duration_sec=time.monotonic() - start,
                )

            logger.info(
                "[%s] ✔ %d registro(s) → \"%s\".\"%s\"",
                self.__class__.__name__, total_rows, DB_SCHEMA, self.table_name,
            )
            return IngestorResult(
                name=self.__class__.__name__,
                table=self.table_name,
                success=True,
                rows_loaded=total_rows,
                duration_sec=time.monotonic() - start,
            )

        except Exception as exc:
            logger.error(
                "[%s] ✘ Falha na ingestão: %s",
                self.__class__.__name__, exc, exc_info=True,
            )
            return IngestorResult(
                name=self.__class__.__name__,
                table=self.table_name,
                success=False,
                error=str(exc),
                duration_sec=time.monotonic() - start,
            )

    def extract(self) -> pd.DataFrame:
        """
        Não é usado por run() (sobrescrito nesta classe para processar em
        lotes — ver acima) — mantido só para satisfazer o contrato abstrato
        de BaseIngestor e para uso avulso/manual (ex: inspecionar uma
        doença/ano pequena interativamente sem gravar no banco). Carrega o
        ano inteiro em memória via ArbovirosesClient.get_casos(); não usar
        para anos de alto volume (dengue 2016/2019/2024) fora do fluxo
        normal de run().
        """
        logger.debug(
            "[ArbovirosesIngestor:%s] doenca=%s | ano=%d",
            self.table_name, self._doenca, self._ano,
        )
        with ArbovirosesClient() as client:
            raw: list[dict[str, Any]] = client.get_casos(self._doenca, self._ano)

        df = json_to_dataframe(raw, sidra_format=False)
        present = [c for c in self._EXCLUDED_COLUMNS if c in df.columns]
        if present:
            df = df.drop(columns=present)
        return df

    def _source_url(self) -> str:
        return ArbovirosesClient.build_url(self._doenca, self._ano)


# ===========================================================================
# Orchestrator — coordena a execução de todos os ingestores
# ===========================================================================

class Orchestrator:
    """
    Executa todos os ingestores registrados e consolida o resultado.

    Cada ingestor é executado de forma isolada: uma falha individual
    não interrompe os demais (tolerância a falhas por ingestor).

    Args:
        ingestors: lista de instâncias de BaseIngestor a executar.

    Exemplo:
        orchestrator = Orchestrator([
            IBGEIngestor("municipios", lambda c: c.get_todos_municipios()),
            SIDRAIngestor("populacao", tabela="1612", nivel="n3"),
        ])
        results = orchestrator.run_all()
    """

    def __init__(self, ingestors: list[BaseIngestor]) -> None:
        self._ingestors = ingestors

    def run_all(self) -> list["IngestorResult"]:
        """
        Executa todos os ingestores sequencialmente.

        Registra o início e o fim de cada ingestor no log.
        Captura exceções individuais sem propagar para o chamador.

        Returns:
            list[IngestorResult]: resultado de cada ingestor, na mesma
                                  ordem em que foram registrados.
        """
        total = len(self._ingestors)
        results: list[IngestorResult] = []

        logger.info("=" * 55)
        logger.info(" Pipeline Bronze iniciado | %d ingestor(es)", total)
        logger.info("=" * 55)

        for idx, ingestor in enumerate(self._ingestors, start=1):
            name = ingestor.__class__.__name__
            logger.info("[%d/%d] Executando %s...", idx, total, name)
            result = ingestor.run()
            results.append(result)

        succeeded = sum(1 for r in results if r.success)
        failed = [r.table for r in results if not r.success]

        logger.info("=" * 55)
        logger.info(
            " Pipeline Bronze finalizado | %d/%d com sucesso", succeeded, total
        )
        if failed:
            logger.warning(" Falhas: %s", ", ".join(failed))
        logger.info("=" * 55)

        return results
