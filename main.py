"""
main.py
-------
Ponto de entrada do pipeline Bronze Zone.

Fluxo:
    1. Configurar logging
    2. Pre-flight: criar banco, verificar conexão, garantir schemas Bronze/Prata/Ouro
    3. Menu interativo (_prompt_start_point()) — escolhe o ponto de partida:
         "completo" — registra ingestores, roda via Orchestrator (grava
             bronze/prata 1:1), confirma (input()) e consolida prata/ouro
             (Censo 2022 + Arboviroses)
         "prata"    — pula a ingestão (bronze já populado no banco de uma
             execução anterior) e consolida prata/ouro
         "ouro"     — pula ingestão e prata (ambos já populados) e
             reconstrói só o ouro a partir da prata existente
    4. Gerar e registrar relatório de execução
    5. Retornar código de saída

Para adicionar uma nova fonte de dados:
    → Adicione uma nova instância em build_ingestors().
      Use IBGEIngestor para endpoints REST ou SIDRAIngestor para tabelas SIDRA.
    → Nenhuma outra mudança é necessária no restante do código.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

from config.config import DB_NAME, DB_SCHEMA, DB_SCHEMA_GOLD, DB_SCHEMA_SILVER, DB_SERVER
from config.database import ensure_database, ensure_schema, get_engine, test_connection
from connectors.api_client import ArbovirosesClient
from logger import setup_logging
from pipeline.etl import (
    ArbovirosesIngestor,
    IBGEIngestor,
    IngestorResult,
    Orchestrator,
    SIDRAIngestor,
)
from pipeline.transform import (
    CensoSource,
    RatioSpec,
    build_gold_indicadores_arboviroses,
    build_gold_perfil_municipal,
    build_prata_arboviroses,
    build_prata_block,
)

# ---------------------------------------------------------------------------
# Setup de logging — deve ser o primeiro passo
# ---------------------------------------------------------------------------
setup_logging()
logger = logging.getLogger(__name__)


# ===========================================================================
# Censo Demográfico 2022 (SIDRA) — Mapeamento_Variaveis_Dados_Agregados.md
# ===========================================================================
#
# Cada linha abaixo descreve uma tabela SIDRA usada tanto para registrar o
# ingestor bronze (build_ingestors) quanto para orientar a consolidação
# bronze → prata por bloco (ver _consolidate_censo_2022() e
# pipeline/transform.py). classificacao_cols só é usado na consolidação —
# são os nomes de coluna (já normalizados) das dimensões de classificação a
# pivotar; tabelas sem quebra de categoria (classificacao=None) não usam.

@dataclass(frozen=True)
class _CensoTable:
    table: str                              # nome da tabela bronze == table_name do SIDRAIngestor
    tabela: str                             # código da tabela SIDRA
    variable_label: str                     # rótulo do mapeamento -> nome/prefixo de coluna prata
    classificacao: str | None = None        # query SIDRA usada na extração bronze
    prata_variavel_codigo: str | None = None    # filtra a variável na consolidação prata
    classificacao_cols: tuple[str, ...] = field(default_factory=tuple)  # dimensões a pivotar
    # Categorias (texto bruto da SIDRA) a excluir do pivot na consolidação prata —
    # usado para achatar classificações hierárquicas a "Total + nível 1", descartando
    # as subcategorias de nível 2 (ver CensoSource.exclude_categories em
    # pipeline/transform.py).
    exclude_categories: tuple[str, ...] = field(default_factory=tuple)
    # Se definido, a fonte vira uma única coluna de razão (proxy %) na consolidação
    # prata, em vez de pivot — ver RatioSpec/CensoSource.derive_ratio em
    # pipeline/transform.py. classificacao (extração bronze) ainda é necessária para
    # trazer a quebra de categorias que a razão consome.
    derive_ratio: RatioSpec | None = None


# Recorte para o estudo socioeconômico × arboviroses: mantém-se um conjunto
# enxuto de indicadores plausivelmente ligados à transmissão de dengue/
# chikungunya/zika (Aedes aegypti). Fontes removidas por serem proxies
# redundantes de renda/ocupação neste recorte: censo_renda_trabalho (rendimento
# nominal do trabalho — redundante com renda per capita), censo_situacao_ocupacao
# e censo_nivel_ocupacao (redundantes com taxa_desemprego).
CENSO_SOCIOECONOMICO: list[_CensoTable] = [
    _CensoTable("censo_taxa_analfabetismo", "10135", "Taxa de analfabetismo"),
    _CensoTable(
        # Pivot bruto (11 faixas) reduzido na prata a dois proxies de pobreza
        # (pct_renda_ate_quarto_sm, pct_sem_rendimento) por
        # _derive_socioeconomico_rates (ver pipeline/transform.py).
        "censo_renda_percapita_classes", "10296",
        "Classes de rendimento domiciliar per capita",
        classificacao="c386/all",
        classificacao_cols=("classes_de_rendimento_nominal_mensal_domiciliar_per_capita",),
    ),
    _CensoTable(
        "censo_renda_percapita_valor", "10295",
        "Renda domiciliar per capita", prata_variavel_codigo="13431",
    ),
    _CensoTable(
        # Única fonte da condição em relação à força de trabalho — a consolidação
        # prata (build_prata_block → _derive_socioeconomico_rates, ver
        # pipeline/transform.py) reduz o pivot bruto a uma coluna "taxa_desemprego".
        "censo_forca_trabalho_idade", "6580",
        "Condição em relação à força de trabalho",
        classificacao="c629/all",
        classificacao_cols=("condicao_em_relacao_a_forca_de_trabalho_e_condicao_de_ocupacao",),
    ),
]

# Removidas do recorte de arboviroses (sem relação plausível com a transmissão do
# Aedes): censo_migracao_municipio, censo_migracao_pais e os três blocos de
# deslocamento pendular (censo_deslocamento_retorno/tempo/transporte).
CENSO_DEMOGRAFICO_URBANO: list[_CensoTable] = [
    _CensoTable(
        "censo_densidade_populacional", "4714",
        "Densidade demográfica", prata_variavel_codigo="614",
    ),
    _CensoTable(
        "censo_populacao_residente", "4714",
        "População residente", prata_variavel_codigo="93",
    ),
    _CensoTable(
        "censo_densidade_domiciliar", "4712",
        "Média de moradores por domicílio", prata_variavel_codigo="5930",
    ),
    _CensoTable(
        # Pivot (5 faixas) reduzido a uma taxa de adensamento excessivo
        # (> 2 moradores por dormitório / total) — proxy de aglomeração domiciliar.
        "censo_moradores_por_dormitorio", "9933",
        "Moradores por dormitório",
        classificacao="c1975/all",
        derive_ratio=RatioSpec(
            name="pct_domicilios_adensados",
            category_col="numero_de_moradores_por_comodos_utilizados_como_dormitorio",
            numerator_categories=(
                "Mais de 2 moradores até 3 moradores",
                "Mais de 3 moradores",
            ),
        ),
    ),
    _CensoTable(
        # Pivot (urbana/rural/total) reduzido a pct_populacao_urbana — o Aedes
        # aegypti é urbano, então o grau de urbanização é preditor direto.
        "censo_populacao_urbana_rural", "9923",
        "População por situação do domicílio",
        classificacao="c1/all",
        derive_ratio=RatioSpec(
            name="pct_populacao_urbana",
            category_col="situacao_do_domicilio",
            numerator_categories=("Urbana",),
        ),
    ),
]

# Cada bloco de saneamento (dezenas de categorias) é reduzido a um único proxy
# percentual de precariedade — a via mecanicamente ligada a criadouro de Aedes
# (água armazenada por falta de rede, lixo/água parada). Deixados de fora deste
# recorte: as versões "_domicilios" (redundantes com "moradores"),
# censo_agua_canalizacao_moradores (redundante com a rede geral, 36 colunas) e
# censo_estabelecimentos_entorno.
CENSO_INFRA_SANEAMENTO: list[_CensoTable] = [
    _CensoTable(
        "censo_esgotamento_moradores", "7555",
        "Tipo de esgotamento sanitário",
        classificacao="c11558/all",
        derive_ratio=RatioSpec(
            name="pct_esgoto_inadequado",
            category_col="tipo_de_esgotamento_sanitario",
            # "adequado" = ligado à rede geral/pluvial ou fossa ligada à rede
            # (categoria-pai de nível 1); complemento (1 - adequado/total) = fração
            # sem esgotamento adequado.
            numerator_categories=("Rede geral, rede pluvial ou fossa ligada à rede",),
            complement=True,
        ),
    ),
    _CensoTable(
        "censo_coleta_lixo_moradores", "9541",
        "Destino do lixo",
        classificacao="c67/all",
        derive_ratio=RatioSpec(
            name="pct_sem_coleta_lixo",
            category_col="destino_do_lixo",
            numerator_categories=("Coletado",),
            complement=True,  # 1 - coletado/total = fração sem coleta de lixo
        ),
    ),
    _CensoTable(
        "censo_agua_rede_moradores", "6894",
        "Forma de abastecimento de água",
        classificacao="c1821/all",
        derive_ratio=RatioSpec(
            name="pct_sem_agua_rede_geral",
            # Coluna de rótulo truncada+hash (nome original > 63 bytes) — ver
            # histórico em _safe_column_name (pipeline/etl.py).
            category_col="existencia_de_ligacao_a_rede_geral_de_distribuicao_de_ag_36cfc0",
            # "adequado" = possui ligação à rede geral E a usa como forma principal;
            # complemento = fração que depende de fonte alternativa (armazenamento
            # em casa -> criadouro).
            numerator_categories=("Possui ligação à rede geral e a utiliza como forma principal",),
            complement=True,
        ),
    ),
]

# Nome da tabela prata de bloco -> tabelas SIDRA que a compõem
CENSO_BLOCKS: dict[str, list[_CensoTable]] = {
    "censo_socioeconomico": CENSO_SOCIOECONOMICO,
    "censo_demografico_urbano": CENSO_DEMOGRAFICO_URBANO,
    "censo_infra_saneamento": CENSO_INFRA_SANEAMENTO,
}

# Tabelas SIDRA legadas (sem equivalente no Censo 2022) que entram direto no ouro
CENSO_LEGACY_SOURCES: list[CensoSource] = [
    CensoSource("bronze_pib", "PIB a precos correntes", schema=DB_SCHEMA_SILVER),
]


def build_ingestors() -> list:
    """
    Declara e retorna todos os ingestores que o pipeline deve executar.

    Como adicionar uma nova API:
        IBGEIngestor — qualquer endpoint da API REST do IBGE:
            IBGEIngestor(
                table="nome_tabela_bronze",
                fetch_fn=lambda c: c.metodo_do_cliente(),
                source_url="https://url-para-auditoria",
            )

        SIDRAIngestor — qualquer tabela do SIDRA:
            SIDRAIngestor(
                table="nome_tabela_bronze",
                tabela="codigo_tabela_sidra",
                nivel="n3",  # n1=Brasil, n2=Região, n3=Estado, n6=Município
            )

    Endpoints disponíveis no IBGEClient:
        get_estados()              → 27 UFs com sigla, nome e região
        get_todos_municipios()     → ~5.570 municípios do Brasil
        get_municipios_por_uf(id)  → municípios de uma UF específica
        get_agregados()            → catálogo de pesquisas do IBGE
        get_periodos_agregado(id)  → períodos de um agregado

    Exemplos adicionais (descomente para ativar):
        IBGEIngestor(
            table="municipios_sp",
            fetch_fn=lambda c: c.get_municipios_por_uf(35),
            source_url=".../localidades/estados/35/municipios",
        ),
        SIDRAIngestor(table="pib_municipios",  tabela="5938", nivel="n6"),
        SIDRAIngestor(table="populacao_total", tabela="1612", nivel="n1"),
    """
    return [
        # # ------------------------------------------------------------------
        # # Localidades — API REST IBGE
        # # ------------------------------------------------------------------
        # IBGEIngestor(
        #     table="estados",
        #     fetch_fn=lambda c: c.get_estados(),
        #     source_url=(
        #         "https://servicodados.ibge.gov.br"
        #         "/api/v1/localidades/estados"
        #     ),
        # ),
        # IBGEIngestor(
        #     table="municipios",
        #     fetch_fn=lambda c: c.get_todos_municipios(),
        #     source_url=(
        #         "https://servicodados.ibge.gov.br"
        #         "/api/v1/localidades/municipios"
        #     ),
        # ),
        # ------------------------------------------------------------------
        # Censo Demográfico 2022 — SIDRA (Mapeamento_Variaveis_Dados_Agregados.md)
        # 28 tabelas, uma por fonte, dual_layer=False (bronze bruto e completo —
        # todas as variáveis via variavel="allxp" e a classificação que expõe a
        # quebra real do indicador; ver docstring de CENSO_BLOCKS acima). A
        # camada prata destas tabelas não é gravada aqui: é consolidada depois,
        # em 3 tabelas por bloco, por _consolidate_censo_2022() (chamada em
        # main(), após o Orchestrator) usando pipeline/transform.py.
        #
        # Populacao_por_municipio (1612), bronze_analfabetismo (1378),
        # bronze_densidade (1301) e bronze_saneamento (1393) — a geração
        # anterior (2010/PNAD) destas tabelas — foram substituídas pelos
        # equivalentes 2022 abaixo (censo_populacao_residente,
        # censo_taxa_analfabetismo, censo_densidade_populacional,
        # censo_esgotamento_domicilios).
        # ------------------------------------------------------------------
        *[
            SIDRAIngestor(
                table=t.table,
                tabela=t.tabela,
                nivel="n6",
                variavel="allxp",
                classificacao=t.classificacao,
                dual_layer=False,
            )
            for tables in CENSO_BLOCKS.values()
            for t in tables
        ],

        # ------------------------------------------------------------------
        # PIB — SIDRA Tabela 5938
        # Produto Interno Bruto a preços correntes por município (n6)
        # Fonte: IBGE — Contas Regionais do Brasil
        # Sem equivalente no Censo 2022 — mantida a geração anterior.
        # ------------------------------------------------------------------
        # SIDRAIngestor(
        #     table="bronze_pib",
        #     tabela="5938",
        #     nivel="n6",
        #     variavel="37",   # Variável 37 = PIB a preços correntes (R$ mil)
        # ),

        # ------------------------------------------------------------------
        # Arboviroses — Ministério da Saúde (SINAN), S3, 2016-2026
        # Uma instância por (doença, ano); anos em ordem decrescente para que
        # o primeiro ano executado (o mais recente, com o conjunto de campos
        # tipicamente mais completo) defina as colunas da tabela via CREATE
        # automático — reduz o risco de falhas de "coluna inexistente" em
        # anos anteriores que tenham menos campos.
        # ------------------------------------------------------------------
        *[
            ArbovirosesIngestor(doenca=doenca, ano=ano)
            for doenca in ArbovirosesClient.SINAN_DISEASES
            for ano in sorted(ArbovirosesClient.SINAN_YEARS, reverse=True)
        ],
    ]


# ===========================================================================
# Pre-flight — verificações de infraestrutura antes do pipeline
# ===========================================================================

def _run_preflight() -> bool:
    """
    Executa as verificações de infraestrutura necessárias antes do pipeline.

    Sequência:
        1. Cria o banco de dados caso não exista
        2. Testa a conexão ativa com o banco configurado
        3. Cria os schemas Bronze, Prata e Ouro caso não existam

    Returns:
        bool: True se tudo está operacional, False em caso de qualquer falha.
              Falhas são registradas como CRITICAL no log.
    """
    logger.info("--- Pre-flight | servidor=%s | banco=%s ---", DB_SERVER, DB_NAME)

    # 1. Garantir existência do banco de dados
    try:
        ensure_database()
    except Exception as exc:
        logger.critical("Pre-flight FALHOU ao criar banco '%s': %s", DB_NAME, exc)
        return False

    # 2. Verificar conectividade
    engine = get_engine()
    if not test_connection(engine):
        logger.critical(
            "Pre-flight FALHOU: sem conexão com '%s/%s'. "
            "Verifique servidor e credenciais.",
            DB_SERVER, DB_NAME,
        )
        return False

    logger.info("Pre-flight: conexão com PostgreSQL verificada.")

    # 3. Garantir schemas Bronze (dados brutos), Prata (normalizados/consolidados)
    #    e Ouro (perfil municipal único)
    for schema in (DB_SCHEMA, DB_SCHEMA_SILVER, DB_SCHEMA_GOLD):
        try:
            ensure_schema(engine, schema=schema)
            logger.info("Pre-flight: schema '%s' verificado/criado.", schema)
        except Exception as exc:
            logger.critical("Pre-flight FALHOU ao criar schema '%s': %s", schema, exc)
            return False

    logger.info("--- Pre-flight concluído com sucesso ---")
    return True


# ===========================================================================
# Consolidação Censo 2022 — bronze → prata (blocos) → ouro (perfil único)
# ===========================================================================
#
# Separadas em duas funções (prata / ouro) para permitir que main() comece o
# fluxo em qualquer uma das duas camadas — ver _prompt_start_point(). Quando
# rodadas em sequência (fluxo completo ou "a partir da prata"), o resultado é
# idêntico ao _run_consolidation() de uma função só que existia antes dessa
# divisão.

def _build_prata_censo(engine) -> list[IngestorResult]:
    """
    Constrói as 3 tabelas prata do Censo 2022 (uma por bloco de
    Mapeamento_Variaveis_Dados_Agregados.md) a partir das tabelas bronze —
    pressupõe que elas já existem no banco (populadas por build_ingestors()
    + Orchestrator em alguma execução anterior, ou na mesma).

    Não são BaseIngestor (leem do próprio PostgreSQL, não de uma API
    externa), mas o resultado de cada bloco é empacotado como IngestorResult
    para aparecer no mesmo relatório de execução — uma falha em um bloco não
    impede os demais.
    """
    results: list[IngestorResult] = []

    for block_table, tables in CENSO_BLOCKS.items():
        start = time.monotonic()
        target = f"{DB_SCHEMA_SILVER}.{block_table}"
        try:
            sources = [
                CensoSource(
                    table=t.table,
                    variable_label=t.variable_label,
                    prata_variavel_codigo=t.prata_variavel_codigo,
                    classificacao_cols=list(t.classificacao_cols),
                    exclude_categories=t.exclude_categories,
                    derive_ratio=t.derive_ratio,
                )
                for t in tables
            ]
            rows = build_prata_block(engine, block_table, sources)
            results.append(IngestorResult(
                name="build_prata_block", table=target,
                success=True, rows_loaded=rows, duration_sec=time.monotonic() - start,
            ))
        except Exception as exc:
            logger.error("Falha ao consolidar bloco '%s': %s", block_table, exc, exc_info=True)
            results.append(IngestorResult(
                name="build_prata_block", table=target,
                success=False, error=str(exc), duration_sec=time.monotonic() - start,
            ))

    return results


def _build_gold_censo(engine) -> list[IngestorResult]:
    """
    Constrói ouro.perfil_socioeconomico_municipal a partir dos 3 blocos
    prata do Censo 2022 e da tabela prata legada (PIB — sem equivalente no
    Censo 2022) — pressupõe que a prata já existe no banco (via
    _build_prata_censo() em alguma execução anterior, ou na mesma).
    """
    results: list[IngestorResult] = []

    start = time.monotonic()
    gold_target = f"{DB_SCHEMA_GOLD}.perfil_socioeconomico_municipal"
    try:
        rows = build_gold_perfil_municipal(
            engine,
            block_tables=list(CENSO_BLOCKS.keys()),
            legacy_sources=CENSO_LEGACY_SOURCES,
        )
        results.append(IngestorResult(
            name="build_gold_perfil_municipal", table=gold_target,
            success=True, rows_loaded=rows, duration_sec=time.monotonic() - start,
        ))
    except Exception as exc:
        logger.error("Falha ao construir tabela ouro: %s", exc, exc_info=True)
        results.append(IngestorResult(
            name="build_gold_perfil_municipal", table=gold_target,
            success=False, error=str(exc), duration_sec=time.monotonic() - start,
        ))

    return results


# ===========================================================================
# Consolidação Arboviroses — bronze (caso a caso) → prata → ouro (indicadores)
# ===========================================================================
#
# Mesma divisão prata/ouro que _build_prata_censo()/_build_gold_censo() — ver
# comentário acima delas.

def _build_prata_arboviroses_all(engine) -> list[IngestorResult]:
    """
    Constrói prata.arboviroses_{doenca} para as 3 doenças (SINAN) a partir
    das tabelas bronze — pressupõe que elas já existem no banco (populadas
    por ArbovirosesIngestor em alguma execução anterior, ou na mesma).

    Não são BaseIngestor, mas o resultado de cada doença é empacotado como
    IngestorResult para entrar no mesmo relatório; uma falha em uma doença
    não impede as demais.
    """
    results: list[IngestorResult] = []

    for doenca in ['chikungunya', 'zika']:
        start = time.monotonic()
        target = f"{DB_SCHEMA_SILVER}.arboviroses_{doenca}"
        try:
            rows = build_prata_arboviroses(engine, doenca)
            results.append(IngestorResult(
                name="build_prata_arboviroses", table=target,
                success=True, rows_loaded=rows, duration_sec=time.monotonic() - start,
            ))
        except Exception as exc:
            logger.error("Falha ao consolidar prata de arboviroses '%s': %s", doenca, exc, exc_info=True)
            results.append(IngestorResult(
                name="build_prata_arboviroses", table=target,
                success=False, error=str(exc), duration_sec=time.monotonic() - start,
            ))

    return results


def _build_gold_arboviroses(engine) -> list[IngestorResult]:
    """
    Constrói ouro.indicadores_arboviroses_municipio a partir das 3 tabelas
    prata.arboviroses_{doenca} — pressupõe que já existem no banco (via
    _build_prata_arboviroses_all() em alguma execução anterior, ou na mesma).

    Depende de ouro.perfil_socioeconomico_municipal já existir (usada para a
    população na incidência por 100 mil habitantes) — ou seja, de
    _build_gold_censo() ter rodado antes, em algum momento.
    """
    results: list[IngestorResult] = []
    doencas = list(ArbovirosesClient.SINAN_DISEASES)

    start = time.monotonic()
    gold_target = f"{DB_SCHEMA_GOLD}.indicadores_arboviroses_municipio"
    try:
        rows = build_gold_indicadores_arboviroses(engine, doencas=doencas)
        results.append(IngestorResult(
            name="build_gold_indicadores_arboviroses", table=gold_target,
            success=True, rows_loaded=rows, duration_sec=time.monotonic() - start,
        ))
    except Exception as exc:
        logger.error("Falha ao construir tabela ouro de arboviroses: %s", exc, exc_info=True)
        results.append(IngestorResult(
            name="build_gold_indicadores_arboviroses", table=gold_target,
            success=False, error=str(exc), duration_sec=time.monotonic() - start,
        ))

    return results


# ===========================================================================
# Relatório de execução
# ===========================================================================

def _build_report(results: list[IngestorResult], pipeline_start: float) -> str:
    """
    Gera um relatório tabular ASCII com o resultado de cada ingestor.

    Colunas: Tabela | Status | Linhas | Duração
    Rodapé : totais consolidados (ingestores, linhas, tempo total).

    Args:
        results        : lista de IngestorResult retornada pelo Orchestrator.
        pipeline_start : timestamp do início do pipeline (time.monotonic()).

    Returns:
        str: relatório completo pronto para ser registrado no log.
    """
    total_elapsed = time.monotonic() - pipeline_start
    ts = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    # Larguras das colunas (incluindo espaços internos)
    W_TABLE  = 26
    W_STATUS = 8
    W_ROWS   = 9
    W_DUR    = 11
    W_LINE   = W_TABLE + W_STATUS + W_ROWS + W_DUR + 5

    sep = f"+{'-' * W_TABLE}+{'-' * W_STATUS}+{'-' * W_ROWS}+{'-' * W_DUR}+"

    def _row(table: str, status: str, rows: str, dur: str) -> str:
        """Formata uma linha da tabela com truncamento automático."""
        t = (table[: W_TABLE - 3] + "...") if len(table) > W_TABLE - 2 else table
        return (
            f"| {t:<{W_TABLE - 2}} "
            f"| {status:<{W_STATUS - 2}} "
            f"| {rows:>{W_ROWS - 2}} "
            f"| {dur:>{W_DUR - 2}} |"
        )

    lines: list[str] = [
        "",
        "=" * W_LINE,
        "  RELATORIO DE EXECUCAO  —  Bronze Zone Pipeline",
        f"  Data/Hora    : {ts}",
        f"  Servidor     : {DB_SERVER}",
        f"  Banco/Schemas: {DB_NAME} / {DB_SCHEMA} + {DB_SCHEMA_SILVER} + {DB_SCHEMA_GOLD}",
        "=" * W_LINE,
        sep,
        _row("Tabela", "Status", "Linhas", "Duracao"),
        sep,
    ]

    for r in results:
        status = "OK"    if r.success else "FALHA"
        rows   = str(r.rows_loaded) if r.success else "-"
        dur    = f"{r.duration_sec:.2f}s"
        lines.append(_row(r.table, status, rows, dur))

        if r.csv_path:
            lines.append(f"|   CSV: ...{os.sep}{os.path.basename(r.csv_path)}")
        if r.error:
            err_short = (r.error[:68] + "...") if len(r.error) > 68 else r.error
            lines.append(f"|   Erro: {err_short}")

    lines.append(sep)

    total_ingestors = len(results)
    ok              = sum(1 for r in results if r.success)
    falha           = total_ingestors - ok
    total_rows      = sum(r.rows_loaded for r in results)

    lines += [
        f"  Ingestores : {total_ingestors} total  |  {ok} OK  |  {falha} FALHA",
        f"  Linhas     : {total_rows} inseridas no SQL Server",
        f"  Tempo total: {total_elapsed:.2f}s",
        "=" * W_LINE,
        "",
    ]

    return "\n".join(lines)


# ===========================================================================
# Confirmação interativa entre etapas
# ===========================================================================

def _confirm_continue(prompt: str) -> bool:
    """
    Pausa a execução e pede confirmação do usuário via input() antes de
    prosseguir para a próxima etapa do pipeline.

    Args:
        prompt: pergunta exibida ao usuário (sem o sufixo "[s/N]:").

    Returns:
        bool: True se o usuário confirmar (entrada iniciada por "s"/"y",
              maiúscula ou minúscula); False para qualquer outra resposta
              (inclusive vazia — o padrão é não continuar).
    """
    resposta = input(f"{prompt} [s/N]: ").strip().lower()
    return resposta.startswith(("s", "y"))


def _prompt_start_point() -> str:
    """
    Menu inicial: pergunta de onde o pipeline deve começar. Útil para pular a
    ingestão (mais lenta, especialmente arboviroses) quando o bronze já está
    populado no banco, ou pular também a reconstrução da prata quando ela já
    está populada e só a tabela ouro precisa ser refeita.

    Returns:
        str: "completo" (padrão, ingestão + prata + ouro), "prata" (pula a
             ingestão — pressupõe bronze já populado, roda prata + ouro) ou
             "ouro" (pula ingestão e prata — pressupõe ambos já populados,
             roda só ouro).
    """
    print("\n=== Bronze Zone Pipeline ===")
    print("Escolha o ponto de partida:")
    print("  1) Fluxo completo (ingestão bronze/prata → consolidação prata/ouro)")
    print("  2) A partir da camada prata (bronze já populado no banco)")
    print("  3) A partir da camada ouro (bronze e prata já populados no banco)")
    resposta = input("Opção [1]: ").strip()
    return {"2": "prata", "3": "ouro"}.get(resposta, "completo")


# ===========================================================================
# Heartbeat — indicador de atividade durante etapas longas
# ===========================================================================

def _start_heartbeat(interval: int = 10) -> tuple[threading.Thread, threading.Event]:
    """
    Inicia uma thread em background que imprime "processando..." a cada
    `interval` segundos, para sinalizar que o pipeline continua ativo durante
    etapas sem log frequente (ex: download de ZIPs grandes de arboviroses,
    que pode levar minutos sem nenhuma saída no console).

    A thread é daemon (não impede o processo de encerrar) e para assim que
    stop_event é sinalizado — ver _stop_heartbeat().

    Args:
        interval: intervalo em segundos entre cada "processando...".

    Returns:
        (thread, stop_event): repassar ambos para _stop_heartbeat() ao final
        da etapa monitorada.
    """
    stop_event = threading.Event()

    def _loop() -> None:
        # stop_event.wait(interval) retorna True assim que set() é chamado,
        # interrompendo o loop na hora — não espera o intervalo completo.
        while not stop_event.wait(interval):
            print("processando...")

    thread = threading.Thread(target=_loop, daemon=True)
    thread.start()
    return thread, stop_event


def _stop_heartbeat(thread: threading.Thread, stop_event: threading.Event) -> None:
    """Sinaliza o encerramento do heartbeat e aguarda a thread finalizar."""
    stop_event.set()
    thread.join()


# ===========================================================================
# Ponto de entrada principal
# ===========================================================================

def main() -> int:
    """
    Orquestra o pipeline da Zona Bronze — três pontos de partida possíveis,
    escolhidos via menu interativo (_prompt_start_point()):

        "completo" (padrão) — Conectar ao PostgreSQL → Consumir APIs →
            Converter para DataFrame → Inserir na Bronze/Prata → Confirmação
            do usuário (input()) → Consolidar Censo 2022 (Prata/Ouro) →
            Consolidar Arboviroses (Prata/Ouro) → Gerar relatório

        "prata" — pula a ingestão (pressupõe bronze já populado no banco de
            uma execução anterior) → Consolidar Censo 2022 (Prata/Ouro) →
            Consolidar Arboviroses (Prata/Ouro) → Gerar relatório

        "ouro" — pula ingestão e a reconstrução da prata (pressupõe ambos já
            populados no banco) → Consolidar só o Ouro (Censo 2022 e
            Arboviroses, a partir da prata existente) → Gerar relatório

    Códigos de saída:
        0 — sucesso completo (todas as etapas executadas OK)
        1 — falha no pre-flight (banco/conexão indisponível)
        2 — pipeline executou, mas uma ou mais etapas falharam
    """
    pipeline_start = time.monotonic()

    logger.info("=" * 60)
    logger.info(
        " Bronze Zone Pipeline | %s",
        datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    )
    logger.info("=" * 60)

    # -- Etapa 1: Pre-flight -------------------------------------------------
    if not _run_preflight():
        logger.critical("Pipeline abortado na fase de pre-flight.")
        return 1

    # -- Etapa 2: Menu — de onde o pipeline deve começar ---------------------
    start_point = _prompt_start_point()
    logger.info("Ponto de partida escolhido: %s", start_point)

    results: list[IngestorResult] = []

    # -- Ramo "completo": registra ingestores e grava bronze/prata 1:1 -------
    if start_point == "completo":
        ingestors = build_ingestors()

        if not ingestors:
            logger.warning(
                "Nenhum ingestor registrado em build_ingestors(). "
                "Adicione instâncias de IBGEIngestor ou SIDRAIngestor."
            )
            return 0

        logger.info("%d ingestor(es) registrado(s) para execução.", len(ingestors))

        # Heartbeat ("processando...") a cada 10s enquanto roda — etapas como
        # o download de ZIPs grandes de arboviroses podem passar minutos sem
        # nenhuma linha de log, o que pareceria travado sem esse indicador.
        heartbeat_thread, heartbeat_stop = _start_heartbeat(interval=10)
        try:
            orchestrator = Orchestrator(ingestors)
            results += orchestrator.run_all()
        finally:
            _stop_heartbeat(heartbeat_thread, heartbeat_stop)

        # Pausa para confirmação: as etapas de prata/ouro abaixo leem de volta
        # as tabelas bronze recém-gravadas — dá chance de interromper antes
        # dessa consolidação (ex: para inspecionar o bronze primeiro).
        if _confirm_continue(
            "Dados brutos inseridos nas tabelas bronze. Continuar para a "
            "consolidação das camadas prata/ouro (Censo 2022 e Arboviroses)?"
        ):
            start_point = "prata"  # cai no ramo abaixo, sem duplicar código
        else:
            logger.info("Consolidação prata/ouro pulada por decisão do usuário.")
            start_point = None

    # -- Ramo "prata": reconstrói prata a partir do bronze existente, depois
    #    o ouro a partir dessa prata (ordem de dependência: censo antes de
    #    arboviroses, que usa a população do ouro do censo para incidência).
    if start_point == "prata":
        heartbeat_thread, heartbeat_stop = _start_heartbeat(interval=10)
        try:
            engine = get_engine()
            results += _build_prata_censo(engine)
            # results += _build_gold_censo(engine)
            results += _build_prata_arboviroses_all(engine)
            # results += _build_gold_arboviroses(engine)
        finally:
            _stop_heartbeat(heartbeat_thread, heartbeat_stop)

    # -- Ramo "ouro": pula bronze e prata, reconstrói só o ouro a partir da
    #    prata já existente no banco.
    elif start_point == "ouro":
        heartbeat_thread, heartbeat_stop = _start_heartbeat(interval=10)
        try:
            engine = get_engine()
            results += _build_gold_censo(engine)
            results += _build_gold_arboviroses(engine)
        finally:
            _stop_heartbeat(heartbeat_thread, heartbeat_stop)

    # -- Etapa 3: Gerar e registrar relatório --------------------------------
    report = _build_report(results, pipeline_start)
    logger.info(report)

    # -- Etapa 4: Código de saída --------------------------------------------
    failures = [r for r in results if not r.success]
    if failures:
        logger.warning(
            "%d ingestor(es) com falha: %s",
            len(failures),
            ", ".join(r.table for r in failures),
        )
        return 2

    logger.info("Pipeline concluído com sucesso.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
