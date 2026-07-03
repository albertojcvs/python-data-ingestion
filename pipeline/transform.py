"""
transform.py
------------
Consolidação bronze → prata (blocos temáticos) → ouro (perfil municipal único).

Diferente de pipeline/etl.py (extração de fontes externas via API), este módulo lê
dados já persistidos no PostgreSQL e os reorganiza — não há chamada de API aqui.
Usado para as tabelas censitárias 2022 do Mapeamento_Variaveis_Dados_Agregados.md:

    bronze.<tabela SIDRA>   (28 tabelas, uma por fonte, dado bruto completo)
        → prata.censo_socioeconomico / censo_demografico_urbano / censo_infra_saneamento
          (3 tabelas, uma linha por município — build_prata_block)
            → ouro.perfil_socioeconomico_municipal
              (1 tabela final, uma linha por município — build_gold_perfil_municipal)

E para as bases de arboviroses (SINAN), mesmo padrão de consolidação por leitura,
mas com granularidade de caso (não de município) na camada prata:

    bronze.arboviroses_{doenca}   (1 tabela por doença, 1 linha por notificação)
        → prata.arboviroses_{doenca}
          (1 tabela por doença, casos reduzidos a colunas relevantes e decodificados
           — build_prata_arboviroses)
            → ouro.indicadores_arboviroses_municipio
              (1 tabela final, 1 linha por município×ano — build_gold_indicadores_arboviroses)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from functools import reduce

import pandas as pd
from sqlalchemy import inspect
from sqlalchemy.engine import Engine

from config.config import DB_SCHEMA, DB_SCHEMA_GOLD, DB_SCHEMA_SILVER
from config.database import DatabaseManager
from pipeline.etl import _safe_column_name, _slugify_column, normalize_columns

logger = logging.getLogger(__name__)

__all__ = [
    "CensoSource",
    "RatioSpec",
    "build_prata_block",
    "build_gold_perfil_municipal",
    "build_prata_arboviroses",
    "build_gold_indicadores_arboviroses",
]


@dataclass
class RatioSpec:
    """
    Especifica uma coluna derivada de razão (proxy percentual), calculada direto
    do formato longo da tabela de origem — sem pivotar:

        razao = soma(valor onde categoria ∈ numerator_categories) / valor(denominator_category)
        (se complement=True: 1 - razao)

    Preferida ao pivot-e-depois-casa-nome quando só se quer UM indicador do bloco:
    produz uma única coluna em vez de uma por categoria, e casa a categoria pelo
    texto bruto (estável) em vez do nome de coluna já slugificado/truncado+hash
    (ver _safe_column_name em pipeline/etl.py).

    Attributes:
        name                 : nome da coluna derivada resultante.
        category_col         : coluna de classificação (já normalizada) a filtrar.
        numerator_categories : textos EXATOS (como a SIDRA retorna) das categorias
                               somadas no numerador.
        denominator_category : categoria do total (denominador). Default "Total".
        complement           : se True, resultado é 1 - razao — usado quando a
                               categoria disponível é a "adequada" e se quer a
                               fração precária (ex: 1 - coletado/total).
    """

    name: str
    category_col: str
    numerator_categories: tuple[str, ...]
    denominator_category: str = "Total"
    complement: bool = False


@dataclass
class CensoSource:
    """
    Descreve como uma tabela (bronze, tipicamente) se reduz a uma coluna — ou grupo
    de colunas, se houver pivot — de uma tabela prata consolidada.

    Attributes:
        table                : nome da tabela a ler (sem schema).
        variable_label       : rótulo (do Mapeamento_Variaveis_Dados_Agregados.md) usado
                                como nome de coluna, ou prefixo de coluna quando há pivot.
        schema                : schema de `table`. DB_SCHEMA (bronze) para as fontes
                                censitárias 2022; DB_SCHEMA_SILVER (prata) para as
                                tabelas legadas já normalizadas na ingestão.
        prata_variavel_codigo : se definido, filtra a leitura a variavel_codigo == este
                                valor (necessário quando a tabela tem mais de uma
                                variável SIDRA — ex: população/área/densidade na mesma
                                tabela 4714).
        classificacao_cols    : nomes de coluna (já normalizados) das dimensões de
                                classificação a pivotar (uma coluna por categoria).
                                Vazio = a tabela já é um valor único por município.
        exclude_categories    : valores brutos de categoria (o texto exatamente como
                                a SIDRA retorna, ex: "Rede geral ou pluvial") a
                                descartar do pivot — usado para achatar classificações
                                hierárquicas para "Total + nível 1", removendo as
                                subcategorias de nível 2 sem depender do nome de coluna
                                já slugificado/truncado (evita o problema de hash-suffix
                                documentado em pipeline/etl.py:_safe_column_name()).
        derive_ratio          : se definido, a fonte é reduzida a uma única coluna de
                                razão (ver RatioSpec) em vez de pivotada — exclui
                                classificacao_cols/exclude_categories.
    """

    table: str
    variable_label: str
    schema: str = DB_SCHEMA
    prata_variavel_codigo: str | None = None
    classificacao_cols: list[str] = field(default_factory=list)
    exclude_categories: tuple[str, ...] = ()
    derive_ratio: RatioSpec | None = None


def _reduce_source(engine: Engine, source: CensoSource) -> pd.DataFrame:
    """Lê a tabela da fonte e reduz a [municipio_codigo, municipio, <coluna(s)>]."""
    df = pd.read_sql_table(source.table, engine, schema=source.schema)
    # NÃO re-normalizar aqui: toda fonte lida por _reduce_source já tem colunas
    # normalizadas (bronze do Censo com dual_layer=False, gravado após
    # normalize_columns; e as tabelas legadas em prata). Re-aplicar normalize_columns()
    # é redundante e, pior, colide a coluna de RÓTULO de uma classificação com a sua
    # companheira de CÓDIGO quando esta foi truncada a 63 bytes terminando em "_":
    # _slugify_column remove esse "_" final e as duas viram o mesmo nome. Ex.:
    # censo_forca_trabalho_idade tem "condicao_..._ocupacao_" (código) e
    # "condicao_..._ocupacao" (rótulo) — na colisão o código, que vem primeiro,
    # vencia o nome canônico e o pivot saía por código (32385...), quebrando a
    # derivação de taxa_desemprego.

    if source.prata_variavel_codigo is not None:
        df = df[df["variavel_codigo"] == source.prata_variavel_codigo]

    if source.derive_ratio is not None:
        return _reduce_ratio(df, source.derive_ratio)

    if not source.classificacao_cols:
        label = _slugify_column(source.variable_label)
        return (
            df[["municipio_codigo", "municipio", "valor"]]
            .drop_duplicates(subset="municipio_codigo")
            .rename(columns={"valor": label})
        )

    # Pivot: uma coluna por combinação de categorias das dimensões de classificação,
    # nomeada com o prefixo da tabela de origem para não colidir entre fontes que
    # compartilham a mesma dimensão (ex: esgotamento domicílios vs moradores).
    df = df.copy()
    if source.exclude_categories:
        mask = pd.Series(False, index=df.index)
        for col in source.classificacao_cols:
            mask |= df[col].isin(source.exclude_categories)
        df = df[~mask]
    df["valor"] = pd.to_numeric(df["valor"], errors="coerce")
    categoria = df[source.classificacao_cols].astype(str).agg("__".join, axis=1)
    pivot = df.assign(_categoria=categoria).pivot_table(
        index="municipio_codigo", columns="_categoria", values="valor", aggfunc="first"
    )
    pivot.columns = [
        _safe_column_name(f"{source.table}__{_slugify_column(str(c))}") for c in pivot.columns
    ]

    municipio = df[["municipio_codigo", "municipio"]].drop_duplicates(subset="municipio_codigo")
    return municipio.merge(pivot.reset_index(), on="municipio_codigo", how="left")


def _reduce_ratio(df: pd.DataFrame, spec: RatioSpec) -> pd.DataFrame:
    """
    Reduz a fonte a [municipio_codigo, municipio, <spec.name>] — uma coluna de
    razão calculada por município a partir do formato longo (ver RatioSpec).

    Divisão por zero (denominador 0) vira NaN, não inf. Municípios sem linha de
    numerador (todos os valores suprimidos → NaN) também saem NaN, não 0, graças
    a sum(min_count=1).
    """
    df = df.copy()
    df["valor"] = pd.to_numeric(df["valor"], errors="coerce")

    numerador = (
        df[df[spec.category_col].isin(spec.numerator_categories)]
        .groupby("municipio_codigo")["valor"].sum(min_count=1)
    )
    denominador = (
        df[df[spec.category_col] == spec.denominator_category]
        .groupby("municipio_codigo")["valor"].first()
    )
    razao = numerador / denominador.replace(0, pd.NA)
    if spec.complement:
        razao = 1 - razao

    resultado = razao.rename(spec.name).reset_index()
    municipio = df[["municipio_codigo", "municipio"]].drop_duplicates(subset="municipio_codigo")
    return municipio.merge(resultado, on="municipio_codigo", how="left")


def _merge_on_municipio(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """
    Junta uma lista de DataFrames em municipio_codigo (outer join).

    Toda fonte reduzida por _reduce_source() inclui sua própria coluna 'municipio'
    (nome), redundante entre fontes. Mantém apenas a do primeiro frame antes de
    unir os demais — evitar a duplicata aqui, em vez de deduplicar depois do
    merge, é necessário porque o merge do pandas só resolve automaticamente UMA
    colisão de nome por vez (via sufixos _x/_y); a partir do terceiro frame com
    'municipio' a mesma colisão se repetiria com sufixos crescentes.
    """
    frames = [frames[0]] + [f.drop(columns="municipio") for f in frames[1:]]
    return reduce(
        lambda left, right: left.merge(right, on="municipio_codigo", how="outer"),
        frames,
    )


def _derive_socioeconomico_rates(df: pd.DataFrame) -> pd.DataFrame:
    """
    Substitui o breakdown bruto de duas fontes do bloco censo_socioeconomico por
    taxas/proxies mais compactos:

    - censo_forca_trabalho_idade (SIDRA 6580, classificação 629) → taxa_desemprego
      (força de trabalho desocupada / força de trabalho), no lugar das 5 colunas
      brutas da hierarquia (Total/Força de trabalho/ocupada/desocupada/Fora da
      força de trabalho) — preenche o item "Taxa de desemprego" do
      Mapeamento_Variaveis_Dados_Agregados.md, hoje marcado como não pronto.
      censo_forca_trabalho_instrucao (SIDRA 9517) foi removida de main.py por
      pivotar a mesma classificação 629 sem usar sua própria dimensão de
      instrução — redundante com esta fonte.
    - censo_renda_percapita_classes (SIDRA 10296, classificação 386) → dois
      proxies de pobreza (pct_renda_ate_quarto_sm, pct_sem_rendimento), no lugar
      das 11 faixas de renda brutas — a média já existe separadamente em
      renda_domiciliar_per_capita (SIDRA 10295, outra fonte).

    No-op nas colunas que não existirem (bloco chamado sem essas fontes, ou fonte
    indisponível — build_prata_block() já loga o warning nesse caso). Divisão por
    zero vira NaN, não inf.
    """
    df = df.copy()

    forca_total = "censo_forca_trabalho_idade__forca_de_trabalho"
    forca_desocupada = "censo_forca_trabalho_idade__forca_de_trabalho_desocupada"
    if forca_total in df.columns and forca_desocupada in df.columns:
        denom = df[forca_total].replace(0, pd.NA)
        df["taxa_desemprego"] = df[forca_desocupada] / denom
    df = df.drop(columns=[c for c in df.columns if c.startswith("censo_forca_trabalho_idade__")])

    renda_total = "censo_renda_percapita_classes__total"
    renda_ate_quarto = "censo_renda_percapita_classes__ate_1_4_de_salario_minimo"
    renda_sem_rendimento = "censo_renda_percapita_classes__sem_rendimento"
    if renda_total in df.columns:
        denom = df[renda_total].replace(0, pd.NA)
        if renda_ate_quarto in df.columns:
            df["pct_renda_ate_quarto_sm"] = df[renda_ate_quarto] / denom
        if renda_sem_rendimento in df.columns:
            df["pct_sem_rendimento"] = df[renda_sem_rendimento] / denom
    df = df.drop(columns=[c for c in df.columns if c.startswith("censo_renda_percapita_classes__")])

    return df


def build_prata_block(engine: Engine, block_table: str, sources: list[CensoSource]) -> int:
    """
    Constrói uma tabela prata consolidada (uma linha por município) a partir de
    várias tabelas bronze — uma coluna (ou grupo de colunas pivotadas) por fonte.

    Grava em DB_SCHEMA_SILVER via replace_dataframe: a tabela é inteiramente
    derivada das tabelas bronze, então cada execução recalcula o resultado do
    zero — "replace" é a estratégia correta, não "append" (que duplicaria linhas).

    Fontes cuja tabela bronze ainda não existe (ex: "começar a partir da
    prata" com uma ingestão de bronze incompleta) são puladas com um warning
    em vez de derrubar o bloco inteiro — melhor uma tabela prata parcial
    (faltando só as colunas dessa fonte) do que nenhuma, já que as demais
    fontes do bloco podem estar completas.

    Args:
        engine     : Engine SQLAlchemy.
        block_table: nome da tabela prata de destino (ex: "censo_socioeconomico").
        sources    : fontes bronze que compõem este bloco.

    Returns:
        int: número de linhas (municípios) na tabela prata resultante.

    Raises:
        ValueError: se nenhuma das fontes do bloco tiver tabela bronze disponível.
    """
    frames: list[pd.DataFrame] = []
    for source in sources:
        try:
            frames.append(_reduce_source(engine, source))
        except ValueError as exc:
            logger.warning(
                "build_prata_block: fonte '%s' indisponível para o bloco '%s' (%s) — "
                "pulando; a tabela prata sairá sem essa coluna.",
                source.table, block_table, exc,
            )

    if not frames:
        raise ValueError(
            f"Nenhuma fonte bronze disponível para o bloco '{block_table}' — "
            "rode a ingestão (fluxo completo) antes de começar a partir da prata."
        )

    merged = _merge_on_municipio(frames)
    merged = _derive_socioeconomico_rates(merged)

    with DatabaseManager(engine) as db:
        rows = db.replace_dataframe(merged, block_table, schema=DB_SCHEMA_SILVER, recreate=True)

    logger.info(
        "build_prata_block: '%s' → %d município(s), %d coluna(s)",
        block_table, rows, len(merged.columns),
    )
    return rows


def _derive_pib_per_capita(df: pd.DataFrame) -> pd.DataFrame:
    """
    Substitui o PIB absoluto (bronze_pib, em mil reais) por PIB per capita em
    reais, usando a população residente do Censo 2022. Feito aqui no ouro porque
    numerador (PIB, fonte legada) e denominador (população, bloco demográfico) só
    coexistem depois do merge dos blocos. No-op se qualquer das duas colunas
    faltar; divisão por zero vira NaN, não inf.
    """
    df = df.copy()
    pib_col, pop_col = "pib_a_precos_correntes", "populacao_residente"
    if pib_col in df.columns and pop_col in df.columns:
        pib_mil = pd.to_numeric(df[pib_col], errors="coerce")
        pop = pd.to_numeric(df[pop_col], errors="coerce").replace(0, pd.NA)
        df["pib_per_capita"] = pib_mil * 1000 / pop  # mil reais -> reais por habitante
        df = df.drop(columns=pib_col)
    return df


def build_gold_perfil_municipal(
    engine: Engine,
    block_tables: list[str],
    legacy_sources: list[CensoSource],
    gold_table: str = "perfil_socioeconomico_municipal",
) -> int:
    """
    Junta as tabelas prata dos blocos censitários 2022 (já consolidadas por
    build_prata_block) com as tabelas prata legadas sem equivalente 2022, em uma
    única tabela ouro — uma linha por município.

    Args:
        engine        : Engine SQLAlchemy.
        block_tables  : nomes das tabelas prata de bloco (ex: censo_socioeconomico),
                        lidas por inteiro — já estão no formato final.
        legacy_sources: CensoSource apontando para as tabelas prata legadas
                        (schema=DB_SCHEMA_SILVER), reduzidas como qualquer outra fonte
                        de valor único.
        gold_table    : nome da tabela ouro de destino.

    Returns:
        int: número de linhas (municípios) na tabela ouro resultante.

    Raises:
        ValueError: se nenhuma fonte (bloco prata ou legada) estiver disponível.
    """
    frames: list[pd.DataFrame] = []
    for table in block_tables:
        try:
            frames.append(normalize_columns(pd.read_sql_table(table, engine, schema=DB_SCHEMA_SILVER)))
        except ValueError as exc:
            logger.warning(
                "build_gold_perfil_municipal: bloco prata '%s' indisponível (%s) — "
                "pulando; a tabela ouro sairá sem essas colunas.",
                table, exc,
            )
    for source in legacy_sources:
        try:
            frames.append(_reduce_source(engine, source))
        except ValueError as exc:
            logger.warning(
                "build_gold_perfil_municipal: fonte legada '%s' indisponível (%s) — "
                "pulando; a tabela ouro sairá sem essa coluna.",
                source.table, exc,
            )

    if not frames:
        raise ValueError(
            f"Nenhuma fonte disponível para '{gold_table}' — construa a prata "
            "(ou rode o fluxo completo) antes de começar a partir do ouro."
        )

    merged = _merge_on_municipio(frames)
    merged = _derive_pib_per_capita(merged)

    with DatabaseManager(engine) as db:
        rows = db.replace_dataframe(merged, gold_table, schema=DB_SCHEMA_GOLD, recreate=True)

    logger.info(
        "build_gold_perfil_municipal: '%s' → %d município(s), %d coluna(s)",
        gold_table, rows, len(merged.columns),
    )
    return rows


# ===========================================================================
# Arboviroses — bronze (caso a caso) → prata (caso reduzido/decodificado)
#              → ouro (indicadores agregados por município × ano)
# ===========================================================================
#
# bronze.arboviroses_{doenca} pode ter milhões de linhas (uma por notificação,
# 2016-2026, Brasil inteiro) — diferente dos blocos do Censo (~5.570 linhas por
# tabela), aqui é essencial não usar pd.read_sql_table (tabela inteira) nem
# pandas .groupby() sobre o dataset completo: build_prata_arboviroses faz um
# SELECT reduzido (só as colunas relevantes) e build_gold_indicadores_arboviroses
# agrega via SQL GROUP BY, empurrando o trabalho pesado para o Postgres.
#
# Zika não tem os campos clínicos/laboratoriais de dengue/chikungunya (sintomas,
# sorologia, sinais de alarme, hospitalização) — todo acesso a coluna abaixo
# primeiro checa se ela existe na tabela de origem.

# Colunas sempre presentes nas 3 doenças, mantidas em prata sem alteração de nome
# (exceto id_mn_resi, ver abaixo).
_ARBOVIROSES_CORE_COLUMNS: tuple[str, ...] = (
    "nu_ano", "dt_notific", "sem_not", "dt_sin_pri",
    "id_mn_resi",  # município de RESIDÊNCIA — convenção epidemiológica correta,
                   # não id_municip (notificação); renomeado para municipio_codigo.
    "sg_uf",
    "cs_sexo", "ano_nasc", "cs_raca", "cs_gestant",
    "classi_fin", "evolucao", "tpautocto",
)
# Presente em dengue/chikungunya; ausente em zika.
_ARBOVIROSES_OPTIONAL_COLUMNS: tuple[str, ...] = ("hospitaliz",)
# Prefixos dos campos de sinais de alarme/gravidade (dengue/chikungunya) — usados
# só para derivar `caso_grave`; as colunas brutas não vão para prata.
_ARBOVIROSES_ALARM_PREFIXES: tuple[str, ...] = ("alrm_", "grav_")
_ARBOVIROSES_SEROTYPE_COLUMN = "sorotipo"  # só dengue

# Códigos do Dicionário de Dados do SINAN — confirmados contra os registros de
# exemplo em formatos.txt e validados ao vivo (SELECT DISTINCT ... GROUP BY)
# antes do primeiro uso em produção.
_SEXO_LABELS = {"M": "Masculino", "F": "Feminino", "I": "Ignorado"}
_AUTOCTONE_TRUE = {"1"}
_AUTOCTONE_FALSE = {"2"}
_HOSPITALIZADO_TRUE = {"1"}
_HOSPITALIZADO_FALSE = {"2"}
_OBITO_TRUE = {"2"}  # "óbito pelo agravo notificado" — exclui "3" (outras causas)
# CLASSI_FIN: dengue e chikungunya compartilham o mesmo campo/domínio de
# códigos na ficha unificada do SINAN (Dicionário de Dados - Dengue/Chikungunya,
# campo 62 "Classificação") — confirmado contra o PDF oficial
# (portalsinan.saude.gov.br/images/documentos/Agravos/Dengue/DIC_DADOS_ONLINE.pdf):
#   5 = Descartado (ambas as doenças)   8 = Inconclusivo (ambas)
#   10 = Dengue   11 = Dengue c/ sinais de alarme   12 = Dengue grave
#   13 = Chikungunya
# A primeira versão deste dicionário tinha "5" como confirmado por engano
# (era na verdade o código de Descartado) — corrigido após validar contra o
# PDF oficial e a distribuição real dos dados (ver verificação em
# build_prata_arboviroses). Zika tem ficha própria com domínio distinto — "1"
# inferido pela distribuição real (maior contagem em "2", consistente com
# "2"=Descartado e "1"=confirmado, mesmo padrão de "8"=Inconclusivo).
_CLASSI_FIN_CONFIRMADO: dict[str, set[str]] = {
    "dengue": {"10", "11", "12"},
    "chikungunya": {"13"},
    "zika": {"1"},
}


def _table_columns(engine: Engine, table: str, schema: str) -> list[str]:
    """Lista as colunas existentes de uma tabela — usado para lidar com a
    diferença de schema entre zika e dengue/chikungunya sem assumir presença."""
    return [c["name"] for c in inspect(engine).get_columns(table, schema=schema)]


def _decode_arboviroses_case(df: pd.DataFrame, doenca: str, alarm_cols: list[str]) -> pd.DataFrame:
    """Deriva as colunas de desfecho decodificadas a partir dos códigos brutos do SINAN."""
    df = df.copy()
    df["sexo"] = df["cs_sexo"].map(_SEXO_LABELS)
    df["autoctone"] = df["tpautocto"].map(
        lambda v: True if v in _AUTOCTONE_TRUE else (False if v in _AUTOCTONE_FALSE else None)
    )
    df["obito"] = df["evolucao"].isin(_OBITO_TRUE)

    confirmado = _CLASSI_FIN_CONFIRMADO.get(doenca, set())
    df["caso_confirmado"] = df["classi_fin"].isin(confirmado)

    if "hospitaliz" in df.columns:
        df["hospitalizado"] = df["hospitaliz"].map(
            lambda v: True if v in _HOSPITALIZADO_TRUE else (False if v in _HOSPITALIZADO_FALSE else None)
        )

    if alarm_cols:
        df["caso_grave"] = (df[alarm_cols] == "1").any(axis=1)

    return df.drop(columns=alarm_cols, errors="ignore")


def build_prata_arboviroses(engine: Engine, doenca: str, batch_size: int = 50_000) -> int:
    """
    Constrói prata.arboviroses_{doenca} a partir de bronze.arboviroses_{doenca}.

    Mantém a granularidade de caso (1 linha por notificação, igual ao bronze) mas
    reduz para as colunas epidemiologicamente relevantes — um SELECT explícito,
    não a tabela inteira, já que bronze pode ter dezenas/centenas de colunas — e
    decodifica os desfechos (confirmação, óbito, hospitalização, autoctonia,
    gravidade) via _decode_arboviroses_case().

    bronze.arboviroses_dengue chega a ~20M linhas — carregar o resultado do SELECT
    inteiro num único DataFrame (como uma versão anterior desta função fazia)
    esgota a memória bem antes de qualquer gravação. Por isso a leitura é feita em
    lotes de `batch_size`, mesma lógica de streaming que ArbovirosesIngestor.run()
    já usa do lado do bronze (ver pipeline/etl.py) — só que aqui a fonte é a
    própria tabela bronze, não um ZIP, então o streaming é via cursor server-side
    do Postgres (`stream_results=True`): sem isso, o psycopg2 ainda buferiza o
    resultado inteiro no cliente antes do `chunksize` do pandas entrar em ação, e
    o OOM se repetiria mesmo com a leitura "em lotes". Cada lote é decodificado e
    gravado via copy_dataframe() (append) antes do próximo ser lido, então o pico
    de memória fica limitado a `batch_size`, não ao total de casos da doença.

    O TRUNCATE acontece uma única vez, antes do primeiro lote — reproduz o mesmo
    efeito de "replace" (recalculado do zero a cada execução) que replace_dataframe()
    faria de uma vez só, mas aqui em cima de múltiplos COPY.

    Args:
        engine    : Engine SQLAlchemy.
        doenca    : chave da doença ("dengue", "chikungunya" ou "zika") — mesma
                    convenção de ArbovirosesIngestor/ArbovirosesClient.SINAN_DISEASES.
        batch_size: linhas por lote lido/gravado por vez — mesmo default de
                    ArbovirosesIngestor.

    Returns:
        int: número de casos (linhas) na tabela prata resultante.
    """
    table = f"arboviroses_{doenca}"
    existing = set(_table_columns(engine, table, DB_SCHEMA))

    core = [c for c in _ARBOVIROSES_CORE_COLUMNS if c in existing]
    optional = [c for c in _ARBOVIROSES_OPTIONAL_COLUMNS if c in existing]
    alarm_cols = sorted(c for c in existing if c.startswith(_ARBOVIROSES_ALARM_PREFIXES))
    # sorotipo existe estruturalmente em dengue e chikungunya, mas só é
    # preenchido para dengue — em chikungunya vem 100% em branco (confirmado
    # ao vivo), então só é mantido para dengue.
    serotype = (
        [_ARBOVIROSES_SEROTYPE_COLUMN]
        if doenca == "dengue" and _ARBOVIROSES_SEROTYPE_COLUMN in existing
        else []
    )

    select_cols = core + optional + alarm_cols + serotype
    cols_sql = ", ".join(f'"{c}"' for c in select_cols)
    query = f'SELECT {cols_sql} FROM "{DB_SCHEMA}"."{table}"'

    with DatabaseManager(engine) as db:
        db.truncate_table(table, schema=DB_SCHEMA_SILVER)

        total_rows = 0
        with engine.connect().execution_options(stream_results=True) as conn:
            for chunk in pd.read_sql_query(query, conn, chunksize=batch_size):
                chunk = _decode_arboviroses_case(chunk, doenca, alarm_cols)
                chunk = chunk.rename(columns={"id_mn_resi": "municipio_codigo"})
                rows = db.copy_dataframe(chunk, table, schema=DB_SCHEMA_SILVER)
                total_rows += rows
                logger.info(
                    "build_prata_arboviroses: '%s' lote → %d caso(s) (%d total até agora)",
                    table, rows, total_rows,
                )

    logger.info("build_prata_arboviroses: '%s' → %d caso(s) no total", table, total_rows)
    return total_rows


def _aggregate_arboviroses(engine: Engine, doenca: str) -> pd.DataFrame:
    """
    Agrega prata.arboviroses_{doenca} por (municipio_codigo, ano) via SQL GROUP BY
    — a contagem/soma roda no Postgres, não em pandas, pela mesma razão de
    volume descrita em build_prata_arboviroses. Colunas resultantes já vêm
    prefixadas com a doença (ex: dengue_casos_confirmados).
    """
    table = f"arboviroses_{doenca}"
    existing = set(_table_columns(engine, table, DB_SCHEMA_SILVER))

    # Os numeradores abaixo (óbitos, autóctones, hospitalizações, casos graves)
    # são sempre filtrados por caso_confirmado, igual ao denominador das taxas
    # derivadas (ver abaixo) — sem isso, um caso descartado mas hospitalizado,
    # por exemplo, contaria no numerador de taxa_hospitalizacao sem contar no
    # denominador (casos_confirmados), produzindo taxas > 1 ou até divisão por
    # zero (inf) quando casos_confirmados=0 mas o numerador não era 0.
    # As flags de desfecho são gravadas como TEXTO na prata (invariante do
    # projeto: tudo TEXT) — e de forma inconsistente: caso_confirmado/obito/
    # caso_grave saem como boolean nativo, mas autoctone/hospitalizado (que têm
    # None → dtype object) saem como texto 'True'/'False'/NULL. Sem o cast
    # explícito, "WHERE caso_confirmado AND autoctone" quebra ("argument of AND
    # must be type boolean, not type text"). ::boolean é no-op sobre boolean e
    # parseia 'True'/'False' (case-insensitive) sobre texto — uniformiza os dois.
    conf = "caso_confirmado::boolean"
    select_parts = [
        "municipio_codigo",
        "nu_ano AS ano",
        "COUNT(*) AS casos_notificados",
        f"COUNT(*) FILTER (WHERE {conf}) AS casos_confirmados",
        f"COUNT(*) FILTER (WHERE {conf} AND obito::boolean) AS obitos",
        f"COUNT(*) FILTER (WHERE {conf} AND autoctone::boolean) AS autoctones",
    ]
    if "hospitalizado" in existing:
        select_parts.append(f"COUNT(*) FILTER (WHERE {conf} AND hospitalizado::boolean) AS hospitalizacoes")
    if "caso_grave" in existing:
        select_parts.append(f"COUNT(*) FILTER (WHERE {conf} AND caso_grave::boolean) AS casos_graves")
    if "sorotipo" in existing:
        select_parts.append(
            "MODE() WITHIN GROUP (ORDER BY sorotipo) "
            f"FILTER (WHERE {conf} AND sorotipo NOT IN ('0', '')) "
            "AS sorotipo_predominante"
        )

    query = (
        f'SELECT {", ".join(select_parts)} '
        f'FROM "{DB_SCHEMA_SILVER}"."{table}" '
        f'GROUP BY municipio_codigo, nu_ano'
    )
    df = pd.read_sql_query(query, engine)

    rename = {c: f"{doenca}_{c}" for c in df.columns if c not in ("municipio_codigo", "ano")}
    df = df.rename(columns=rename)

    confirmados_col = f"{doenca}_casos_confirmados"
    if confirmados_col in df.columns:
        confirmados = df[confirmados_col]
        df[f"{doenca}_taxa_confirmacao"] = confirmados / df[f"{doenca}_casos_notificados"]
        df[f"{doenca}_taxa_letalidade"] = df[f"{doenca}_obitos"] / confirmados
        df[f"{doenca}_pct_autoctone"] = df[f"{doenca}_autoctones"] / confirmados
        if f"{doenca}_hospitalizacoes" in df.columns:
            df[f"{doenca}_taxa_hospitalizacao"] = df[f"{doenca}_hospitalizacoes"] / confirmados
        if f"{doenca}_casos_graves" in df.columns:
            df[f"{doenca}_pct_casos_graves"] = df[f"{doenca}_casos_graves"] / confirmados

    return df


def build_gold_indicadores_arboviroses(
    engine: Engine,
    doencas: list[str],
    gold_table: str = "indicadores_arboviroses_municipio",
    population_table: str = "perfil_socioeconomico_municipal",
    # Nome da coluna de população em ouro.perfil_socioeconomico_municipal: vem do
    # variable_label "População residente" (SIDRA 4714, var 93) via _slugify_column,
    # então é "populacao_residente" — NÃO "censo_populacao_residente".
    population_column: str = "populacao_residente",
) -> int:
    """
    Agrega as tabelas prata.arboviroses_{doenca} (uma por doença) em indicadores
    por (município, ano) — casos, confirmação, letalidade, hospitalização,
    autoctonia, gravidade, sorotipo predominante — junta as doenças entre si e
    com a população do Censo 2022 (de ouro.perfil_socioeconomico_municipal) para
    calcular incidência por 100 mil habitantes, e grava em ouro.<gold_table>.

    A população de 2022 é usada como denominador fixo para todos os anos
    (2016-2026): não há estimativa populacional anual disponível neste pipeline
    — aproximação padrão em vigilância epidemiológica nessas condições.

    Args:
        engine            : Engine SQLAlchemy.
        doencas            : chaves das doenças a agregar (ex: SINAN_DISEASES).
        gold_table         : nome da tabela ouro de destino.
        population_table   : tabela ouro de onde vem a população municipal.
        population_column  : coluna de população dentro de population_table.

    Returns:
        int: número de linhas (município × ano) na tabela ouro resultante.
    """
    frames = [_aggregate_arboviroses(engine, doenca) for doenca in doencas]
    merged = reduce(
        lambda left, right: left.merge(right, on=["municipio_codigo", "ano"], how="outer"),
        frames,
    )

    # Reconciliação de chave: a prata de arboviroses (SINAN) usa o código de
    # município de 6 dígitos do DATASUS (id_mn_resi, ex: "355030"), enquanto o
    # perfil (Censo/IBGE) usa o de 7 dígitos (ex: "3550308" = os mesmos 6 + dígito
    # verificador). Um merge direto NUNCA casaria (formatos distintos) e a
    # população — logo a incidência — sairia toda NaN. Junta-se pelo prefixo de 6
    # dígitos (LEFT(codigo_ibge, 6) == codigo_datasus) e adota-se o código IBGE de
    # 7 dígitos como chave final, para a gold de arboviroses ficar diretamente
    # juntável com ouro.perfil_socioeconomico_municipal (propósito do projeto);
    # onde não houver correspondência (código inválido/vazio no SINAN), mantém-se
    # o código de 6 dígitos original.
    populacao = pd.read_sql_query(
        f'SELECT municipio_codigo AS municipio_codigo_ibge, '
        f'LEFT(municipio_codigo, 6) AS municipio_codigo, '
        f'"{population_column}" AS populacao '
        f'FROM "{DB_SCHEMA_GOLD}"."{population_table}"',
        engine,
    )
    populacao["populacao"] = pd.to_numeric(populacao["populacao"], errors="coerce")
    merged = merged.merge(populacao, on="municipio_codigo", how="left")

    for doenca in doencas:
        confirmados_col = f"{doenca}_casos_confirmados"
        if confirmados_col in merged.columns:
            merged[f"{doenca}_incidencia_por_100k"] = (
                merged[confirmados_col] / merged["populacao"] * 100_000
            )
    merged["municipio_codigo"] = merged["municipio_codigo_ibge"].fillna(merged["municipio_codigo"])
    merged = merged.drop(columns=["municipio_codigo_ibge", "populacao"])

    with DatabaseManager(engine) as db:
        rows = db.replace_dataframe(merged, gold_table, schema=DB_SCHEMA_GOLD)

    logger.info(
        "build_gold_indicadores_arboviroses: '%s' → %d linha(s), %d coluna(s)",
        gold_table, rows, len(merged.columns),
    )
    return rows
