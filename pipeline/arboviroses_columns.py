"""
arboviroses_columns.py
----------------------
Fonte única da verdade das colunas SINAN (arboviroses) que a camada prata/ouro
consome — a "keep-list" epidemiologicamente relevante de cada ficha.

Vive num módulo próprio (em vez de em pipeline/etl.py ou pipeline/transform.py)
porque é usada dos DOIS lados e eles têm dependência unidirecional:
`pipeline/transform.py` importa de `pipeline/etl.py`, então colocar a lista em
qualquer um dos dois criaria import circular quando o outro precisasse dela.

    - pipeline/etl.py::ArbovirosesIngestor._clean_batch  → projeta o bronze para
      só estas colunas na ingestão (bronze enxuto).
    - pipeline/transform.py::build_prata_arboviroses     → faz o SELECT reduzido
      do bronze para montar a prata.

Manter a mesma lista nos dois garante que o bronze sempre contém exatamente o
que a prata vai ler (nem mais, nem menos).

Zika não tem os campos clínicos/laboratoriais de dengue/chikungunya (sintomas,
sorologia, sinais de alarme, hospitalização) — por isso a seleção sempre
intersecta com as colunas realmente presentes na fonte.
"""

from __future__ import annotations

from collections.abc import Iterable

# Colunas sempre presentes nas 3 doenças, mantidas em prata sem alteração de nome
# (exceto id_mn_resi, renomeado para municipio_codigo na prata).
CORE_COLUMNS: tuple[str, ...] = (
    "nu_ano", "dt_notific", "sem_not", "dt_sin_pri",
    "id_mn_resi",  # município de RESIDÊNCIA — convenção epidemiológica correta,
                   # não id_municip (notificação); renomeado para municipio_codigo.
    "sg_uf",
    "cs_sexo", "ano_nasc", "cs_raca", "cs_gestant",
    "classi_fin", "evolucao", "tpautocto",
)
# Presente em dengue/chikungunya; ausente em zika.
OPTIONAL_COLUMNS: tuple[str, ...] = ("hospitaliz",)
# Prefixos dos campos de sinais de alarme/gravidade (dengue/chikungunya) — usados
# só para derivar `caso_grave` na prata; as colunas brutas entram no bronze mas
# não são propagadas para a prata.
ALARM_PREFIXES: tuple[str, ...] = ("alrm_", "grav_")
SEROTYPE_COLUMN: str = "sorotipo"  # preenchido só em dengue


def relevant_columns(present: Iterable[str], doenca: str) -> list[str]:
    """
    Retorna, na ordem canônica (core → optional → alarme/gravidade → sorotipo),
    as colunas relevantes que EXISTEM em `present`, para a doença informada.

    Args:
        present: colunas disponíveis na fonte (DataFrame do lote na ingestão, ou
                 tabela bronze na consolidação prata).
        doenca : "dengue", "chikungunya" ou "zika".

    Returns:
        list[str]: subconjunto de `present` que a prata/ouro consome.
    """
    present = set(present)
    core = [c for c in CORE_COLUMNS if c in present]
    optional = [c for c in OPTIONAL_COLUMNS if c in present]
    alarm = sorted(c for c in present if c.startswith(ALARM_PREFIXES))
    serotype = [SEROTYPE_COLUMN] if doenca == "dengue" and SEROTYPE_COLUMN in present else []
    return core + optional + alarm + serotype
