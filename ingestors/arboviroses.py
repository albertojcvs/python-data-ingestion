"""
ingestors.arboviroses
---------------------
Ingestores específicos para as bases de arboviroses do Ministério da Saúde.

Cada ingestor consulta uma rota pública distinta e grava uma tabela bronze
separada, preservando apenas os campos mais úteis para análises
socioeconômicas e epidemiológicas.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
from sqlalchemy.engine import Engine

from config.config import ARBOVIROSES_BASE_URL
from connectors.api_client import ArbovirosesClient
from pipeline.etl import BaseIngestor, json_to_dataframe, normalize_columns

ARBOVIROSES_PROJECTION_COLUMNS: list[str] = [
    "doenca",
    "tp_not",
    "id_agravo",
    "nu_ano",
    "dt_notific",
    "sem_not",
    "dt_sin_pri",
    "sem_pri",
    "dt_invest",
    "dt_encerra",
    "sg_uf_not",
    "id_municip",
    "id_regiona",
    "id_unidade",
    "sg_uf",
    "id_mn_resi",
    "id_rg_resi",
    "id_pais",
    "cs_sexo",
    "nu_idade_n",
    "ano_nasc",
    "cs_raca",
    "cs_escol_n",
    "cs_gestant",
    "id_ocupa_n",
    "classi_fin",
    "criterio",
    "tpautocto",
    "coufinf",
    "copaisinf",
    "comuninf",
    "doenca_tra",
    "evolucao",
    "dt_obito",
    "hospitaliz",
    "dt_interna",
    "cs_flxret",
    "flxrecebi",
    "nduplic_n",
    "in_vincula",
    "migrado_w",
    "tpuninot",
    "tp_sistema",
    "arquivo",
]

ARBOVIROSES_ROUTES: dict[str, str] = {
    "zika": "/arboviroses/zikavirus",
    "dengue": "/arboviroses/dengue",
    "chikungunya": "/arboviroses/chikungunya",
    "febre_amarela": "/arboviroses/febre-amarela-humanos-primatas-nao-humanos",
}


class ArbovirosesIngestor(BaseIngestor):
    """Ingestor genérico para uma doença de arbovirose específica."""

    def __init__(
        self,
        disease: str,
        nu_ano: str | int | None = None,
        page_size: int = 20,
        allow_empty_result: bool = False,
        engine: Engine | None = None,
    ) -> None:
        super().__init__(engine)

        disease_key = disease.strip().lower()
        if disease_key not in ARBOVIROSES_ROUTES:
            raise ValueError(f"Doença de arbovirose não suportada: {disease}")

        self._disease = disease_key
        self._nu_ano = nu_ano
        self._page_size = max(1, min(int(page_size), 20))
        self.allow_empty_result = allow_empty_result
        self._table = f"arboviroses_{disease_key}"
        self._source_url_value = f"{ARBOVIROSES_BASE_URL}{ARBOVIROSES_ROUTES[disease_key]}"

    @property
    def table_name(self) -> str:
        return self._table

    def _project_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        projected = df.reindex(columns=ARBOVIROSES_PROJECTION_COLUMNS, fill_value=None)
        projected["doenca"] = self._disease
        return projected.reindex(columns=ARBOVIROSES_PROJECTION_COLUMNS, fill_value=None)

    def extract(self) -> pd.DataFrame:
        """
        Baixa todas as páginas da doença selecionada e mantém apenas o núcleo
        analítico necessário para o estudo.
        """
        with ArbovirosesClient() as client:
            raw: list[dict[str, Any]] = client.get_todos_casos(
                doenca=self._disease,
                nu_ano=self._nu_ano,
                page_size=self._page_size,
            )

        if not raw:
            return pd.DataFrame(columns=ARBOVIROSES_PROJECTION_COLUMNS)

        df = json_to_dataframe(raw, sidra_format=False)
        df = normalize_columns(df)
        df["doenca"] = self._disease
        return self._project_columns(df)

    def _source_url(self) -> str:
        return self._source_url_value


def build_arboviroses_ingestors(engine: Engine | None = None) -> list[ArbovirosesIngestor]:
    """Retorna os quatro ingestores da família arboviroses."""
    return [
        ArbovirosesIngestor("zika", engine=engine),
        ArbovirosesIngestor("dengue", engine=engine),
        ArbovirosesIngestor("chikungunya", engine=engine),
        ArbovirosesIngestor("febre_amarela", allow_empty_result=True, engine=engine),
    ]