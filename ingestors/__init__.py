"""Ingestores específicos do projeto."""

from .arboviroses import ArbovirosesIngestor, build_arboviroses_ingestors

__all__ = [
	"ArbovirosesIngestor",
	"build_arboviroses_ingestors",
]
