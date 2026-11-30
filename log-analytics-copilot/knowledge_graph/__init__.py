"""Ownership knowledge graph — CODEOWNERS / runbook ingest + query."""

from knowledge_graph.bootstrap import ensure_knowledge_graph
from knowledge_graph.query import depends_on, must_approve, owning_team

__all__ = [
    "depends_on",
    "ensure_knowledge_graph",
    "must_approve",
    "owning_team",
]
