"""Bootstrap the ownership knowledge graph for the live agent path.

Seeds from runbook OWNS lists + the sample CODEOWNERS fixture when the
graph has no ``owns`` edges yet. Safe to call repeatedly; empty-graph
fallback means discovery still works via the directory alone.
"""

from __future__ import annotations

import logging
import pathlib
import threading
from typing import Any

from knowledge_graph.db import apply_schema, get_connection
from knowledge_graph.ingest_github import ingest_codeowners, ingest_runbook

logger = logging.getLogger(__name__)

_ROOT = pathlib.Path(__file__).resolve().parent.parent
_CODEOWNERS = (
    pathlib.Path(__file__).resolve().parent / "tests/fixtures/sample_codeowners.txt"
)
_RUNBOOKS = _ROOT / "runbooks"

_lock = threading.Lock()

# concern → must_approve rule name (entities of type ``rule``)
_APPROVAL_RULES: tuple[tuple[str, str], ...] = (
    ("protocol_change", "kafka-clients"),
    ("coordinator_memory_change", "kafka-broker"),
    ("authorization_change", "kafka-security"),
)


def _agent_id_from_runbook(path: pathlib.Path) -> str:
    """``mirrormaker-sme.md`` → ``mirrormaker``."""
    stem = path.stem
    return stem[: -len("-sme")] if stem.endswith("-sme") else stem


def _seed_approval_rules(conn: Any) -> int:
    """Write must_approve edges used to force consults on protocol/auth changes."""
    count = 0
    for rule_name, team_name in _APPROVAL_RULES:
        conn.execute(
            "INSERT OR IGNORE INTO entities (name, entity_type) VALUES (?, ?)",
            (rule_name, "rule"),
        )
        conn.execute(
            "INSERT OR IGNORE INTO entities (name, entity_type) VALUES (?, ?)",
            (team_name, "team"),
        )
        rule_id = conn.execute(
            "SELECT id FROM entities WHERE name = ?", (rule_name,)
        ).fetchone()[0]
        team_id = conn.execute(
            "SELECT id FROM entities WHERE name = ?", (team_name,)
        ).fetchone()[0]
        conn.execute(
            """
            INSERT OR IGNORE INTO edges (from_id, to_id, edge_type, confidence, evidence)
            VALUES (?, ?, 'must_approve', 1.0, '{}')
            """,
            (rule_id, team_id),
        )
        count += 1
    conn.commit()
    return count


def _seed(conn: Any) -> int:
    written = 0
    if _CODEOWNERS.exists():
        written += ingest_codeowners(
            conn, _CODEOWNERS.read_text(), source=str(_CODEOWNERS)
        )
    if _RUNBOOKS.is_dir():
        for md in sorted(_RUNBOOKS.glob("*-sme.md")):
            written += ingest_runbook(
                conn,
                md.read_text(),
                agent_id=_agent_id_from_runbook(md),
                source=str(md),
            )
    written += _seed_approval_rules(conn)
    logger.info("knowledge graph seeded with %s ownership/approval edges", written)
    return written


def ensure_knowledge_graph(conn: Any | None = None) -> Any:
    """Apply schema and seed ownership edges if the graph is empty.

    Returns a connection callers can pass to ``owning_team`` / ``must_approve``.
    """
    with _lock:
        c = conn if conn is not None else get_connection()
        apply_schema(c)
        try:
            n = c.execute(
                "SELECT COUNT(*) FROM edges WHERE edge_type = 'owns'"
            ).fetchone()[0]
        except Exception:  # noqa: BLE001
            apply_schema(c)
            n = 0
        if n == 0:
            _seed(c)
        return c
