"""Infer ImpactSignals from ticket text — consequences, not team names.

Used by every owning SME so discovery generalizes past the one MirrorMaker
group-discovery demo. Patterns map prose / labels onto the shared CONCERNS
taxonomy; ``agents.discovery`` then resolves those to teams.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from proto.sme_agents import ImpactSignal, Ticket


@dataclass(frozen=True)
class _Pattern:
    concern: str
    codepath: str
    evidence: str
    regex: re.Pattern[str]


_PATTERNS: tuple[_Pattern, ...] = (
    _Pattern(
        "group_state_mutation",
        "GroupMetadataManager.java",
        "Ticket describes consumer-group membership or subscription state changes.",
        re.compile(
            r"GroupMetadata|ListGroups|listConsumerGroups|findConsumerGroups|"
            r"consumer.?group|group.?coordinator|__consumer_offsets|"
            r"reverse index|topic.?→.?group|topic.?filter",
            re.I,
        ),
    ),
    _Pattern(
        "wire_protocol",
        "ListGroupsRequest.json",
        "Ticket implies a wire-protocol or request-schema change.",
        re.compile(r"\bKIP\b|ListGroupsRequest|wire.?protocol|protocol.?change|API version", re.I),
    ),
    _Pattern(
        "public_java_api",
        "KafkaAdminClient.java",
        "Ticket touches AdminClient or another public Java client surface.",
        re.compile(
            r"AdminClient|ListConsumerGroupsOptions|public Java|client library",
            re.I,
        ),
    ),
    _Pattern(
        "request_routing",
        "KafkaApis.scala",
        "Ticket involves broker request routing or coordinator shard fan-out.",
        re.compile(
            r"KafkaApis|request.?rout|fan-?out|scatter.?gather|coordinator.?shard|thundering herd",
            re.I,
        ),
    ),
    _Pattern(
        "broker_memory",
        "KafkaConfig.scala",
        "Ticket cites broker heap, GC, or in-memory index sizing.",
        re.compile(r"\bheap\b|\bGC\b|broker.?memory|index.?size|14\s*MB", re.I),
    ),
    _Pattern(
        "authorization",
        "StandardAuthorizer.java",
        "Ticket raises ACL, authorization, or information-disclosure concerns.",
        re.compile(
            r"\bACL\b|authoriz|information.?disclosure|security|permissions|"
            r"which groups consume",
            re.I,
        ),
    ),
    _Pattern(
        "cross_cluster_replication",
        "MirrorCheckpointConnector.java",
        "Ticket is about MirrorMaker / cross-cluster replication.",
        re.compile(r"mirror|checkpoint|replication|failover|OffsetSync", re.I),
    ),
    _Pattern(
        "log_storage",
        "",
        "Ticket touches log segments, retention, or compaction.",
        re.compile(r"log.?segment|retention|compaction|tiered.?storage", re.I),
    ),
    _Pattern(
        "connect_runtime",
        "",
        "Ticket is about Connect workers or connector rebalancing.",
        re.compile(
            r"kafka.?connect|connect.?framework|connector.?rebalance|connect.?worker",
            re.I,
        ),
    ),
    _Pattern(
        "streams_runtime",
        "",
        "Ticket is about Kafka Streams topologies or internal topics.",
        re.compile(r"Kafka Streams|\bstreams\b topology", re.I),
    ),
    _Pattern(
        "cli_tooling",
        "",
        "Ticket is about shipped CLI tools.",
        re.compile(r"kafka-consumer-groups|command.?line|\bCLI\b", re.I),
    ),
)

_LABEL_CONCERNS: dict[str, str] = {
    "consumer-groups": "group_state_mutation",
    "security": "authorization",
    "acl": "authorization",
    "kip": "wire_protocol",
    "performance": "request_routing",
    "mirrormaker": "cross_cluster_replication",
    "mm2": "cross_cluster_replication",
    # Prefer the full product name — bare "connect" is too common (MM2 lives
    # under connect/mirror and must not auto-consult kafka-connect).
    "kafka-connect": "connect_runtime",
    "streams": "streams_runtime",
    "kafka-streams": "streams_runtime",
}


def ticket_blob(ticket: Ticket) -> str:
    labels = " ".join(ticket.labels or [])
    return f"{ticket.title}\n{ticket.description}\n{labels}"


def looks_like_group_discovery(ticket: Ticket) -> bool:
    """True when the ticket matches the MM2 checkpoint / ListGroups scenario."""
    blob = ticket_blob(ticket).lower()
    keys = (
        "group discovery",
        "findconsumergroups",
        "listconsumergroups",
        "listgroups",
        "reverse index",
        "checkpoint",
        "p99",
        "consumer-groups",
    )
    return any(k in blob for k in keys)


def infer_signals_from_ticket(ticket: Ticket) -> list[ImpactSignal]:
    """Derive impact signals from title, description, and labels."""
    blob = ticket_blob(ticket)
    found: dict[str, ImpactSignal] = {}

    for pat in _PATTERNS:
        if pat.regex.search(blob) and pat.concern not in found:
            found[pat.concern] = ImpactSignal(
                concern=pat.concern,
                evidence=pat.evidence,
                codepath=pat.codepath,
            )

    for label in ticket.labels or []:
        concern = _LABEL_CONCERNS.get(str(label).lower())
        if concern and concern not in found:
            codepath = next(
                (p.codepath for p in _PATTERNS if p.concern == concern), ""
            )
            found[concern] = ImpactSignal(
                concern=concern,
                evidence=f"Ticket label {label!r} maps to this concern.",
                codepath=codepath,
            )

    return list(found.values())


def merge_signals(*groups: list[ImpactSignal]) -> list[ImpactSignal]:
    """Dedupe by concern; first evidence/codepath wins."""
    out: dict[str, ImpactSignal] = {}
    for group in groups:
        for sig in group:
            out.setdefault(sig.concern, sig)
    return list(out.values())


# concern → must_approve rule name in the knowledge graph
CONCERN_APPROVAL_RULES: dict[str, str] = {
    "wire_protocol": "protocol_change",
    "public_java_api": "protocol_change",
    "broker_memory": "coordinator_memory_change",
    "authorization": "authorization_change",
}
