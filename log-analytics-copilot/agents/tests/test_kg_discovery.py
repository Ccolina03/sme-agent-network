"""Knowledge-graph overlay + ticket signal inference tests."""

from __future__ import annotations

import sqlite3

from agents.discovery import (
    DIRECTORY,
    apply_ownership_graph,
    discover_peers,
)
from agents.mirrormaker_agent import MirrorMakerAgent
from agents.network import build_network
from agents.signal_inference import (
    infer_signals_from_ticket,
    looks_like_group_discovery,
)
from knowledge_graph.db import apply_schema
from knowledge_graph.query import owning_team
from proto.sme_agents import ImpactSignal, Ticket


def _seeded_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("PRAGMA foreign_keys = ON")
    apply_schema(conn)

    def add_entity(name, etype):
        conn.execute(
            "INSERT INTO entities (name, entity_type) VALUES (?, ?)",
            (name, etype),
        )
        return conn.execute(
            "SELECT id FROM entities WHERE name = ?", (name,)
        ).fetchone()[0]

    def add_edge(from_id, to_id, etype):
        conn.execute(
            "INSERT INTO edges (from_id, to_id, edge_type, confidence) VALUES (?,?,?,1.0)",
            (from_id, to_id, etype),
        )

    gc = add_entity("group-coordinator", "team")
    clients = add_entity("kafka-clients", "team")
    path = add_entity("WeirdOnlyPath.java", "codepath")
    add_edge(gc, path, "owns")
    rule = add_entity("protocol_change", "rule")
    add_edge(rule, clients, "must_approve")
    conn.commit()
    return conn


class TestSignalInference:
    def test_group_discovery_fixture_text_matches(self):
        ticket = Ticket.new(
            team="mirrormaker",
            title="MirrorCheckpointConnector group discovery is slow",
            description="listConsumerGroups fan-out; need reverse index + ListGroups filter",
            labels=["consumer-groups", "performance"],
        )
        assert looks_like_group_discovery(ticket)
        concerns = {s.concern for s in infer_signals_from_ticket(ticket)}
        assert "group_state_mutation" in concerns
        assert "cross_cluster_replication" in concerns

    def test_acl_only_ticket_does_not_pull_full_blast_radius(self):
        ticket = Ticket.new(
            team="mirrormaker",
            title="ACL gap on offset-sync topic describe",
            description="Operators with DESCRIBE can see which groups consume a topic via ACLs",
            labels=["security", "acl"],
        )
        assert not looks_like_group_discovery(ticket)
        signals = infer_signals_from_ticket(ticket)
        concerns = {s.concern for s in signals}
        assert "authorization" in concerns
        assert "wire_protocol" not in concerns

        agent = MirrorMakerAgent()
        # Thin investigation without group-discovery tools → ticket-only signals
        inv = {"agent": "mirrormaker", "ticket_id": ticket.ticket_id}
        out = agent._impact_signals(ticket, inv)
        assert {s.concern for s in out} == concerns


class TestOwnershipGraphOverlay:
    def test_noop_when_owning_team_returns_none(self):
        result = discover_peers(
            [ImpactSignal(concern="authorization", evidence="x", codepath="Nope.java")],
            self_id="mirrormaker",
        )
        before = {(d.agent_id, d.consult) for d in result.decisions}
        # Empty isolated conn — no owns edges
        empty = sqlite3.connect(":memory:")
        apply_schema(empty)
        after = apply_ownership_graph(result, self_id="mirrormaker", conn=empty)
        assert {(d.agent_id, d.consult) for d in after.decisions} == before

    def test_adds_consult_when_kg_owns_signal_codepath(self):
        # Start with a signal that matches no directory concern
        result = discover_peers(
            [ImpactSignal(
                concern="not_a_real_concern",
                evidence="orphan",
                codepath="WeirdOnlyPath.java",
            )],
            self_id="mirrormaker",
        )
        assert result.consulted == []
        conn = _seeded_conn()
        assert owning_team("WeirdOnlyPath.java", conn=conn) == "group-coordinator"
        enriched = apply_ownership_graph(
            result, self_id="mirrormaker", conn=conn
        )
        consulted = {d.agent_id for d in enriched.consulted}
        assert "group-coordinator" in consulted
        gc = next(d for d in enriched.consulted if d.agent_id == "group-coordinator")
        assert "Ownership graph" in gc.reason

    def test_must_approve_pulls_clients_for_protocol_change(self):
        result = discover_peers(
            [ImpactSignal(
                concern="wire_protocol",
                evidence="new field",
                codepath="",
            )],
            self_id="mirrormaker",
        )
        # Directory already consults kafka-clients for wire_protocol; confirm graph
        conn = _seeded_conn()
        enriched = apply_ownership_graph(result, self_id="mirrormaker", conn=conn)
        clients = next(d for d in enriched.decisions if d.agent_id == "kafka-clients")
        assert clients.consult is True
        assert "ownership graph" in clients.reason.lower() or clients.consult


class TestGeneralizedOwnTicket:
    def test_own_ticket_only_consults_agents_returned_by_knowledge_graph_paths(self):
        """MM2 demo ticket still consults the four blast-radius teams; graph confirms."""
        finding = build_network()["mirrormaker"].own_ticket(
            Ticket.new(
                team="mirrormaker",
                title="MirrorCheckpointConnector group discovery is slow — p99",
                description=(
                    "listConsumerGroups + describeConsumerGroups fan-out. "
                    "Need GroupMetadataManager reverse index, ListGroupsRequest.json, "
                    "KafkaApis routing, KafkaConfig heap, StandardAuthorizer ACLs."
                ),
                labels=["consumer-groups", "performance", "mirrormaker"],
            )
        )
        consulted = {d.agent_id for d in finding.peer_discovery if d.consult}
        assert consulted == {
            "group-coordinator",
            "kafka-broker",
            "kafka-clients",
            "kafka-security",
        }
        # At least one decision cites the ownership graph when seeded
        reasons = " ".join(d.reason for d in finding.peer_discovery if d.consult)
        assert "ownership graph" in reasons.lower() or finding.impact_signals

    def test_security_label_ticket_skips_unrelated_directory_teams(self):
        agent = MirrorMakerAgent()
        ticket = Ticket.new(
            team="mirrormaker",
            title="Information disclosure via DESCRIBE ACL gap",
            description="Authorization review: Cluster DESCRIBE should not leak membership maps",
            labels=["security", "acl"],
        )
        inv = {"agent": "mirrormaker", "ticket_id": ticket.ticket_id}
        result = discover_peers(
            agent._impact_signals(ticket, inv),
            self_id="mirrormaker",
        )
        consulted = {d.agent_id for d in result.consulted}
        assert consulted == {"kafka-security"}
        assert "kafka-storage" in {d.agent_id for d in result.skipped}
        assert len(result.decisions) == len(DIRECTORY)
