"""gRPC mesh transport — peers are separate processes."""

from __future__ import annotations

import time

import grpc
import pytest

from agents.grpc_mesh import (
    GrpcOwnerClient,
    GrpcTransport,
    _make_servicer,
    build_agent,
)
from proto import sme_peer_pb2_grpc
from proto.sme_agents import ImpactRequest, Ticket


def _start_server(agent_id: str, hostport: str, addresses: dict[str, str]):
    from concurrent import futures

    agent = build_agent(agent_id)
    agent._transport = GrpcTransport(addresses)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    sme_peer_pb2_grpc.add_SMEPeerServicer_to_server(_make_servicer(agent), server)
    assert server.add_insecure_port(hostport), hostport
    server.start()
    return server


@pytest.fixture(scope="module")
def grpc_mesh():
    """Five SME gRPC servers on dedicated test ports."""
    import os

    addrs = {
        "mirrormaker": "127.0.0.1:51051",
        "group-coordinator": "127.0.0.1:51052",
        "kafka-broker": "127.0.0.1:51053",
        "kafka-clients": "127.0.0.1:51054",
        "kafka-security": "127.0.0.1:51055",
    }
    os.environ["SME_MESH_ADDRS"] = ",".join(f"{k}={v}" for k, v in addrs.items())
    servers = []
    try:
        for agent_id, hostport in addrs.items():
            servers.append(_start_server(agent_id, hostport, addrs))
        time.sleep(0.3)
        yield addrs
    finally:
        for s in servers:
            s.stop(grace=0)
        os.environ.pop("SME_MESH_ADDRS", None)


class TestGrpcTransport:
    def test_missing_address_times_out(self):
        t = GrpcTransport(addresses={})
        req = ImpactRequest.new(
            from_agent="mirrormaker",
            to_agent="kafka-broker",
            ticket_id="t",
            request_type="design_review",
            context="c",
            question="q",
        )
        resp = t.consult("kafka-broker", req)
        assert resp.timed_out is True

    def test_consult_crosses_process_boundary(self, grpc_mesh):
        transport = GrpcTransport(addresses=grpc_mesh)
        req = ImpactRequest.new(
            from_agent="mirrormaker",
            to_agent="kafka-security",
            ticket_id="t-grpc",
            request_type="design_review",
            context="ACL gap on topic describe",
            question="Does DESCRIBE leak group membership?",
            codepaths_of_interest=["StandardAuthorizer.java"],
        )
        resp = transport.consult("kafka-security", req)
        assert resp.timed_out is False
        assert resp.from_agent == "kafka-security"
        assert resp.verdict in {"agreed", "needs_changes", "blocked", "unknown"}
        assert resp.summary


class TestGrpcOwnTicket:
    def test_gateway_own_ticket_rpc(self, grpc_mesh):
        client = GrpcOwnerClient(addresses=grpc_mesh)
        ticket = Ticket.new(
            team="mirrormaker",
            title="MirrorCheckpointConnector group discovery is slow — p99",
            description=(
                "listConsumerGroups fan-out. Need GroupMetadataManager reverse index, "
                "ListGroupsRequest.json, KafkaApis routing, KafkaConfig heap, "
                "StandardAuthorizer ACLs."
            ),
            labels=["consumer-groups", "performance", "mirrormaker"],
        )
        payload = client.own_ticket(ticket)
        assert payload["finding"]["owning_agent"] == "mirrormaker"
        consulted = {
            d["agent_id"]
            for d in payload["finding"]["peer_discovery"]
            if d.get("consult")
        }
        assert "kafka-security" in consulted
        assert "group-coordinator" in consulted
        assert payload.get("events")
