"""gRPC mesh — each SME is its own process; peers consult across the network.

Default demo/tests still use ``DirectTransport`` (``SME_MESH=inprocess``).
Set ``SME_MESH=grpc`` and run ``python -m agents.serve --agent <id>`` for
each team so consults cross process boundaries.
"""

from __future__ import annotations

import json
import logging
import os
from concurrent import futures
from typing import Any

from agents.base_agent import PeerTransport
from proto.sme_agents import ImpactRequest, ImpactResponse, Ticket

logger = logging.getLogger(__name__)

# Default localhost ports — one process per implemented SME.
DEFAULT_ADDRS: dict[str, str] = {
    "mirrormaker": "127.0.0.1:50051",
    "group-coordinator": "127.0.0.1:50052",
    "kafka-broker": "127.0.0.1:50053",
    "kafka-clients": "127.0.0.1:50054",
    "kafka-security": "127.0.0.1:50055",
}


def mesh_mode() -> str:
    return os.environ.get("SME_MESH", "inprocess").strip().lower()


def peer_addresses() -> dict[str, str]:
    """Resolve agent_id → host:port.

    Override with ``SME_MESH_ADDRS=mirrormaker=host:port,group-coordinator=...``
    or per-agent ``SME_ADDR_MIRRORMAKER=host:port`` (underscores, uppercased).
    """
    addrs = dict(DEFAULT_ADDRS)
    blob = os.environ.get("SME_MESH_ADDRS", "").strip()
    if blob:
        for part in blob.split(","):
            if "=" not in part:
                continue
            agent_id, hostport = part.split("=", 1)
            addrs[agent_id.strip()] = hostport.strip()
    for agent_id in list(addrs):
        env_key = "SME_ADDR_" + agent_id.replace("-", "_").upper()
        if os.environ.get(env_key):
            addrs[agent_id] = os.environ[env_key].strip()
    return addrs


class GrpcTransport(PeerTransport):
    """``PeerTransport`` that calls a remote SME's ``ConsultAbout`` RPC."""

    def __init__(self, addresses: dict[str, str] | None = None, timeout_s: float = 60.0):
        self._addresses = peer_addresses() if addresses is None else addresses
        self._timeout_s = timeout_s
        self.calls: list[ImpactRequest] = []
        self._channels: dict[str, Any] = {}

    def consult(self, peer_agent_id: str, request: ImpactRequest) -> ImpactResponse:
        self.calls.append(request)
        target = self._addresses.get(peer_agent_id)
        if not target:
            return ImpactResponse(
                request_id=request.request_id,
                from_agent=peer_agent_id,
                to_agent=request.from_agent,
                verdict="unknown",
                timed_out=True,
                summary=f"GrpcTransport: no address for {peer_agent_id}",
            )
        try:
            import grpc
            from proto import sme_peer_pb2, sme_peer_pb2_grpc
        except ImportError as exc:
            return ImpactResponse(
                request_id=request.request_id,
                from_agent=peer_agent_id,
                to_agent=request.from_agent,
                verdict="unknown",
                timed_out=True,
                summary=f"GrpcTransport: grpcio not installed ({exc})",
            )

        try:
            channel = self._channels.get(peer_agent_id)
            if channel is None:
                channel = grpc.insecure_channel(target)
                self._channels[peer_agent_id] = channel
            stub = sme_peer_pb2_grpc.SMEPeerStub(channel)
            raw = stub.ConsultAbout(
                sme_peer_pb2.JsonPayload(json=json.dumps(request.to_dict())),
                timeout=self._timeout_s,
            )
            return ImpactResponse.from_dict(json.loads(raw.json))
        except Exception as exc:  # noqa: BLE001
            logger.warning("gRPC consult to %s failed: %s", peer_agent_id, exc)
            return ImpactResponse(
                request_id=request.request_id,
                from_agent=peer_agent_id,
                to_agent=request.from_agent,
                verdict="unknown",
                timed_out=True,
                summary=f"GrpcTransport: {peer_agent_id} unreachable ({exc})",
            )

    def close(self) -> None:
        for ch in self._channels.values():
            try:
                ch.close()
            except Exception:  # noqa: BLE001
                pass
        self._channels.clear()


class GrpcOwnerClient:
    """Gateway-side client: ``OwnTicket`` on the owning SME process only."""

    def __init__(self, addresses: dict[str, str] | None = None, timeout_s: float = 180.0):
        self._addresses = peer_addresses() if addresses is None else addresses
        self._timeout_s = timeout_s

    def own_ticket(self, ticket: Ticket) -> dict[str, Any]:
        """Returns ``{finding, events, trace, doc?}`` from the owner process."""
        import grpc
        from proto import sme_peer_pb2, sme_peer_pb2_grpc

        target = self._addresses.get(ticket.team)
        if not target:
            raise ValueError(f"no gRPC address for owning team {ticket.team!r}")
        channel = grpc.insecure_channel(target)
        try:
            stub = sme_peer_pb2_grpc.SMEPeerStub(channel)
            raw = stub.OwnTicket(
                sme_peer_pb2.JsonPayload(json=json.dumps(ticket.to_dict())),
                timeout=self._timeout_s,
            )
            return json.loads(raw.json)
        finally:
            channel.close()


def _make_servicer(agent: Any):
    """Build SMEPeer servicer bound to a single in-process agent instance."""
    import grpc
    from proto import sme_peer_pb2, sme_peer_pb2_grpc

    class _Servicer(sme_peer_pb2_grpc.SMEPeerServicer):
        def ConsultAbout(self, request, context):  # noqa: N802
            try:
                req = ImpactRequest.from_dict(json.loads(request.json))
                resp = agent.consult_about(req, depth=req.consultation_depth)
                return sme_peer_pb2.JsonPayload(json=json.dumps(resp.to_dict()))
            except Exception as exc:  # noqa: BLE001
                logger.exception("[%s] ConsultAbout failed", agent.AGENT_NAME)
                context.set_code(grpc.StatusCode.INTERNAL)
                context.set_details(str(exc))
                return sme_peer_pb2.JsonPayload(json="{}")

        def OwnTicket(self, request, context):  # noqa: N802
            try:
                from agents.design_doc import render_one_pager
                from agents.trace import Tracer, attach_tracer

                ticket = Ticket.from_dict(json.loads(request.json))
                tracer = Tracer(ticket_id=ticket.ticket_id, title=ticket.title)
                events: list[dict[str, Any]] = []

                def _push(event):
                    events.append(event.to_dict())

                tracer.on_event(_push)
                attach_tracer(tracer, [agent])
                finding = agent.own_ticket(ticket)
                payload = {
                    "finding": finding.to_dict(),
                    "doc": render_one_pager(finding),
                    "events": events,
                    "trace": tracer.to_dict(),
                }
                return sme_peer_pb2.JsonPayload(json=json.dumps(payload))
            except Exception as exc:  # noqa: BLE001
                logger.exception("[%s] OwnTicket failed", agent.AGENT_NAME)
                context.set_code(grpc.StatusCode.INTERNAL)
                context.set_details(str(exc))
                return sme_peer_pb2.JsonPayload(json="{}")

    return _Servicer()


def build_agent(agent_id: str, *, llms: dict[str, Any] | None = None) -> Any:
    """Construct one SME and wire ``GrpcTransport`` to the other teams."""
    from agents.group_coordinator_agent import GroupCoordinatorAgent
    from agents.kafka_broker_agent import KafkaBrokerAgent
    from agents.kafka_clients_agent import KafkaClientsAgent
    from agents.kafka_security_agent import KafkaSecurityAgent
    from agents.mirrormaker_agent import MirrorMakerAgent

    try:
        from knowledge_graph.bootstrap import ensure_knowledge_graph

        ensure_knowledge_graph()
    except Exception:  # noqa: BLE001
        pass

    llms = llms or {}
    factories = {
        "mirrormaker": MirrorMakerAgent,
        "group-coordinator": GroupCoordinatorAgent,
        "kafka-broker": KafkaBrokerAgent,
        "kafka-clients": KafkaClientsAgent,
        "kafka-security": KafkaSecurityAgent,
    }
    if agent_id not in factories:
        raise ValueError(f"unknown agent {agent_id!r}; known: {sorted(factories)}")

    agent = factories[agent_id](llm=llms.get(agent_id))
    agent._transport = GrpcTransport(peer_addresses())
    return agent


def serve_agent(agent_id: str, hostport: str | None = None) -> None:
    """Block: run one SME gRPC server on ``hostport`` (default from env map)."""
    import grpc
    from proto import sme_peer_pb2_grpc

    hostport = hostport or peer_addresses()[agent_id]
    agent = build_agent(agent_id)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    sme_peer_pb2_grpc.add_SMEPeerServicer_to_server(_make_servicer(agent), server)
    if not server.add_insecure_port(hostport):
        raise RuntimeError(f"failed to bind gRPC port {hostport}")
    server.start()
    logger.info("[%s] gRPC SME listening on %s", agent_id, hostport)
    print(f"[{agent_id}] gRPC SME listening on {hostport}", flush=True)
    server.wait_for_termination()
