"""Wire the Apache Kafka SME network for tests, the API, and the UI.

Every implemented agent is reachable. Which of them get *consulted* on a
ticket is decided at runtime by ``agents.discovery``, not by this wiring.
Unimplemented directory entries (storage, streams, connect, tools) are
deliberately absent from the transport — if discovery ever decides they
must review, the finding records that gap instead of inventing a peer.

Mesh modes (``SME_MESH``)
-------------------------
``inprocess`` (default)
    All five agents in one process; ``DirectTransport`` function calls.
    Used by pytest and the single-process demo.

``grpc``
    Each SME is expected to run as its own ``python -m agents.serve`` process.
    ``build_network`` returns thin local shells with ``GrpcTransport`` so
    peers talk over the network. Prefer ``GrpcOwnerClient`` from the gateway
    so the HTTP edge does not embed every team.
"""

from __future__ import annotations

from typing import Any

from agents.base_agent import DirectTransport, SMEAgentBase
from agents.group_coordinator_agent import GroupCoordinatorAgent
from agents.grpc_mesh import GrpcTransport, mesh_mode, peer_addresses
from agents.kafka_broker_agent import KafkaBrokerAgent
from agents.kafka_clients_agent import KafkaClientsAgent
from agents.kafka_security_agent import KafkaSecurityAgent
from agents.mirrormaker_agent import MirrorMakerAgent
from agents.trace import Tracer, attach_tracer


IMPLEMENTED = (
    "mirrormaker",
    "group-coordinator",
    "kafka-broker",
    "kafka-clients",
    "kafka-security",
)


def build_network(
    *,
    tracer: Tracer | None = None,
    llms: dict[str, Any] | None = None,
) -> dict[str, SMEAgentBase]:
    """Return a dict of implemented agents, fully wired to each other.

    The owning agent for a ticket is ``network[ticket.team]``.
    """
    try:
        from knowledge_graph.bootstrap import ensure_knowledge_graph

        ensure_knowledge_graph()
    except Exception:  # noqa: BLE001
        pass

    llms = llms or {}

    mirrormaker = MirrorMakerAgent(llm=llms.get("mirrormaker"))
    coordinator = GroupCoordinatorAgent(llm=llms.get("group-coordinator"))
    broker = KafkaBrokerAgent(llm=llms.get("kafka-broker"))
    clients = KafkaClientsAgent(llm=llms.get("kafka-clients"))
    security = KafkaSecurityAgent(llm=llms.get("kafka-security"))

    agents: dict[str, SMEAgentBase] = {
        "mirrormaker": mirrormaker,
        "group-coordinator": coordinator,
        "kafka-broker": broker,
        "kafka-clients": clients,
        "kafka-security": security,
    }

    if mesh_mode() == "grpc":
        # Local agent objects are RPC clients only — real work runs in peer
        # processes. Discovery still runs in the owner process that receives
        # OwnTicket (see agents.serve).
        transport = GrpcTransport(peer_addresses())
        for agent in agents.values():
            agent._transport = transport
    else:
        for agent in agents.values():
            agent._transport = DirectTransport(agents)

    if tracer is not None:
        attach_tracer(tracer, agents.values())

    return agents
