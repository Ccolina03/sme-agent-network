"""Run one SME as its own gRPC process.

Example::

    python -m agents.serve --agent mirrormaker
    python -m agents.serve --agent group-coordinator --addr 127.0.0.1:50052
"""

from __future__ import annotations

import argparse
import logging

from agents.grpc_mesh import DEFAULT_ADDRS, serve_agent


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Serve one SME agent over gRPC")
    parser.add_argument(
        "--agent",
        required=True,
        choices=sorted(DEFAULT_ADDRS),
        help="Which SME team this process is",
    )
    parser.add_argument(
        "--addr",
        default=None,
        help="host:port (default from SME_MESH_ADDRS / built-in map)",
    )
    args = parser.parse_args(argv)
    serve_agent(args.agent, hostport=args.addr)


if __name__ == "__main__":
    main()
