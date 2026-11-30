#!/usr/bin/env bash
# Launch five SME gRPC processes + the FastAPI gateway (mesh mode).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export SME_MESH=grpc
export PYTHONPATH="${ROOT}${PYTHONPATH:+:$PYTHONPATH}"

PY="${ROOT}/.venv/bin/python"
if [[ ! -x "$PY" ]]; then
  PY=python3
fi

pids=()
cleanup() {
  for pid in "${pids[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT

agents=(mirrormaker group-coordinator kafka-broker kafka-clients kafka-security)
for agent in "${agents[@]}"; do
  "$PY" -m agents.serve --agent "$agent" &
  pids+=($!)
done

# Wait for ports to accept connections
"$PY" - <<'PY'
import socket, time
from agents.grpc_mesh import DEFAULT_ADDRS
deadline = time.time() + 20
pending = set(DEFAULT_ADDRS.values())
while pending and time.time() < deadline:
    ready = set()
    for addr in pending:
        host, port = addr.rsplit(":", 1)
        try:
            with socket.create_connection((host, int(port)), timeout=0.2):
                ready.add(addr)
        except OSError:
            pass
    pending -= ready
    if pending:
        time.sleep(0.2)
if pending:
    raise SystemExit(f"SMEs failed to listen: {sorted(pending)}")
print("all SME gRPC servers up", flush=True)
PY

echo "Starting FastAPI gateway on :8080 (SME_MESH=grpc)"
exec "$PY" -m uvicorn api.main:app --host 0.0.0.0 --port 8080
