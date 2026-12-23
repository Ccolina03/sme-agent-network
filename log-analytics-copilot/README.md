# SME Agent Network

Specialized engineering agents that pick up a ticket, figure out which teams are actually affected, skip the ones that aren’t, and write a short design decision — without a central orchestrator.

**Idea:** when something like a Kafka performance ticket lands, the owning SME investigates, discovers the blast radius across peer teams, deliberates with them, and lands a 1-pager. Humans still decide; the agents do the routing and the draft.

**Value:** less time spent pinging the wrong people, clearer ownership, and a decision brief you can review instead of a long chat thread.

## Demo

**[▶ Watch the demo (video)](https://cdn.jsdelivr.net/gh/Ccolina03/sme-agent-network@main/log-analytics-copilot/demo/sme-network-demo.mp4)**

~80s cut with beat captions, 3× mesh replay, and background music
(“Calm Loop / Relaxing” by wipics, [CC0](https://opengameart.org/content/calm-loop)).

```bash
python -m pytest -q
python -m api.main                    # http://127.0.0.1:8080
cd web && npm install && npm run dev  # http://localhost:3000
```

Open http://localhost:3000 → **Watch recorded demo** (or **Run live**).

## How it works

1. **Jira intake** — ticket routes to the owning SME (labels, or ownership graph when a codepath is cited)  
2. **Discovery** — impact signals from the ticket + ownership-graph lookups; consult who owns the blast radius, skip everyone else  
3. **Deliberation** — peers answer across the mesh  
4. **1-pager** — decision brief with consulted / skipped  

All nine Apache Kafka directory teams show under **Teams** (talked to vs not talked to).  
Peers use a typed protocol over **`DirectTransport`** (default, one process) or **gRPC** (`SME_MESH=grpc` — each SME is its own process).  
**FastAPI** remains the HTTP gateway either way.

### gRPC mesh (optional)

```bash
chmod +x scripts/run_grpc_mesh.sh
./scripts/run_grpc_mesh.sh   # 5 SME gRPC servers + API on :8080
```

Or manually: `SME_MESH=grpc python -m agents.serve --agent mirrormaker` (repeat per team), then start the API with `SME_MESH=grpc`.

## API gateway

Single external entry point — **FastAPI** on `:8080` (`api/main.py`).  
It does **not** run agent logic; it accepts tickets, routes to the owning SME, and streams/traces the run back to the UI.

```
Jira / UI / curl
      │  HTTPS + JSON
      ▼
┌─────────────────────────────┐
│  API gateway (FastAPI)      │
│  · normalize ticket shape   │
│  · route by owning team     │
│  · start agent run          │
│  · expose events + 1-pager  │
└─────────────┬───────────────┘
              │  team → owning SME
              ▼
        SME agent mesh
```

| Method | Path | Purpose |
|--------|------|---------|
| `POST` | `/api/tickets` | Start a ticket (returns id immediately) |
| `POST` | `/api/demo` | Start the canned MirrorMaker demo |
| `POST` | `/api/webhooks/jira` | Jira issue created → ticket run |
| `GET` | `/api/tickets/{id}` | Snapshot: events, finding, 1-pager |
| `GET` | `/api/tickets/{id}/stream` | SSE of events as they happen |
| `GET` | `/api/directory` | Discovery directory (teams / owns / answers) |
| `GET` | `/api/health` | Liveness + implemented agents |

Next.js rewrites `/api/*` → this gateway (`web/next.config.ts`, `API_URL`).

## Tech stack

**Languages**
- **Python** — agents, API gateway, discovery, knowledge graph, LLM router, tests  
- **TypeScript / React** — Next.js mesh UI  
- **SQL** — knowledge-graph schema (`knowledge_graph/schema.sql`)  
- **Markdown** — per-team runbooks + CODEOWNERS  

**Backend & agents**
- **FastAPI** + **Uvicorn** — API gateway (tickets, Jira webhooks, health, directory, traces)  
- **pytest** — ~558 unit / API / e2e tests  
- Peer **SME agents** — no central orchestrator; owning agent drives the run  

**Protocols & messaging**
- Typed **`ImpactRequest` / `ImpactResponse`** (`proto/`)  
- **`DirectTransport`** (default) or **gRPC** (`SME_MESH=grpc`) for peer consults  
- **SSE / JSON** from the FastAPI gateway to the UI  

**Graphs & ownership**
- **Knowledge graph** — team / repo / code-path ownership edges (Postgres-ready)  
- **CODEOWNERS** ingest + query (`knowledge_graph/`)  
- **Discovery directory** — impact signals → consult or skip with a recorded reason  

**Frontend**
- **Next.js 15** (App Router) + **React 19** + **CSS** — live mesh floor + cinematic demo replay  

**Integrations**
- **Jira** issue webhooks → normalized ticket → owning SME  
- Optional **LLM** providers via cheapest-model router + per-ticket budget (`llm/`)  

**Domain**
- Apache **Kafka** SME teams (MirrorMaker, Group Coordinator, Broker, Clients, Security, …)  

## Highlights (resume-ready)

- Built a **peer-to-peer SME agent mesh** (no central orchestrator) where the owning agent drives investigation, discovery, multi-round deliberation, and a design **1-pager**
- Implemented **impact-signal discovery** that consults only blast-radius owners and **skips ~50% of peers** with recorded reasons (demo: 4 consult / 4 skip) instead of a hardcoded peer list
- Shipped a **FastAPI API gateway** that normalizes **Jira webhooks** into tickets, routes by owning team, and exposes run traces for a **Next.js** mesh UI
- Modeled cross-team asks as a typed peer protocol (`ImpactRequest`/`ImpactResponse`) with **gRPC mesh mode** (`SME_MESH=grpc`) so each SME can run as its own process, plus ownership-graph lookups on discovery

## Jira

```
POST /api/webhooks/jira
```

Labels/components map to an SME team (`mirrormaker`, `group-coordinator`, `kafka-broker`, `kafka-clients`, `kafka-security`). See `api/main.py` for the payload shape.

## Deploy

| Piece | Host |
|-------|------|
| `web/` | Vercel |
| `api/` | Render / Fly / Railway |

Set `API_URL` for the Next.js rewrite in `web/next.config.ts`.

## Layout

```
agents/          SME agents, discovery, tracing
api/             FastAPI API gateway + Jira webhook
web/             Next.js mesh UI
proto/           Ticket / Finding / ImpactRequest·Response
knowledge_graph/ ownership ingest + query
llm/             cheapest-model router + budget
router/          team → agent intake
runbooks/        architecture + CODEOWNERS
demo/            recorded walkthrough video
```
