# actorflow

`actorflow` is a Python package scaffold for an actor-oriented workflow engine.

## What it is

The project is designed around the **actor model**:
- actors are isolated computational units
- actors communicate by message passing
- each actor owns its own state
- a runtime dispatches work and enforces execution semantics
- policies such as routing, scheduling, supervision, and persistence are pluggable

## What this repository includes

- a full `src/` package layout
- documentation covering the package blueprint, concepts, execution model, patterns, and code structure
- an implemented runtime foundation
- examples and tests for the current phases

## Implemented runtime capabilities

Core runtime:
- `MessageEnvelope`
- `ActorRef`
- `Actor` protocol and `BaseActor`
- `ActorContext`
- `ActorCell`
- in-memory registry
- dispatcher
- local `ActorSystem`

Mailboxes:
- FIFO mailbox
- bounded mailbox with explicit overflow policies
- priority mailbox
- batching mailbox

Scheduling and time:
- fair scheduler
- priority scheduler
- deadline scheduler
- timer-based delayed delivery
- actor self-timeouts
- batch-aware dispatch with configurable `max_messages_per_run`

Reliability:
- one-for-one supervision with stop, restart, resume, and escalate actions
- dead-letter capture for failed and undeliverable messages
- supervision tree for parent/child relationships

State:
- finite-state-machine helper
- in-memory workflow checkpoint store

Routing:
- publish/subscribe observer index
- direct router
- topic pub/sub router
- broadcast router
- content-based router
- consistent-hash router
- workflow router

Cross-cutting runtime behavior:
- middleware chain around dispatch
- runtime event stream
- in-memory metrics middleware
- tracing middleware with lightweight trace/span propagation
- logging middleware
- idempotency middleware
- retry middleware integrated with timer-based delayed delivery

## Implemented workflow capabilities

- pipeline workflows
- orchestrated workflows
- saga workflows with compensation
- graph/DAG workflows with joins, branching, fan-out helpers, and conditional edges
- choreography workflows over pub/sub topics
- workflow retries and explicit per-step timeouts
- workflow checkpoint writing after successful steps
- checkpoint resume for orchestrated, saga, and graph workflows

## Current test status

The repository includes unit, integration, and contract tests, and the full suite currently passes.

## What is left

The biggest remaining areas are:
- durable state and persistence
- event sourcing and snapshots
- durable mailboxes and durable checkpoints
- transport and remote actor support
- stronger workflow hardening for cancellation, deadlines, audit history, and restart recovery
- richer operational adapters for logs, metrics, tracing, and configuration

## Rough remaining roadmap

At the level we have been building in phases, there are about **4 major phases left**:

1. **State and durability**
   - snapshots
   - event sourcing
   - durable checkpoint store
   - durable mailboxes

2. **Workflow hardening**
   - cancellation
   - workflow-level deadlines
   - stronger parallel execution and fan-in helpers
   - durable resume after process restart
   - execution history / audit trail

3. **Distributed runtime and transports**
   - serialization hardening
   - multiprocessing transport
   - Redis transport
   - Kafka transport
   - HTTP / remote actor refs

4. **Production hardening and platform concerns**
   - richer metrics/log exporters
   - OpenTelemetry integration
   - config/deployment descriptors
   - security/validation hooks
   - deterministic tooling and operational polish

That count is approximate because some items can be split further, but it is a realistic top-level map from here.


## New in distributed/runtime and production hardening

This revision adds:

- remote-capable `ActorRef` values with `node_id` and `transport`
- multi-node local transport simulation
- queue-based multiprocessing transport
- HTTP/Redis/Kafka adapter surfaces
- serializer registry with JSON round-trip support and schema upcasting hooks
- config loading and runtime construction from JSON/TOML
- validation middleware
- header-token authentication middleware
- JSONL event export and metrics snapshots

See `docs/distributed-runtime.md` and `docs/production-hardening.md`.


## Recovery and delivery hardening

This pass adds three major improvements:
- supervised actor restart can now restore snapshot state and replay events
- durable mailboxes use append/ack JSONL logs with compaction
- remote delivery now returns acknowledgments, detects duplicates, and exposes consumer helpers for HTTP/Redis/Kafka adapters


## Final hardening additions

- OpenTelemetry-style span export and Prometheus text metrics export
- JSON line structured logging support
- HMAC signed-message verification and capability authorization
- parallel graph execution
- benchmark helpers and a benchmark example
- bulk durable mailbox operations for higher-throughput persistence


## Packaging and release

This repository is set up to be built and published as a Python package.

```bash
python -m pip install -e .[dev]
python -m pytest
python -m build
python -m twine check dist/*
```

Repository automation:
- `.github/workflows/ci.yml` runs lint, tests, type checks, and package build checks
- `.github/workflows/publish.yml` publishes tagged releases to PyPI
- `.github/workflows/docs.yml` deploys the MkDocs site to GitHub Pages

For maintainers, see `CONTRIBUTING.md`, `RELEASING.md`, and `CHANGELOG.md`.
