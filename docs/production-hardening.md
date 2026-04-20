# Production and platform hardening

This phase adds the cross-cutting pieces needed to move from a capable framework toward a deployable engine.

## Configuration

Actorflow includes:

- `RuntimeConfig`
- `TransportConfig`
- `SecurityConfig`
- `ValidationConfig`
- `load_runtime_config(...)`
- `build_actor_system(...)`

These cover scheduler selection, mailbox selection, middleware wiring, transport wiring, and simple security/validation policies.

## Validation hooks

`MessageValidationMiddleware` lets you register per-message-type validators.

Typical uses:

- required field checks
- shape checks for dict payloads
- enforcing invariants before actor execution

Validation failures are emitted as runtime events and routed to dead letters.

## Security hooks

`HeaderTokenAuthMiddleware` adds a lightweight authentication hook based on message headers.

This is intentionally simple, but it creates the correct extension point for stronger authn/authz later.

## Observability exporters

Added:

- `JsonLineEventExporter`
- `MetricsSnapshotExporter`

These make it easy to persist runtime events and snapshot metrics without committing to any single vendor.

## Remaining production work

Still worth doing later:

- stronger authz and capability policies
- OpenTelemetry exporters and semantic conventions
- broker consumers for Redis/Kafka
- deployment descriptors for multi-node layouts
- schema migration plans for persistent stores
- richer remote delivery guarantees


## Recovery and delivery hardening

### Restart recovery
Actors can now recover state during supervised restart by combining:
- latest snapshots from a snapshot store
- event replay from an event store after the snapshot sequence

Actors opt in via duck-typed hooks such as `load_snapshot_state(...)` and `apply_event(...)`.

### Durable mailbox internals
The durable mailbox now uses an append/ack JSONL log. This improves write behavior and supports compaction instead of rewriting the full queue after every mutation.

### Distributed guarantees
Remote delivery surfaces acknowledgments and duplicate detection. The in-memory local transport supports retry attempts, and the HTTP/Redis/Kafka adapters expose consume/receive hooks that feed inbound serialized envelopes into the runtime.


## Final hardening additions

- OpenTelemetry-style span export from runtime trace events
- Prometheus text metrics export
- JSON line logging formatter
- HMAC signed-message verification
- capability-based authorization middleware
- parallel graph execution
- benchmark helpers and example suite
- bulk durable mailbox pop/push helpers
