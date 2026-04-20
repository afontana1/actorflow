# Observability and middleware

Observability and middleware are the main **cross-cutting mechanisms** in `actorflow`.
They let the runtime add behavior around message handling without pushing logging,
metrics, tracing, retries, or duplicate detection into business actors.

## Why middleware exists

Actors should focus on domain behavior:
- receive a message
- update local state
- emit messages
- publish events

They should not be forced to implement:
- timing and metrics logic
- trace propagation
- duplicate suppression
- generic retry rules
- standard receive/error logging

That belongs in a middleware pipeline around dispatch.

## Execution position in the runtime

For each dispatched message, the runtime now uses this shape:

1. dispatcher pops a message from the mailbox
2. `before_receive(...)` middleware hooks run in registration order
3. actor handler executes
4. `after_receive(...)` hooks run in reverse order on success
5. `on_error(...)` hooks run in reverse order on failure
6. if no middleware handles the failure, supervision takes over

This keeps policies layered and composable.

## Current middleware components

### MetricsMiddleware
Collects in-memory counters and timings.

Current metrics include:
- total messages received
- total successful messages
- total failed messages
- per-actor counts
- processing duration samples in milliseconds

This is intentionally simple for now, but the abstraction can later back a real
metrics backend such as Prometheus or OpenTelemetry.

### TracingMiddleware
Adds lightweight trace/span context around message handling.

Current behavior:
- reads `trace_id` from message headers when present
- creates a new span id for the receive operation
- publishes trace lifecycle runtime events
- exposes current trace context via context variables during actor execution

This gives us a practical local tracing model before integrating a full tracing SDK.

### LoggingMiddleware
Wraps receive start, success, and failure with standard logger calls.

It currently uses Python's built-in `logging` module and includes message and actor
metadata in `extra` fields.

### IdempotencyMiddleware
Skips duplicate messages based on either:
- `headers["idempotency_key"]`, or
- `message_id` when no explicit key is provided

The current implementation uses an in-memory key store and marks keys only after a
successful handler execution.

### RetryMiddleware
Schedules retries through the runtime timer service rather than sleeping inside
handlers or dispatcher loops.

Current behavior:
- reads retry attempt metadata from headers
- computes a retry delay using a base delay and multiplier
- resubmits the same message to the actor after the delay
- emits a retry scheduling runtime event
- suppresses propagation to supervision for handled retry cases

This is the first concrete integration point between middleware and time-aware
execution.

## Runtime event stream

The runtime now emits events into an in-memory `EventStream`.

Examples of event types currently emitted:
- `actor.spawned`
- `actor.stopped`
- `actor.restarted`
- `message.enqueued`
- `message.delayed`
- `message.failed`
- `message.dead_letter`
- `message.retry_scheduled`
- `message.duplicate_skipped`
- `topic.subscribed`
- `topic.published`
- `trace.started`
- `trace.finished`
- `trace.failed`

This event stream is useful for:
- tests
- local debugging
- future adapters to metrics/logging/tracing backends
- runtime dashboards and inspection tools later

## Design patterns in this layer

### Middleware / Interceptor
Primary pattern for cross-cutting behavior around dispatch.

### Observer
Used conceptually by the event stream and pub/sub infrastructure.

### Strategy
Still used by schedulers, routers, and supervisors. Middleware complements those,
rather than replacing them.

## Interaction with supervision

Middleware gets the first opportunity to respond to an exception thrown from an
actor handler.

If middleware **handles** the error, the dispatcher does not escalate it.
If middleware does **not** handle it, the dispatcher raises `ActorProcessingError`
and supervision decides whether to resume, restart, stop, or escalate.

That means:
- retry is a middleware concern when the failure is recoverable and message-local
- restart is a supervision concern when the actor instance itself is unhealthy

## Current limitations

This phase is intentionally local and in-memory.

Still missing in the observability/cross-cutting space:
- persistent idempotency storage
- structured log adapters
- real metrics exporter
- OpenTelemetry integration
- richer circuit breaker semantics
- stronger bulkhead isolation
- middleware-based validation and authorization hooks
- audit trails persisted across process restarts

## Summary

The project now has a real **cross-cutting architecture**:
- middleware around dispatch
- runtime event emission
- in-memory metrics
- lightweight tracing
- logging hooks
- duplicate suppression
- retry scheduling

That is the right base for hardening the rest of the engine without duplicating
infrastructure logic inside actors and workflows.
