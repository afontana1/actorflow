# Runtime

## Execution model

The default runtime is an `asyncio` cooperative runtime.

Rules:
- one actor processes at most one message at a time
- actor state is private
- mailbox contents are dispatched by the runtime
- the scheduler picks runnable actors
- messages are routed and transported after emission

## Core flow

1. A message is enqueued into an actor mailbox.
2. The actor is marked runnable.
3. The scheduler yields the actor reference.
4. The dispatcher pops one or more messages from the mailbox.
5. middleware `before_receive(...)` hooks run.
6. the actor handler executes.
7. middleware `after_receive(...)` hooks run on success.
8. middleware `on_error(...)` hooks run on failure.
9. if the failure is still unhandled, supervision decides what to do.

## Runtime modules

### `runtime/cell.py`
Internal runtime container for actor, mailbox, context, and state.

### `runtime/registry.py`
In-memory registry for actor cells.

### `runtime/scheduler.py`
Runnable actor scheduling policies.

### `runtime/dispatcher.py`
Dispatch logic that drains mailboxes and wraps actor receive execution in middleware.

### `runtime/system.py`
Facade for spawning actors, sending messages, publishing events, timers, and runtime control.

## Time-aware execution

The runtime includes a timer scheduler backed by a heap. Delayed messages are
scheduled outside the main dispatch loop, which keeps normal dispatch fast while
supporting retries, reminders, and workflow deadlines.

## Mailbox variants

### FIFO mailbox
Default mailbox for ordinary actors. Backed by `collections.deque`.

### Priority mailbox
Uses `heapq` plus a monotonic sequence counter. Higher numeric `priority` values
are delivered before lower values, while equal priorities preserve insertion
order.

### Bounded mailbox
Adds backpressure or load-shedding semantics. Supported overflow policies are:
- `reject`: raise `MailboxFullError` and let the runtime dead-letter the message
- `drop_oldest`: evict the oldest message and keep the newest
- `drop_newest`: keep the existing queue and discard the incoming message

### Batching mailbox
Provides `pop_many(max_items)` for throughput-oriented actors that want to drain
multiple messages at a time.

## Scheduler expansion

The runtime now supports three scheduler policies:
- `FairScheduler`: FIFO actor activation with deduplication.
- `PriorityScheduler`: picks runnable actors with the highest priority hint first.
- `DeadlineScheduler`: defers activation until a hinted ready time, then prefers higher priority.

`ActorSystem` also supports `max_messages_per_run`, allowing the dispatcher to
drain more than one queued message during a single activation. This is especially
useful with `BatchingMailbox`.

## Auto-drain control

`ActorSystem(auto_drain=True)` preserves the original eager behavior: each `send()`
schedules the target actor and immediately drains the runtime.

Set `auto_drain=False` when you want to accumulate runnable actors first and then
call `await system.drain()` explicitly. This makes scheduler policy more visible,
especially with `PriorityScheduler` and larger batch sizes.

## Middleware-aware dispatch

The dispatcher now owns a `MiddlewareChain`.

This gives the runtime a clean place to attach:
- logging
- metrics
- tracing
- retries
- idempotency
- future validation and authorization hooks

That is a major architectural step because cross-cutting behavior is now attached
at the runtime boundary rather than spread through actor implementations.
