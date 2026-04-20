# Architecture

## Design principles

### Structural principles
- composition over inheritance
- ports and adapters
- policy/mechanism separation
- protocol-oriented design
- immutable messages by default
- isolated mutable state inside actors only
- async-first runtime

### SOLID
- single responsibility for actors, mailboxes, runtime, routing, supervision, and workflow policies
- open/closed pluggable implementations
- dependency inversion through protocols and abstractions

### GRASP
- information expert: actors own state transitions
- controller: runtime coordinates execution
- low coupling through messages and refs
- high cohesion in each subsystem
- protected variations around transports and policies

## Cross-cutting concerns

These are built into the design rather than added later:
- observability
- retries and backoff
- dead letters
- backpressure
- idempotency
- persistence and recovery
- configuration
- schema evolution
- deterministic testing
- security hooks

## Data structures

Recommended structures by subsystem:
- FIFO mailbox: `collections.deque`
- bounded mailbox: `collections.deque` with explicit overflow policy
- priority mailbox: `heapq` + monotonic sequence counter
- batching mailbox: `collections.deque` with batch-drain API
- actor registry: `dict`
- pub/sub observer index: `defaultdict(... OrderedDict(...))`
- scheduling queues: `deque` or `heapq` depending on policy
- FSM transitions: nested `dict`
- supervision tree: parent/child adjacency maps
- workflow checkpoints: append-only in-memory lists or file-backed JSONL logs keyed by workflow name
- consistent hashing: sorted ring + `bisect`
- event stores: append-only stream logs with per-stream sequence numbers
- durable mailboxes: local JSON file plus in-memory replay queue

## Public API boundary

The public API should start small:
- `Actor`
- `ActorRef`
- `MessageEnvelope`
- `ActorSystem`
- `Router`
- `Scheduler`
- `SupervisorStrategy`

Everything else remains internal until stable.

## Scheduling model

Scheduling is explicit policy. Messages provide urgency through `MessageEnvelope.priority`, and the system converts that into a `SchedulingHint` when an actor becomes runnable. Scheduler implementations can ignore or honor the hint without changing actor code.

## Workflow architecture

The workflow layer now spans several architectures on top of the same runtime:
- actor-backed pipelines
- explicit orchestrators
- compensation-oriented sagas
- DAG/graph workflows
- event-driven choreographies

Those models share execution policies such as retries, timeouts, and checkpoint writing, but keep their coordination logic separate so each style stays cohesive.
