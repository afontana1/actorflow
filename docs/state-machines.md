# State Machines

## Purpose

Finite-state-machine actors make long-running workflows and protocol handling explicit.

## Representation

The recommended structure is a transition table:
- current state
- incoming message type
- optional guard
- optional action
- next state

## Phase 1 helper

Phase 1 includes a lightweight FSM helper that:
- stores a current state
- registers transitions
- validates message-triggered state changes
- runs optional actions


## State and durability

The `state/` package now includes concrete persistence helpers:
- `InMemorySnapshotStore` and `FileSnapshotStore`
- `InMemoryEventStore` and `FileEventStore`
- `InMemoryCheckpointStore` and `FileCheckpointStore`
- `EventSourcedState` for replay-driven state reconstruction

### Snapshots
A snapshot captures the latest known state for an actor or entity:
- `actor_id`
- `version`
- `state`
- optional metadata

Snapshots are a good fit when restart speed matters more than retaining every domain event.

### Event sourcing
An event store keeps an append-only stream of domain events. State is rebuilt by replaying those events through a reducer.

Current implementation notes:
- file-backed stores use local JSONL files
- sequence numbers are maintained per stream
- `EventSourcedState.rehydrate()` rebuilds state from the full stream

### Workflow checkpoints
Workflow checkpoints persist workflow progress after completed steps. The workflow layer can already resume from the latest checkpoint, and now that can survive process restarts through `FileCheckpointStore`.

### Durable mailboxes
The mailbox package now includes `DurableMailbox`, a file-backed queue for simple local durability and replay. It currently rewrites its file on each mutation, which is deliberately simple and correct for local-first development rather than optimized for very high throughput.
