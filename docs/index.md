# actorflow

## Overview

`actorflow` is an actor-oriented workflow package scaffold for Python.

The goals are:
- support multiple actor architectures
- support multiple data-flow patterns
- provide a small runtime core with pluggable policies
- preserve actor isolation and message-driven execution
- support supervision, state machines, and workflow composition

## Fundamental concepts

### Actor
An actor is an isolated active unit that receives messages, updates private state, and sends messages.

### Message passing
Actors communicate by asynchronous message passing rather than shared mutable memory.

### Mailbox
Each actor has a mailbox that buffers incoming messages.

### Dispatcher
The dispatcher invokes actor handlers from mailbox contents.

### Scheduler
The scheduler selects which runnable actor gets execution time.

### Router
The router decides where messages should go.

### Supervisor
The supervisor applies failure and recovery policy.

### State machine
Actors can use explicit state transitions to implement workflows and protocols.

## Package blueprint summary

The package is split into:
- `core/` for fundamental abstractions
- `runtime/` for execution and coordination
- `mailbox/` for queueing policies
- `routing/` for delivery policies
- `supervision/` for recovery policies
- `state/` for actor state and FSM helpers
- `workflow/` for orchestration and graphs
- `patterns/` for reusable patterns like observer and middleware
- `transport/` for local and remote delivery
- `observability/` for metrics, logs, traces
- `testing/` for deterministic and fake runtime tools

## Phase 1

Phase 1 focuses on a local in-memory runtime with:
- FIFO mailbox
- fair scheduling
- direct message send
- observer-backed pub/sub
- simple supervision contract
- state-machine support


## State and durability

The project now includes concrete persistence helpers for snapshots, event streams, workflow checkpoints, and a simple durable mailbox. These are local-first building blocks that make workflow resume and recovery survive process restarts.


## Additional guides

- [Distributed runtime](distributed-runtime.md)
- [Production hardening](production-hardening.md)
