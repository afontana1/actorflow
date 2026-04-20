# Supervision

## Purpose

Supervision isolates failures and defines how actors recover when message handling raises an exception.

The supported actions are:
- `resume`: ignore the failure and keep the actor instance alive
- `restart`: recreate the actor instance and call `on_start` again
- `stop`: stop the actor and route the failed message to dead letters
- `escalate`: ask the parent actor's supervision context to decide, or stop if there is no parent

## Implemented now

The current runtime includes:
- `FailureContext` carrying the actor cell, original error, failed envelope, and restart count
- `SupervisionDecision` with an action plus optional delay and reason
- `OneForOneSupervisorStrategy`
- `ExponentialBackoff`
- `RestartManager`
- `DeadLetterQueue`
- `SupervisionTree`

## Restart semantics

A restart currently means:
1. call the old actor's `on_stop` if present
2. create a fresh actor instance from the actor factory
3. increment the cell restart counter
4. call the new actor's `on_start` if present
5. keep the mailbox so queued messages can continue to run

That behavior is intentionally simple and local-first. It gives deterministic restart semantics without yet introducing snapshot recovery or replay.

## Actor factories

Restarts require an actor factory.

`ActorSystem.spawn()` now accepts an optional `actor_factory`. If omitted, the system tries to infer one by checking whether the actor type can be constructed with no required arguments. If that is not possible, restart falls back to reusing the same instance, which is safe for `stop` and `resume` but not ideal for true restart behavior.

For restartable actors, pass an explicit factory.

## Dead letters

The runtime now records:
- sends to unknown actors
- failed messages when supervision chooses `stop`
- failures that escalate without a parent

This gives an auditable failure trail instead of silently dropping messages.

## Supervision tree

The system stores parent/child relationships so future work can support subtree restarts, actor hierarchies, and richer escalation policies.

Current tree operations:
- add child with optional parent at spawn time
- inspect parent and children
- remove relationships on stop

## What is still missing

The supervision subsystem still needs:
- subtree restart semantics
- restart intensity windows instead of simple counters
- timer-heap based delayed restarts instead of direct sleep in the system loop
- supervisor actor callbacks
- recovery from snapshots/event streams on restart
- richer exception classification policies
- dead-letter subscriptions and monitoring events
