# Workflows

## Supported workflow styles

`actorflow` is intended to support multiple workflow styles on the same runtime foundation:
- direct actor-to-actor collaboration
- pipelines
- publish/subscribe flows
- orchestrated workflows
- choreographed workflows
- finite-state workflows
- saga-style compensation patterns
- DAG/graph workflows

## Implemented now

### Pipeline workflows

A pipeline workflow is a linear sequence of transformation steps. Each step is represented as a `PipelineStep` and is deployed as a stage actor. Messages flow from one stage actor to the next until a terminal sink captures the result.

Core types:
- `PipelineStep`
- `PipelineBuilder`
- `PipelineWorkflow`
- `PipelineRunResult`

### Orchestrated workflows

An orchestrated workflow applies ordered steps over a shared execution-state dictionary.

Core types:
- `OrchestratedStep`
- `OrchestratedWorkflowBuilder`
- `OrchestratedWorkflow`
- `WorkflowExecutionResult`

Each step returns a partial state update that is merged into workflow state. Compensations are executed in reverse order when a later step fails.

### Saga workflows

Saga workflows build on orchestrated steps but emphasize long-running business transactions with explicit compensation logic. Completed steps can be compensated in reverse order when a later step fails.

Core types:
- `SagaBuilder`
- `SagaWorkflow`
- `SagaExecutionResult`

### Graph workflows

Graph workflows model a workflow as named steps and conditional edges. They support fan-out, branching, and join policies.

Core types:
- `GraphStep`
- `GraphEdge`
- `GraphWorkflowBuilder`
- `GraphWorkflow`
- `GraphWorkflowResult`
- `AllOfJoin`
- `AnyOfJoin`
- `CountJoin`

Builder helpers now include:
- `add_edge(...)`
- `add_fan_out(source, targets)`
- `add_branch(source, when_true, when_false, predicate=...)`

### Choreography workflows

Choreography workflows deploy actors that subscribe to topics and react to domain events. A choreography step returns a `ChoreographyOutcome`, which can update shared workflow state, publish follow-up events, and mark the workflow as terminal.

Core types:
- `ChoreographyStep`
- `ChoreographyOutcome`
- `ChoreographyBuilder`
- `ChoreographyWorkflow`
- `ChoreographyResult`

## Step policies: retries and timeouts

The workflow layer now supports two important execution policies per step:
- `RetryPolicy(max_retries, delay_seconds, retry_on)`
- `timeout_seconds`

These apply to orchestrated, saga, and graph workflows. When a step exceeds its timeout, the workflow raises `StepTimeoutError`. When a step fails after retries are exhausted, the workflow raises `StepExecutionError`.

## Checkpointing and resume

The workflow layer can write checkpoints after successful steps using `InMemoryCheckpointStore`.

Checkpoint records contain:
- workflow name
- step name
- state snapshot
- completed step names

Resume support is now implemented for:
- orchestrated workflows
- saga workflows
- graph workflows

On resume, the workflow restores the latest checkpoint state and skips already completed steps.

## Design notes

The current workflow layer is intentionally split across multiple models because each validates a different capability of the runtime:
- pipeline validates actor-to-actor message flow
- orchestrator validates ordered stateful coordination
- saga validates compensation behavior
- graph validates branching and joins
- choreography validates topic-based collaboration

## What is still left in the workflow subsystem

Not implemented yet:
- workflow-level cancellation propagation
- durable checkpoint resume across process restarts
- reusable fan-in/fan-out helper actors and aggregators
- durable execution history and auditing stores
- richer workflow observability and tracing
- parallel graph execution across worker pools
