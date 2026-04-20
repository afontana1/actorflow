# Workflow API

## Core workflow types

### `PipelineStep`, `PipelineBuilder`, `PipelineWorkflow`, `PipelineRunResult`
These provide a linear actor-backed workflow model.

### `OrchestratedStep`, `OrchestratedWorkflowBuilder`, `OrchestratedWorkflow`, `WorkflowExecutionResult`
These provide ordered execution over a mutable state dictionary with optional compensation.

`WorkflowExecutionResult` now includes `resumed_from_checkpoint`.

### `SagaBuilder`, `SagaWorkflow`, `SagaExecutionResult`
Saga workflows add compensation-oriented orchestration for long-running business processes.

`SagaExecutionResult` now includes `resumed_from_checkpoint`.

### `GraphStep`, `GraphEdge`, `GraphWorkflowBuilder`, `GraphWorkflow`, `GraphWorkflowResult`
Graph workflows model DAG-like execution with conditional edges and join policies.

Builder helpers include:
- `add_edge(...)`
- `add_fan_out(...)`
- `add_branch(...)`

Join policies include:
- `AllOfJoin`
- `AnyOfJoin`
- `CountJoin`

`GraphWorkflowResult` now includes `resumed_from_checkpoint`.

### `ChoreographyStep`, `ChoreographyOutcome`, `ChoreographyBuilder`, `ChoreographyWorkflow`, `ChoreographyResult`
These provide event-driven choreography over the actor system's pub/sub substrate.

## Step policies

### `RetryPolicy`
Configures per-step retry count, delay, and retryable exception types.

### `timeout_seconds`
Available on orchestrated, saga, and graph steps. Exceeding a timeout raises `StepTimeoutError`.

### `StepExecutionError`
Raised when a workflow step fails after retries are exhausted.

## Checkpointing and resume

### `InMemoryCheckpointStore`
Stores workflow checkpoints in memory. Builders for orchestrated, saga, graph, and choreography workflows can all be supplied a checkpoint store.

### `WorkflowCheckpoint`
Represents a saved workflow state snapshot after a completed step.

### `resume=True`
Implemented for orchestrated, saga, and graph workflows. The runtime restores the latest checkpoint state and continues from the first incomplete step.

## Design notes

The workflow API is deliberately layered:
- pipeline is message-oriented
- orchestrated/saga are state-oriented
- graph is topology-oriented
- choreography is event-oriented

That separation keeps each model cohesive while still sharing a common actor runtime foundation.
