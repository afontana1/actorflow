from pathlib import Path
root = Path('.')
files = {}

def add(path: str, content: str) -> None:
    files[path] = content

add('pyproject.toml', '''[build-system]
requires = ["hatchling>=1.24"]
build-backend = "hatchling.build"

[project]
name = "actorflow"
version = "0.1.0"
description = "Actor-oriented workflow engine for Python"
readme = "README.md"
license = {text = "MIT"}
authors = [{name = "OpenAI"}]
requires-python = ">=3.12"
dependencies = []
keywords = ["actors", "workflow", "concurrency", "asyncio", "state-machine"]
classifiers = [
  "Development Status :: 3 - Alpha",
  "Intended Audience :: Developers",
  "License :: OSI Approved :: MIT License",
  "Programming Language :: Python :: 3",
  "Programming Language :: Python :: 3.12",
  "Typing :: Typed",
]

[project.optional-dependencies]
dev = [
  "pytest>=8.0",
  "pytest-asyncio>=0.23",
  "ruff>=0.5",
  "mypy>=1.10",
  "mkdocs>=1.6",
  "mkdocs-material>=9.5",
]
redis = ["redis>=5.0"]
kafka = ["aiokafka>=0.10"]
msgpack = ["msgpack>=1.0"]
observability = [
  "structlog>=24.1",
  "prometheus-client>=0.20",
  "opentelemetry-api>=1.25",
]

[tool.hatch.build.targets.wheel]
packages = ["src/actorflow"]

[tool.ruff]
line-length = 100
target-version = "py312"

[tool.ruff.lint]
select = ["E", "F", "I", "UP", "B", "SIM"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]

[tool.mypy]
python_version = "3.12"
strict = true
warn_unused_configs = true
mypy_path = "src"
''')
add('README.md', '''# actorflow

`actorflow` is a Python package scaffold for an actor-oriented workflow engine.

## What it is

The project is designed around the **actor model**:
- actors are isolated computational units
- actors communicate by message passing
- each actor owns its own state
- a runtime dispatches work and enforces execution semantics
- policies such as routing, scheduling, supervision, and persistence are pluggable

## What this scaffold includes

- a full `src/` package layout
- documentation covering the package blueprint, concepts, execution model, and patterns
- a **Phase 1** implementation slice
- examples and tests for the Phase 1 core

## Phase 1 scope

Phase 1 provides:
- `MessageEnvelope`
- `ActorRef`
- `Actor` protocol
- `ActorContext`
- `ActorCell`
- in-memory registry
- FIFO mailbox
- fair scheduler
- dispatcher
- local `ActorSystem`
- direct send
- pub/sub observer index
- supervision strategy hooks
- finite-state-machine helper
''')
add('LICENSE', 'MIT License\n')
add('.gitignore', '__pycache__/\n*.py[cod]\n*.egg-info/\n.venv/\n.pytest_cache/\n.mypy_cache/\n.ruff_cache/\ndist/\nbuild/\nsite/\n')
add('.editorconfig', 'root = true\n\n[*]\ncharset = utf-8\nend_of_line = lf\ninsert_final_newline = true\nindent_style = space\nindent_size = 4\ntrim_trailing_whitespace = true\n')
add('.python-version', '3.12\n')
add('Makefile', 'PYTHON ?= python3\n\ninstall:\n\t$(PYTHON) -m pip install -e .[dev]\n\nformat:\n\truff format .\n\nlint:\n\truff check .\n\tmypy src\n\ntest:\n\tPYTHONPATH=src pytest -q\n\ndocs:\n\tmkdocs serve\n')
add('mkdocs.yml', 'site_name: actorflow\nsite_description: Actor-oriented workflow engine for Python\nnav:\n  - Home: index.md\n  - Architecture: architecture.md\n  - Runtime: runtime.md\n  - Workflows: workflows.md\n  - Supervision: supervision.md\n  - State Machines: state-machines.md\n  - Observability: observability.md\n  - API:\n      - Core: api/core.md\n      - Runtime: api/runtime.md\n      - Routing: api/routing.md\n      - Workflow: api/workflow.md\n\ntheme:\n  name: material\n')
add('docs/index.md', '''# actorflow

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
''')
add('docs/architecture.md', '''# Architecture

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
- single responsibility for actors, mailboxes, runtime, routing, supervision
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
- priority mailbox: `heapq`
- actor registry: `dict`
- pub/sub observer index: `defaultdict(... OrderedDict(...))`
- scheduling queues: `deque` or `heapq` depending on policy
- FSM transitions: nested `dict`
- supervision tree: parent/child adjacency maps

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
''')
add('docs/runtime.md', '''# Runtime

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
4. The dispatcher pops one message from the mailbox.
5. The actor handler executes.
6. Outbound messages are sent or published.
7. Failures are routed through supervision.

## Phase 1 modules

### `runtime/cell.py`
Internal runtime container for actor, mailbox, context, and state.

### `runtime/registry.py`
In-memory registry for actor cells.

### `runtime/scheduler.py`
Fair scheduler backed by a deque.

### `runtime/dispatcher.py`
One-message-at-a-time dispatch logic.

### `runtime/system.py`
Facade for spawning actors, sending messages, publishing events, and running the engine.
''')
add('docs/workflows.md', '''# Workflows

## Supported workflow styles

The full package is designed to support:
- direct actor-to-actor collaboration
- pipelines
- publish/subscribe flows
- orchestrated workflows
- choreographed workflows
- finite-state workflows
- saga-style compensation patterns
- DAG workflows

## Phase 1 workflow focus

Phase 1 does not implement the full workflow layer yet. It prepares the runtime and state primitives needed for:
- simple pipelines
- pub/sub flows
- finite-state actors
''')
add('docs/supervision.md', '''# Supervision

## Purpose

Supervision isolates failures and defines how actors recover.

Typical actions:
- resume
- restart
- stop
- escalate

## Phase 1 design

Phase 1 includes:
- supervision decision type
- failure context container
- supervisor strategy protocol
- a simple one-for-one strategy
''')
add('docs/state-machines.md', '''# State Machines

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
''')
add('docs/observability.md', '''# Observability

Observability is a cross-cutting concern.

The project should support:
- structured logs
- metrics
- tracing
- runtime event hooks
- correlation IDs and causation IDs

Phase 1 keeps observability as placeholder modules so instrumentation can be added without changing the runtime architecture.
''')
add('docs/api/core.md', '# Core API\n\nDescribes `MessageEnvelope`, `ActorRef`, `Actor`, and `ActorContext`.\n')
add('docs/api/runtime.md', '# Runtime API\n\nDescribes `ActorSystem`, `FairScheduler`, `InMemoryRegistry`, and `Dispatcher`.\n')
add('docs/api/routing.md', '# Routing API\n\nDescribes direct send and topic pub/sub for Phase 1.\n')
add('docs/api/workflow.md', '# Workflow API\n\nWorkflow modules are scaffolded now and will expand beyond Phase 1.\n')

# Examples
add('examples/hello_actor.py', '''import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem


class PrinterActor(BaseActor):
    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        print(f"received from={msg.sender} payload={msg.payload}")


async def main() -> None:
    system = ActorSystem()
    actor = await system.spawn(PrinterActor(), name="printer")
    await system.send(actor, MessageEnvelope.make("hello"))
    await asyncio.sleep(0)


if __name__ == "__main__":
    asyncio.run(main())
''')
for p in ['pipeline_workflow.py','pubsub_workflow.py','fsm_order_workflow.py','supervision_demo.py']:
    add(f'examples/{p}', '"""Phase 1 placeholder example."""\n')
for p, c in [('scripts/lint.sh','#!/usr/bin/env bash\nruff check .\nmypy src\n'), ('scripts/test.sh','#!/usr/bin/env bash\nPYTHONPATH=src pytest -q\n'), ('scripts/format.sh','#!/usr/bin/env bash\nruff format .\n')]:
    add(p,c)

# package init and core
add('src/actorflow/__init__.py', '''"""Public package API for actorflow."""

from actorflow.core.actor import Actor, BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.runtime.system import ActorSystem
from actorflow.runtime.scheduler import FairScheduler, Scheduler
from actorflow.routing.base import Router
from actorflow.supervision.strategy import SupervisorStrategy

__all__ = [
    "Actor",
    "ActorRef",
    "ActorSystem",
    "BaseActor",
    "FairScheduler",
    "MessageEnvelope",
    "Router",
    "Scheduler",
    "SupervisorStrategy",
]
''')
add('src/actorflow/py.typed', '')
add('src/actorflow/version.py', '__version__ = "0.1.0"\n')
add('src/actorflow/exceptions.py', '''class ActorflowError(Exception):
    """Base exception for the package."""


class ActorNotFoundError(ActorflowError):
    """Raised when an actor reference is unknown to the registry."""


class MailboxEmptyError(ActorflowError):
    """Raised when a mailbox pop is attempted on an empty mailbox."""


class InvalidTransitionError(ActorflowError):
    """Raised when an FSM transition is invalid."""
''')
add('src/actorflow/typing.py', 'from typing import Any, TypeVar\n\nPayloadT = TypeVar("PayloadT")\nHeadersT = dict[str, Any]\n')
add('src/actorflow/core/__init__.py', '"""Core actor abstractions."""\n')
add('src/actorflow/core/message.py', '''from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Generic, Mapping, TypeVar

PayloadT = TypeVar("PayloadT")


@dataclass(frozen=True, slots=True)
class MessageEnvelope(Generic[PayloadT]):
    message_id: str
    message_type: str
    payload: PayloadT
    sender: str | None = None
    recipient: str | None = None
    correlation_id: str | None = None
    causation_id: str | None = None
    reply_to: str | None = None
    priority: int = 0
    timestamp_ns: int = field(default_factory=time.time_ns)
    headers: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def make(cls, payload: PayloadT, **kwargs: Any) -> "MessageEnvelope[PayloadT]":
        return cls(
            message_id=str(uuid.uuid4()),
            message_type=kwargs.pop("message_type", None) or type(payload).__name__,
            payload=payload,
            sender=kwargs.pop("sender", None),
            recipient=kwargs.pop("recipient", None),
            correlation_id=kwargs.pop("correlation_id", None),
            causation_id=kwargs.pop("causation_id", None),
            reply_to=kwargs.pop("reply_to", None),
            priority=kwargs.pop("priority", 0),
            headers=kwargs.pop("headers", {}) or {},
        )
''')
add('src/actorflow/core/ref.py', '''from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ActorRef:
    actor_id: str

    def __str__(self) -> str:
        return self.actor_id
''')
add('src/actorflow/core/context.py', '''from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef

if TYPE_CHECKING:
    from actorflow.runtime.system import ActorSystem


@dataclass(slots=True)
class ActorContext:
    system: "ActorSystem"
    self_ref: ActorRef

    async def send(self, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        await self.system.send(to, msg)

    async def publish(self, topic: str, msg: MessageEnvelope[Any]) -> None:
        await self.system.publish(topic, msg)

    @property
    def actor_id(self) -> str:
        return self.self_ref.actor_id
''')
add('src/actorflow/core/actor.py', '''from __future__ import annotations

from typing import Any, Protocol

from actorflow.core.message import MessageEnvelope


class Actor(Protocol):
    async def on_receive(self, ctx: "ActorContext", msg: MessageEnvelope[Any]) -> None: ...


class BaseActor:
    async def on_start(self, ctx: "ActorContext") -> None:
        return None

    async def on_stop(self, ctx: "ActorContext") -> None:
        return None

    async def on_receive(self, ctx: "ActorContext", msg: MessageEnvelope[Any]) -> None:
        raise NotImplementedError


from actorflow.core.context import ActorContext
''')
for p in ['behavior.py','lifecycle.py','protocol.py']:
    add(f'src/actorflow/core/{p}', '"""Placeholder module."""\n')

# runtime and phase1
add('src/actorflow/runtime/__init__.py', '"""Runtime execution components."""\n')
add('src/actorflow/runtime/cell.py', '''from dataclasses import dataclass, field
from typing import Any

from actorflow.core.actor import Actor
from actorflow.core.context import ActorContext
from actorflow.core.ref import ActorRef
from actorflow.mailbox.base import Mailbox


@dataclass(slots=True)
class ActorCell:
    ref: ActorRef
    actor: Actor
    context: ActorContext
    mailbox: Mailbox[Any]
    processing: bool = False
    topics: set[str] = field(default_factory=set)
''')
add('src/actorflow/runtime/registry.py', '''from actorflow.core.ref import ActorRef
from actorflow.exceptions import ActorNotFoundError
from actorflow.runtime.cell import ActorCell


class InMemoryRegistry:
    def __init__(self) -> None:
        self._cells: dict[str, ActorCell] = {}

    def add(self, cell: ActorCell) -> None:
        self._cells[cell.ref.actor_id] = cell

    def get(self, ref: ActorRef) -> ActorCell:
        try:
            return self._cells[ref.actor_id]
        except KeyError as exc:
            raise ActorNotFoundError(ref.actor_id) from exc

    def remove(self, ref: ActorRef) -> None:
        self._cells.pop(ref.actor_id, None)

    def contains(self, ref: ActorRef) -> bool:
        return ref.actor_id in self._cells
''')
add('src/actorflow/runtime/scheduler.py', '''from collections import deque
from typing import Protocol

from actorflow.core.ref import ActorRef


class Scheduler(Protocol):
    def mark_runnable(self, ref: ActorRef) -> None: ...
    async def next_runnable(self) -> ActorRef | None: ...


class FairScheduler:
    def __init__(self) -> None:
        self._ready: deque[ActorRef] = deque()

    def mark_runnable(self, ref: ActorRef) -> None:
        self._ready.append(ref)

    async def next_runnable(self) -> ActorRef | None:
        if not self._ready:
            return None
        return self._ready.popleft()
''')
add('src/actorflow/runtime/dispatcher.py', '''from actorflow.runtime.cell import ActorCell


class Dispatcher:
    async def dispatch_once(self, cell: ActorCell) -> bool:
        if cell.processing or cell.mailbox.is_empty():
            return False
        cell.processing = True
        try:
            envelope = cell.mailbox.pop()
            await cell.actor.on_receive(cell.context, envelope)
        finally:
            cell.processing = False
        return not cell.mailbox.is_empty()
''')
add('src/actorflow/runtime/system.py', '''from __future__ import annotations

import asyncio
import uuid
from typing import Any

from actorflow.core.actor import Actor
from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.mailbox.fifo import FifoMailbox
from actorflow.patterns.observer import ObserverRegistry
from actorflow.runtime.cell import ActorCell
from actorflow.runtime.dispatcher import Dispatcher
from actorflow.runtime.registry import InMemoryRegistry
from actorflow.runtime.scheduler import FairScheduler, Scheduler
from actorflow.supervision.strategy import OneForOneSupervisorStrategy, SupervisorStrategy


class ActorSystem:
    def __init__(self, *, scheduler: Scheduler | None = None, supervisor: SupervisorStrategy | None = None) -> None:
        self._registry = InMemoryRegistry()
        self._scheduler = scheduler or FairScheduler()
        self._dispatcher = Dispatcher()
        self._topics = ObserverRegistry()
        self._supervisor = supervisor or OneForOneSupervisorStrategy()
        self._draining = False

    async def spawn(self, actor: Actor, *, name: str | None = None) -> ActorRef:
        ref = ActorRef(name or str(uuid.uuid4()))
        ctx = ActorContext(system=self, self_ref=ref)
        cell = ActorCell(ref=ref, actor=actor, context=ctx, mailbox=FifoMailbox())
        self._registry.add(cell)
        if hasattr(actor, "on_start"):
            await actor.on_start(ctx)
        return ref

    async def send(self, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        cell = self._registry.get(to)
        cell.mailbox.push(MessageEnvelope(
            message_id=msg.message_id,
            message_type=msg.message_type,
            payload=msg.payload,
            sender=msg.sender,
            recipient=to.actor_id,
            correlation_id=msg.correlation_id,
            causation_id=msg.causation_id,
            reply_to=msg.reply_to,
            priority=msg.priority,
            timestamp_ns=msg.timestamp_ns,
            headers=msg.headers,
        ))
        self._scheduler.mark_runnable(to)
        await self.drain()

    async def subscribe(self, topic: str, ref: ActorRef) -> None:
        self._topics.subscribe(topic, ref)
        self._registry.get(ref).topics.add(topic)

    async def publish(self, topic: str, msg: MessageEnvelope[Any]) -> None:
        for ref in self._topics.subscribers(topic):
            await self.send(ref, msg)

    async def drain(self) -> None:
        if self._draining:
            return
        self._draining = True
        try:
            while True:
                ref = await self._scheduler.next_runnable()
                if ref is None:
                    break
                cell = self._registry.get(ref)
                try:
                    has_more = await self._dispatcher.dispatch_once(cell)
                except Exception as exc:
                    decision = await self._supervisor.handle_failure(cell, exc)
                    if decision == "stop":
                        self._registry.remove(ref)
                        continue
                    if decision == "restart":
                        continue
                    if decision == "resume":
                        continue
                    raise
                if has_more:
                    self._scheduler.mark_runnable(ref)
                await asyncio.sleep(0)
        finally:
            self._draining = False
''')
for p in ['engine.py','execution.py','clock.py']:
    add(f'src/actorflow/runtime/{p}', '"""Placeholder module."""\n')

# mailbox and patterns
add('src/actorflow/mailbox/__init__.py', '"""Mailbox implementations."""\n')
add('src/actorflow/mailbox/base.py', '''from typing import Generic, Protocol, TypeVar

T = TypeVar("T")


class Mailbox(Protocol, Generic[T]):
    def push(self, msg: T) -> None: ...
    def pop(self) -> T: ...
    def is_empty(self) -> bool: ...
    def size(self) -> int: ...
''')
add('src/actorflow/mailbox/fifo.py', '''from collections import deque
from typing import Deque, Generic, TypeVar

from actorflow.exceptions import MailboxEmptyError

T = TypeVar("T")


class FifoMailbox(Generic[T]):
    def __init__(self) -> None:
        self._items: Deque[T] = deque()

    def push(self, msg: T) -> None:
        self._items.append(msg)

    def pop(self) -> T:
        if not self._items:
            raise MailboxEmptyError("mailbox is empty")
        return self._items.popleft()

    def is_empty(self) -> bool:
        return not self._items

    def size(self) -> int:
        return len(self._items)
''')
for p in ['priority.py','bounded.py','batching.py','durable.py']:
    add(f'src/actorflow/mailbox/{p}', '"""Placeholder module."""\n')
add('src/actorflow/patterns/__init__.py', '"""Reusable software patterns for the package."""\n')
add('src/actorflow/patterns/observer.py', '''from collections import OrderedDict, defaultdict
from typing import DefaultDict, Iterable

from actorflow.core.ref import ActorRef


class ObserverRegistry:
    def __init__(self) -> None:
        self._topics: DefaultDict[str, OrderedDict[str, ActorRef]] = defaultdict(OrderedDict)

    def subscribe(self, topic: str, ref: ActorRef) -> None:
        self._topics[topic][ref.actor_id] = ref

    def unsubscribe(self, topic: str, ref: ActorRef) -> None:
        self._topics[topic].pop(ref.actor_id, None)

    def subscribers(self, topic: str) -> Iterable[ActorRef]:
        return tuple(self._topics[topic].values())
''')
for p in ['middleware.py','retry.py','circuit_breaker.py','idempotency.py','bulkhead.py']:
    add(f'src/actorflow/patterns/{p}', '"""Placeholder module."""\n')

# routing supervision state etc
for base_dir, names in {
    'routing':['__init__.py','base.py','direct.py','broadcast.py','pubsub.py','content_based.py','consistent_hash.py','workflow_router.py'],
    'supervision':['__init__.py','base.py','strategy.py','decisions.py','tree.py','restart.py','backoff.py','deadletter.py'],
    'state':['__init__.py','base.py','memory.py','snapshot.py','eventsourced.py','fsm.py','checkpoint.py'],
    'workflow':['__init__.py','graph.py','step.py','pipeline.py','orchestrator.py','choreography.py','saga.py','join.py'],
    'transport':['__init__.py','base.py','local.py','multiprocessing.py','http.py','redis.py','kafka.py'],
    'serialization':['__init__.py','base.py','json.py','msgpack.py','registry.py','schema.py'],
    'observability':['__init__.py','logging.py','metrics.py','tracing.py','events.py'],
    'config':['__init__.py','models.py','loader.py'],
    'testing':['__init__.py','harness.py','probe.py','fake_clock.py','fake_transport.py','deterministic_runtime.py'],
}.items():
    for name in names:
        if name == '__init__.py':
            add(f'src/actorflow/{base_dir}/{name}', f'"""{base_dir.title()} package."""\n')
        elif base_dir == 'routing' and name == 'base.py':
            add(f'src/actorflow/{base_dir}/{name}', 'from typing import Any, Protocol\n\nfrom actorflow.core.message import MessageEnvelope\n\n\nclass Router(Protocol):\n    async def route(self, envelope: MessageEnvelope[Any]) -> None: ...\n')
        elif base_dir == 'supervision' and name == 'base.py':
            add(f'src/actorflow/{base_dir}/{name}', 'from dataclasses import dataclass\n\nfrom actorflow.runtime.cell import ActorCell\n\n\n@dataclass(slots=True)\nclass FailureContext:\n    cell: ActorCell\n    error: Exception\n')
        elif base_dir == 'supervision' and name == 'strategy.py':
            add(f'src/actorflow/{base_dir}/{name}', 'from typing import Literal, Protocol\n\nfrom actorflow.runtime.cell import ActorCell\n\nSupervisionDecision = Literal["resume", "restart", "stop", "escalate"]\n\n\nclass SupervisorStrategy(Protocol):\n    async def handle_failure(self, cell: ActorCell, error: Exception) -> SupervisionDecision: ...\n\n\nclass OneForOneSupervisorStrategy:\n    def __init__(self, *, default: SupervisionDecision = "stop") -> None:\n        self._default = default\n\n    async def handle_failure(self, cell: ActorCell, error: Exception) -> SupervisionDecision:\n        return self._default\n')
        elif base_dir == 'state' and name == 'fsm.py':
            add(f'src/actorflow/{base_dir}/{name}', 'from dataclasses import dataclass\nfrom typing import Any, Awaitable, Callable\n\nfrom actorflow.exceptions import InvalidTransitionError\n\nGuard = Callable[[Any], bool]\nAction = Callable[[Any], Awaitable[None]]\n\n\n@dataclass(slots=True)\nclass Transition:\n    target: str\n    action: Action | None = None\n    guard: Guard | None = None\n\n\nclass FiniteStateMachine:\n    def __init__(self, initial_state: str) -> None:\n        self.state = initial_state\n        self._transitions: dict[str, dict[str, Transition]] = {}\n\n    def add_transition(self, state: str, event: str, transition: Transition) -> None:\n        self._transitions.setdefault(state, {})[event] = transition\n\n    async def apply(self, event: str, payload: Any = None) -> str:\n        state_transitions = self._transitions.get(self.state, {})\n        transition = state_transitions.get(event)\n        if transition is None:\n            raise InvalidTransitionError(f"no transition from {self.state!r} on {event!r}")\n        if transition.guard is not None and not transition.guard(payload):\n            raise InvalidTransitionError(f"guard failed from {self.state!r} on {event!r}")\n        if transition.action is not None:\n            await transition.action(payload)\n        self.state = transition.target\n        return self.state\n')
        else:
            add(f'src/actorflow/{base_dir}/{name}', '"""Placeholder module."""\n')

# tests
add('tests/unit/test_message.py', 'from actorflow.core.message import MessageEnvelope\n\n\ndef test_message_envelope_make_sets_defaults() -> None:\n    msg = MessageEnvelope.make("hello")\n    assert msg.payload == "hello"\n    assert msg.message_type == "str"\n    assert msg.message_id\n')
add('tests/unit/test_fifo_mailbox.py', 'from actorflow.mailbox.fifo import FifoMailbox\n\n\ndef test_fifo_mailbox_preserves_order() -> None:\n    mailbox = FifoMailbox[int]()\n    mailbox.push(1)\n    mailbox.push(2)\n    assert mailbox.pop() == 1\n    assert mailbox.pop() == 2\n')
add('tests/unit/test_registry.py', 'from actorflow.core.actor import BaseActor\nfrom actorflow.core.context import ActorContext\nfrom actorflow.core.ref import ActorRef\nfrom actorflow.mailbox.fifo import FifoMailbox\nfrom actorflow.runtime.cell import ActorCell\nfrom actorflow.runtime.registry import InMemoryRegistry\n\n\nclass NoopActor(BaseActor):\n    async def on_receive(self, ctx, msg):\n        return None\n\n\ndef test_registry_add_and_get() -> None:\n    registry = InMemoryRegistry()\n    ref = ActorRef("a1")\n    cell = ActorCell(ref=ref, actor=NoopActor(), context=ActorContext(system=None, self_ref=ref), mailbox=FifoMailbox())  # type: ignore[arg-type]\n    registry.add(cell)\n    assert registry.get(ref) is cell\n')
add('tests/unit/test_direct_router.py', 'import asyncio\n\nfrom actorflow.core.actor import BaseActor\nfrom actorflow.core.message import MessageEnvelope\nfrom actorflow.runtime.system import ActorSystem\n\n\nclass Collector(BaseActor):\n    def __init__(self) -> None:\n        self.items: list[object] = []\n\n    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:\n        self.items.append(msg.payload)\n\n\ndef test_actor_system_send_routes_to_actor() -> None:\n    async def run() -> None:\n        system = ActorSystem()\n        actor = Collector()\n        ref = await system.spawn(actor, name="collector")\n        await system.send(ref, MessageEnvelope.make("x"))\n        assert actor.items == ["x"]\n\n    asyncio.run(run())\n')
add('tests/unit/test_pubsub_router.py', 'import asyncio\n\nfrom actorflow.core.actor import BaseActor\nfrom actorflow.core.message import MessageEnvelope\nfrom actorflow.runtime.system import ActorSystem\n\n\nclass Collector(BaseActor):\n    def __init__(self) -> None:\n        self.items: list[object] = []\n\n    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:\n        self.items.append(msg.payload)\n\n\ndef test_publish_delivers_to_subscribers() -> None:\n    async def run() -> None:\n        system = ActorSystem()\n        actor = Collector()\n        ref = await system.spawn(actor, name="subscriber")\n        await system.subscribe("topic", ref)\n        await system.publish("topic", MessageEnvelope.make("event"))\n        assert actor.items == ["event"]\n\n    asyncio.run(run())\n')
add('tests/unit/test_supervision.py', 'import asyncio\n\nfrom actorflow.core.actor import BaseActor\nfrom actorflow.core.message import MessageEnvelope\nfrom actorflow.runtime.system import ActorSystem\nfrom actorflow.supervision.strategy import OneForOneSupervisorStrategy\n\n\nclass FailingActor(BaseActor):\n    async def on_receive(self, ctx, msg):\n        raise RuntimeError("boom")\n\n\ndef test_supervisor_can_stop_failing_actor() -> None:\n    async def run() -> None:\n        system = ActorSystem(supervisor=OneForOneSupervisorStrategy(default="stop"))\n        ref = await system.spawn(FailingActor(), name="bad")\n        await system.send(ref, MessageEnvelope.make("x"))\n        assert not system._registry.contains(ref)\n\n    asyncio.run(run())\n')
add('tests/unit/test_fsm.py', 'import asyncio\n\nfrom actorflow.state.fsm import FiniteStateMachine, Transition\n\n\ndef test_fsm_transitions() -> None:\n    async def run() -> None:\n        fsm = FiniteStateMachine("idle")\n        fsm.add_transition("idle", "start", Transition(target="running"))\n        state = await fsm.apply("start")\n        assert state == "running"\n        assert fsm.state == "running"\n\n    asyncio.run(run())\n')
add('tests/integration/test_actor_system.py', 'import asyncio\n\nfrom actorflow.core.actor import BaseActor\nfrom actorflow.core.message import MessageEnvelope\nfrom actorflow.runtime.system import ActorSystem\n\n\nclass PingActor(BaseActor):\n    def __init__(self) -> None:\n        self.received: list[str] = []\n\n    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:\n        self.received.append(str(msg.payload))\n\n\ndef test_actor_system_basic_flow() -> None:\n    async def run() -> None:\n        system = ActorSystem()\n        actor = PingActor()\n        ref = await system.spawn(actor)\n        await system.send(ref, MessageEnvelope.make("ping"))\n        assert actor.received == ["ping"]\n\n    asyncio.run(run())\n')
for p in ['tests/integration/test_pipeline_workflow.py','tests/integration/test_pubsub_workflow.py','tests/integration/test_supervision_restart.py','tests/contract/test_router_contract.py']:
    add(p, 'def test_placeholder() -> None:\n    assert True\n')
add('tests/contract/test_scheduler_contract.py', 'import asyncio\n\nfrom actorflow.core.ref import ActorRef\nfrom actorflow.runtime.scheduler import FairScheduler\n\n\ndef test_scheduler_contract_returns_enqueued_item() -> None:\n    async def run() -> None:\n        scheduler = FairScheduler()\n        ref = ActorRef("a")\n        scheduler.mark_runnable(ref)\n        assert await scheduler.next_runnable() == ref\n\n    asyncio.run(run())\n')
add('tests/contract/test_mailbox_contract.py', 'from actorflow.mailbox.fifo import FifoMailbox\n\n\ndef test_mailbox_contract() -> None:\n    mailbox = FifoMailbox[int]()\n    mailbox.push(1)\n    assert mailbox.size() == 1\n    assert mailbox.pop() == 1\n    assert mailbox.is_empty()\n')

for path, content in files.items():
    p = root / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)

for script in [root/'scripts/lint.sh', root/'scripts/test.sh', root/'scripts/format.sh']:
    script.chmod(0o755)
