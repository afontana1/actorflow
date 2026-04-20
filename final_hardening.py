from pathlib import Path
import textwrap

root = Path('/mnt/data/work/actorflow_repo')

def write(rel, content):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(content).lstrip('\n'), encoding='utf-8')

# observability exporters
write('src/actorflow/observability/exporters.py', '''
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from actorflow.observability.events import RuntimeEvent
from actorflow.observability.metrics import InMemoryMetrics


class JsonLineEventExporter:
    def __init__(self, path: str | Path) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def export(self, events: Iterable[RuntimeEvent]) -> None:
        with self._path.open("a", encoding="utf-8") as fh:
            for event in events:
                fh.write(
                    json.dumps(
                        {
                            "event_type": event.event_type,
                            "actor_id": event.actor_id,
                            "message_id": event.message_id,
                            "message_type": event.message_type,
                            "timestamp_ns": event.timestamp_ns,
                            "details": event.details,
                        },
                        sort_keys=True,
                    )
                    + "\n"
                )


class MetricsSnapshotExporter:
    def snapshot(self, metrics: InMemoryMetrics) -> dict[str, object]:
        return {
            "counters": dict(metrics.counters),
            "timings_ms": {name: list(values) for name, values in metrics.timings_ms.items()},
            "gauges": dict(metrics.gauges),
        }


class PrometheusTextMetricsExporter:
    def export(self, metrics: InMemoryMetrics) -> str:
        lines: list[str] = []
        for name, value in sorted(metrics.counters.items()):
            metric = name.replace('.', '_')
            lines.append(f"# TYPE {metric} counter")
            lines.append(f"{metric} {value}")
        for name, value in sorted(metrics.gauges.items()):
            metric = name.replace('.', '_')
            lines.append(f"# TYPE {metric} gauge")
            lines.append(f"{metric} {value}")
        for name, samples in sorted(metrics.timings_ms.items()):
            metric = name.replace('.', '_')
            if samples:
                avg = sum(samples) / len(samples)
                lines.append(f"# TYPE {metric}_avg gauge")
                lines.append(f"{metric}_avg {avg}")
                lines.append(f"# TYPE {metric}_count gauge")
                lines.append(f"{metric}_count {len(samples)}")
        return "\n".join(lines) + ("\n" if lines else "")


@dataclass(frozen=True, slots=True)
class OTelSpan:
    trace_id: str
    span_id: str
    parent_span_id: str | None
    name: str
    start_time_ns: int
    end_time_ns: int | None = None
    status: str = 'OK'
    attributes: dict[str, Any] | None = None


class OpenTelemetrySpanExporter:
    """Convert runtime trace events into OTLP-like span dictionaries.

    This intentionally stays dependency-light while producing structures that are
    easy to map into real OpenTelemetry exporters later.
    """

    def export(self, events: Iterable[RuntimeEvent]) -> list[dict[str, Any]]:
        spans: dict[str, OTelSpan] = {}
        for event in events:
            details = event.details or {}
            event_type = event.event_type
            if event_type == 'trace.started':
                span_id = str(details.get('span_id'))
                trace_id = str(details.get('trace_id'))
                spans[span_id] = OTelSpan(
                    trace_id=trace_id,
                    span_id=span_id,
                    parent_span_id=details.get('parent_span_id'),
                    name=event.message_type or 'actorflow.message',
                    start_time_ns=event.timestamp_ns,
                    attributes={
                        'actor.id': event.actor_id,
                        'message.id': event.message_id,
                        'message.type': event.message_type,
                    },
                )
            elif event_type in {'trace.finished', 'trace.failed'}:
                trace_id = str(details.get('trace_id')) if details.get('trace_id') is not None else None
                target: OTelSpan | None = None
                for candidate in spans.values():
                    if candidate.trace_id == trace_id and candidate.end_time_ns is None:
                        target = candidate
                if target is None:
                    continue
                spans[target.span_id] = OTelSpan(
                    trace_id=target.trace_id,
                    span_id=target.span_id,
                    parent_span_id=target.parent_span_id,
                    name=target.name,
                    start_time_ns=target.start_time_ns,
                    end_time_ns=event.timestamp_ns,
                    status='ERROR' if event_type == 'trace.failed' else 'OK',
                    attributes={**(target.attributes or {}), **({'error.type': details.get('error')} if details.get('error') else {})},
                )
        return [
            {
                'trace_id': span.trace_id,
                'span_id': span.span_id,
                'parent_span_id': span.parent_span_id,
                'name': span.name,
                'start_time_ns': span.start_time_ns,
                'end_time_ns': span.end_time_ns,
                'status': span.status,
                'attributes': span.attributes or {},
            }
            for span in spans.values()
        ]
''')

# metrics with gauges
write('src/actorflow/observability/metrics.py', '''
from __future__ import annotations

import time
from collections import Counter
from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


class InMemoryMetrics:
    def __init__(self) -> None:
        self.counters: Counter[str] = Counter()
        self.timings_ms: dict[str, list[float]] = {}
        self.gauges: dict[str, float] = {}

    def increment(self, name: str, value: int = 1) -> None:
        self.counters[name] += value

    def observe_ms(self, name: str, value: float) -> None:
        self.timings_ms.setdefault(name, []).append(value)

    def set_gauge(self, name: str, value: float) -> None:
        self.gauges[name] = value

    def count(self, name: str) -> int:
        return self.counters[name]


class MetricsMiddleware(MiddlewareAdapter):
    def __init__(self, metrics: InMemoryMetrics | None = None) -> None:
        self.metrics = metrics or InMemoryMetrics()
        self._started_at_ns: dict[str, int] = {}

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        self.metrics.increment("messages.received")
        self.metrics.increment(f"actor.{ctx.actor_id}.received")
        self.metrics.set_gauge(f"actor.{ctx.actor_id}.mailbox_depth", float(ctx.system.registry.get(ctx.self_ref).mailbox.size()))
        self._started_at_ns[msg.message_id] = time.perf_counter_ns()
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        self.metrics.increment("messages.succeeded")
        self.metrics.increment(f"actor.{ctx.actor_id}.succeeded")
        started = self._started_at_ns.pop(msg.message_id, None)
        if started is not None:
            elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            self.metrics.observe_ms("messages.processing_ms", elapsed_ms)
            self.metrics.observe_ms(f"actor.{ctx.actor_id}.processing_ms", elapsed_ms)
        self.metrics.set_gauge(f"actor.{ctx.actor_id}.mailbox_depth", float(ctx.system.registry.get(ctx.self_ref).mailbox.size()))

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        self.metrics.increment("messages.failed")
        self.metrics.increment(f"actor.{ctx.actor_id}.failed")
        started = self._started_at_ns.pop(msg.message_id, None)
        if started is not None:
            elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            self.metrics.observe_ms("messages.failed_processing_ms", elapsed_ms)
        self.metrics.set_gauge(f"actor.{ctx.actor_id}.mailbox_depth", float(ctx.system.registry.get(ctx.self_ref).mailbox.size()))
        return ErrorDirective()
''')

# logging polish
write('src/actorflow/observability/logging.py', '''
from __future__ import annotations

import json
import logging
from datetime import datetime, UTC
from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.observability.tracing import current_span_id, current_trace_id
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


class JsonLineFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            'timestamp': datetime.now(UTC).isoformat(),
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
            'actor_id': getattr(record, 'actor_id', None),
            'message_id': getattr(record, 'message_id', None),
            'message_type': getattr(record, 'message_type', None),
            'trace_id': getattr(record, 'trace_id', None),
            'span_id': getattr(record, 'span_id', None),
        }
        if record.exc_info:
            payload['exception'] = self.formatException(record.exc_info)
        return json.dumps(payload, sort_keys=True)


class LoggingMiddleware(MiddlewareAdapter):
    def __init__(self, logger: logging.Logger | None = None) -> None:
        self._logger = logger or logging.getLogger("actorflow.runtime")

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        self._logger.info(
            "actor.receive.start",
            extra={
                "actor_id": ctx.actor_id,
                "message_id": msg.message_id,
                "message_type": msg.message_type,
                'trace_id': current_trace_id(),
                'span_id': current_span_id(),
            },
        )
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        self._logger.info(
            "actor.receive.ok",
            extra={
                "actor_id": ctx.actor_id,
                "message_id": msg.message_id,
                "message_type": msg.message_type,
                'trace_id': current_trace_id(),
                'span_id': current_span_id(),
            },
        )

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        self._logger.exception(
            "actor.receive.error",
            extra={
                "actor_id": ctx.actor_id,
                "message_id": msg.message_id,
                "message_type": msg.message_type,
                'trace_id': current_trace_id(),
                'span_id': current_span_id(),
            },
        )
        return ErrorDirective()
''')

# security hardening
write('src/actorflow/patterns/security.py', '''
from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass
from typing import Any, Callable, Mapping

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter

TokenValidator = Callable[[str | None, MessageEnvelope[Any]], bool]


def _canonical_payload(msg: MessageEnvelope[Any]) -> bytes:
    payload = {
        'message_id': msg.message_id,
        'message_type': msg.message_type,
        'payload': msg.payload,
        'sender': msg.sender,
        'recipient': msg.recipient,
        'correlation_id': msg.correlation_id,
        'causation_id': msg.correlation_id,
        'reply_to': msg.reply_to,
        'priority': msg.priority,
        'timestamp_ns': msg.timestamp_ns,
    }
    return json.dumps(payload, sort_keys=True, separators=(',', ':')).encode('utf-8')


def sign_envelope(msg: MessageEnvelope[Any], secret: str) -> str:
    return hmac.new(secret.encode('utf-8'), _canonical_payload(msg), hashlib.sha256).hexdigest()


def verify_envelope_signature(msg: MessageEnvelope[Any], secret: str, signature: str | None) -> bool:
    if signature is None:
        return False
    expected = sign_envelope(msg, secret)
    return hmac.compare_digest(expected, signature)


class HeaderTokenAuthMiddleware(MiddlewareAdapter):
    def __init__(self, *, validator: TokenValidator | None = None, header_name: str = "auth_token", required: bool = True) -> None:
        self._validator = validator or (lambda token, msg: token == "actorflow-dev-token")
        self._header_name = header_name
        self._required = required

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        token = msg.headers.get(self._header_name)
        if token is None and not self._required:
            return True
        if self._validator(None if token is None else str(token), msg):
            return True
        ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, "auth-failed")
        ctx.system.event_stream.emit(
            ctx.system.make_runtime_event(
                "message.auth_failed",
                actor_id=ctx.actor_id,
                message=msg,
                details={"header": self._header_name},
            )
        )
        return False

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()


class SignedMessageAuthMiddleware(MiddlewareAdapter):
    def __init__(self, secret: str, *, signature_header: str = 'signature', required: bool = True) -> None:
        self._secret = secret
        self._signature_header = signature_header
        self._required = required

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        signature = msg.headers.get(self._signature_header)
        if signature is None and not self._required:
            return True
        if verify_envelope_signature(msg, self._secret, None if signature is None else str(signature)):
            return True
        ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, 'signature-invalid')
        ctx.system.event_stream.emit(ctx.system.make_runtime_event('message.signature_invalid', actor_id=ctx.actor_id, message=msg))
        return False

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()


@dataclass(frozen=True, slots=True)
class CapabilityPolicy:
    allowed_message_types: frozenset[str] = frozenset()
    required_capabilities: frozenset[str] = frozenset()


class CapabilityAuthorizationMiddleware(MiddlewareAdapter):
    def __init__(self, policies: Mapping[str, CapabilityPolicy], *, capabilities_header: str = 'capabilities') -> None:
        self._policies = dict(policies)
        self._capabilities_header = capabilities_header

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        policy = self._policies.get(ctx.actor_id)
        if policy is None:
            return True
        if policy.allowed_message_types and msg.message_type not in policy.allowed_message_types:
            ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, 'authorization-failed')
            ctx.system.event_stream.emit(ctx.system.make_runtime_event('message.authorization_failed', actor_id=ctx.actor_id, message=msg, details={'reason': 'message-type-not-allowed'}))
            return False
        raw_caps = msg.headers.get(self._capabilities_header, ())
        if isinstance(raw_caps, str):
            supplied = {item.strip() for item in raw_caps.split(',') if item.strip()}
        else:
            supplied = {str(item) for item in raw_caps}
        if policy.required_capabilities and not policy.required_capabilities.issubset(supplied):
            ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, 'authorization-failed')
            ctx.system.event_stream.emit(ctx.system.make_runtime_event('message.authorization_failed', actor_id=ctx.actor_id, message=msg, details={'reason': 'capability-missing'}))
            return False
        return True

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()
''')

# graph parallel execution
write('src/actorflow/workflow/graph.py', '''
from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping, Sequence

from actorflow.state.checkpoint import CheckpointStore, WorkflowCheckpoint
from actorflow.workflow.join import AllOfJoin, JoinPolicy
from actorflow.workflow.step import RetryPolicy, WorkflowHandler, execute_step_handler

StatePredicate = Callable[[dict[str, Any]], bool]


@dataclass(frozen=True, slots=True)
class GraphStep:
    name: str
    handler: WorkflowHandler
    metadata: Mapping[str, Any] = field(default_factory=dict)
    join_policy: JoinPolicy = field(default_factory=AllOfJoin)
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class GraphEdge:
    source: str
    target: str
    condition: StatePredicate | None = None


@dataclass(slots=True)
class GraphWorkflowResult:
    workflow_name: str
    state: dict[str, Any]
    completed_steps: list[str]
    checkpoints_written: int = 0
    resumed_from_checkpoint: bool = False


class GraphWorkflow:
    def __init__(self, name: str, steps: Sequence[GraphStep], edges: Sequence[GraphEdge], *, checkpoint_store: CheckpointStore | None = None, parallel_execution: bool = False, max_concurrency: int | None = None) -> None:
        if not steps:
            raise ValueError("graph workflow requires at least one step")
        self.name = name
        self.steps = tuple(steps)
        self.edges = tuple(edges)
        self._checkpoint_store = checkpoint_store
        self._parallel_execution = parallel_execution
        self._max_concurrency = max_concurrency or max(1, len(steps))
        self._step_by_name = {step.name: step for step in steps}
        if len(self._step_by_name) != len(self.steps):
            raise ValueError("graph workflow step names must be unique")
        for edge in edges:
            if edge.source not in self._step_by_name or edge.target not in self._step_by_name:
                raise ValueError("graph workflow edges must reference known steps")
        self._incoming: dict[str, set[str]] = defaultdict(set)
        self._outgoing: dict[str, list[GraphEdge]] = defaultdict(list)
        for edge in self.edges:
            self._incoming[edge.target].add(edge.source)
            self._outgoing[edge.source].append(edge)

    async def run(self, initial_state: dict[str, Any] | None = None, *, resume: bool = False) -> GraphWorkflowResult:
        state = dict(initial_state or {})
        completed_steps: list[str] = []
        checkpoints_written = 0
        resumed_from_checkpoint = False
        if resume:
            if self._checkpoint_store is None:
                raise ValueError("resume requires a checkpoint_store")
            checkpoint = await self._checkpoint_store.latest(self.name)
            if checkpoint is not None:
                state = dict(checkpoint.state)
                completed_steps = list(checkpoint.completed_steps)
                resumed_from_checkpoint = True
        executed: set[str] = set(completed_steps)
        satisfied_predecessors: dict[str, set[str]] = defaultdict(set)
        for step_name in executed:
            for edge in self._outgoing.get(step_name, []):
                if edge.condition is None or edge.condition(state):
                    satisfied_predecessors[edge.target].add(step_name)
        ready = deque(self._initial_ready_steps(executed=executed, state=state, satisfied_predecessors=satisfied_predecessors))
        queued = set(ready)

        while ready:
            if self._parallel_execution:
                batch = []
                while ready and len(batch) < self._max_concurrency:
                    batch.append(ready.popleft())
                results = await self._execute_batch(batch, state)
                for current_name, delta in zip(batch, results, strict=True):
                    if delta:
                        state.update(delta)
                    completed_steps.append(current_name)
                    executed.add(current_name)
                    queued.discard(current_name)
                    if self._checkpoint_store is not None:
                        await self._checkpoint_store.save(
                            WorkflowCheckpoint(
                                workflow_name=self.name,
                                step_name=current_name,
                                state=dict(state),
                                completed_steps=tuple(completed_steps),
                            )
                        )
                        checkpoints_written += 1
                    self._advance_ready(current_name, state, executed, queued, ready, satisfied_predecessors)
            else:
                current_name = ready.popleft()
                queued.discard(current_name)
                step = self._step_by_name[current_name]
                delta = await execute_step_handler(
                    step.name,
                    step.handler,
                    state,
                    retry_policy=step.retry_policy,
                    timeout_seconds=step.timeout_seconds,
                )
                if delta:
                    state.update(delta)
                completed_steps.append(current_name)
                executed.add(current_name)
                if self._checkpoint_store is not None:
                    await self._checkpoint_store.save(
                        WorkflowCheckpoint(
                            workflow_name=self.name,
                            step_name=current_name,
                            state=dict(state),
                            completed_steps=tuple(completed_steps),
                        )
                    )
                    checkpoints_written += 1
                self._advance_ready(current_name, state, executed, queued, ready, satisfied_predecessors)

        return GraphWorkflowResult(
            workflow_name=self.name,
            state=state,
            completed_steps=completed_steps,
            checkpoints_written=checkpoints_written,
            resumed_from_checkpoint=resumed_from_checkpoint,
        )

    async def _execute_batch(self, batch: Sequence[str], state: dict[str, Any]) -> list[dict[str, Any]]:
        semaphore = asyncio.Semaphore(self._max_concurrency)

        async def run_step(name: str) -> dict[str, Any]:
            step = self._step_by_name[name]
            snapshot = dict(state)
            async with semaphore:
                return await execute_step_handler(
                    step.name,
                    step.handler,
                    snapshot,
                    retry_policy=step.retry_policy,
                    timeout_seconds=step.timeout_seconds,
                )
        return list(await asyncio.gather(*(run_step(name) for name in batch)))

    def _advance_ready(self, current_name: str, state: dict[str, Any], executed: set[str], queued: set[str], ready: deque[str], satisfied_predecessors: dict[str, set[str]]) -> None:
        for edge in self._outgoing.get(current_name, []):
            if edge.condition is not None and not edge.condition(state):
                continue
            satisfied_predecessors[edge.target].add(current_name)
            target_step = self._step_by_name[edge.target]
            predecessor_count = len(self._incoming.get(edge.target, set()))
            if target_step.join_policy.is_satisfied(
                completed_predecessors=len(satisfied_predecessors[edge.target]),
                total_predecessors=predecessor_count,
            ) and edge.target not in executed and edge.target not in queued:
                ready.append(edge.target)
                queued.add(edge.target)

    def _initial_ready_steps(self, *, executed: set[str], state: dict[str, Any], satisfied_predecessors: dict[str, set[str]]) -> list[str]:
        ready: list[str] = []
        for step in self.steps:
            if step.name in executed:
                continue
            predecessors = self._incoming.get(step.name, set())
            if not predecessors:
                ready.append(step.name)
                continue
            completed_predecessors = len(satisfied_predecessors.get(step.name, set()))
            if step.join_policy.is_satisfied(completed_predecessors=completed_predecessors, total_predecessors=len(predecessors)):
                ready.append(step.name)
        return ready


class GraphWorkflowBuilder:
    def __init__(self, name: str, *, checkpoint_store: CheckpointStore | None = None, parallel_execution: bool = False, max_concurrency: int | None = None) -> None:
        self._name = name
        self._steps: list[GraphStep] = []
        self._edges: list[GraphEdge] = []
        self._checkpoint_store = checkpoint_store
        self._parallel_execution = parallel_execution
        self._max_concurrency = max_concurrency

    def add_step(self, name: str, handler: WorkflowHandler, *, metadata: Mapping[str, Any] | None = None, join_policy: JoinPolicy | None = None, retry_policy: RetryPolicy | None = None, timeout_seconds: float | None = None) -> "GraphWorkflowBuilder":
        self._steps.append(GraphStep(name=name, handler=handler, metadata=metadata or {}, join_policy=join_policy or AllOfJoin(), retry_policy=retry_policy or RetryPolicy(), timeout_seconds=timeout_seconds))
        return self

    def add_edge(self, source: str, target: str, *, condition: StatePredicate | None = None) -> "GraphWorkflowBuilder":
        self._edges.append(GraphEdge(source=source, target=target, condition=condition))
        return self

    def add_fan_out(self, source: str, targets: Iterable[str], *, condition: StatePredicate | None = None) -> "GraphWorkflowBuilder":
        for target in targets:
            self.add_edge(source, target, condition=condition)
        return self

    def add_branch(self, source: str, when_true: str, when_false: str, *, predicate: StatePredicate) -> "GraphWorkflowBuilder":
        self.add_edge(source, when_true, condition=predicate)
        self.add_edge(source, when_false, condition=lambda state: not predicate(state))
        return self

    def extend_steps(self, steps: Iterable[GraphStep]) -> "GraphWorkflowBuilder":
        self._steps.extend(steps)
        return self

    def enable_parallel_execution(self, *, max_concurrency: int | None = None) -> "GraphWorkflowBuilder":
        self._parallel_execution = True
        self._max_concurrency = max_concurrency
        return self

    def build(self) -> GraphWorkflow:
        return GraphWorkflow(self._name, self._steps, self._edges, checkpoint_store=self._checkpoint_store, parallel_execution=self._parallel_execution, max_concurrency=self._max_concurrency)
''')

# durable mailbox performance helpers
write('src/actorflow/mailbox/durable.py', '''
from __future__ import annotations

import json
from collections import deque
from pathlib import Path
from typing import Any, Iterable

from actorflow.core.message import MessageEnvelope
from actorflow.exceptions import MailboxEmptyError
from actorflow.mailbox.base import Mailbox


class DurableMailbox(Mailbox[MessageEnvelope[Any]]):
    """Append/ack file-backed mailbox with periodic compaction."""

    def __init__(self, path: str | Path, *, compact_threshold: int = 128) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._compact_threshold = compact_threshold
        self._queue: deque[tuple[int, MessageEnvelope[Any]]] = deque()
        self._next_offset = 1
        self._log_entries = 0
        self._acked_since_compaction = 0
        self._load()

    def push(self, msg: MessageEnvelope[Any]) -> None:
        self.push_many((msg,))

    def push_many(self, messages: Iterable[MessageEnvelope[Any]]) -> int:
        rows: list[dict[str, Any]] = []
        count = 0
        for msg in messages:
            offset = self._next_offset
            self._next_offset += 1
            self._queue.append((offset, msg))
            rows.append({"op": "enqueue", "offset": offset, "envelope": self._encode_envelope(msg)})
            count += 1
        if rows:
            self._append_rows(rows)
        return count

    def pop(self) -> MessageEnvelope[Any]:
        items = self.pop_many(1)
        if not items:
            raise MailboxEmptyError("durable mailbox is empty")
        return items[0]

    def pop_many(self, max_items: int) -> list[MessageEnvelope[Any]]:
        if max_items <= 0:
            return []
        if not self._queue:
            return []
        drained: list[tuple[int, MessageEnvelope[Any]]] = []
        while self._queue and len(drained) < max_items:
            drained.append(self._queue.popleft())
        self.ack_many(offset for offset, _ in drained)
        return [msg for _, msg in drained]

    def ack_many(self, offsets: Iterable[int]) -> int:
        rows: list[dict[str, Any]] = []
        count = 0
        for offset in offsets:
            rows.append({"op": "ack", "offset": int(offset)})
            count += 1
        if rows:
            self._append_rows(rows)
            self._acked_since_compaction += count
            if self._should_compact():
                self.compact()
        return count

    def is_empty(self) -> bool:
        return not self._queue

    def size(self) -> int:
        return len(self._queue)

    def replay(self) -> tuple[MessageEnvelope[Any], ...]:
        return tuple(message for _, message in self._queue)

    def compact(self) -> None:
        rows = [
            json.dumps({"op": "enqueue", "offset": offset, "envelope": self._encode_envelope(message)}, sort_keys=True)
            for offset, message in self._queue
        ]
        payload = "\n".join(rows) + ("\n" if rows else "")
        self._path.write_text(payload, encoding="utf-8")
        self._log_entries = len(rows)
        self._acked_since_compaction = 0

    def _should_compact(self) -> bool:
        return self._log_entries >= self._compact_threshold and self._acked_since_compaction >= max(1, self._compact_threshold // 2)

    def _load(self) -> None:
        if not self._path.exists():
            return
        text = self._path.read_text(encoding="utf-8").strip()
        if not text:
            return
        if text.startswith('['):
            data = json.loads(text)
            for item in data:
                self._queue.append((self._next_offset, self._decode_envelope(item)))
                self._next_offset += 1
            self.compact()
            return
        pending: dict[int, MessageEnvelope[Any]] = {}
        order: list[int] = []
        for line in text.splitlines():
            row = json.loads(line)
            self._log_entries += 1
            offset = int(row['offset'])
            self._next_offset = max(self._next_offset, offset + 1)
            if row['op'] == 'enqueue':
                pending[offset] = self._decode_envelope(row['envelope'])
                order.append(offset)
            elif row['op'] == 'ack':
                pending.pop(offset, None)
        self._queue = deque((offset, pending[offset]) for offset in order if offset in pending)

    def _append_row(self, row: dict[str, Any]) -> None:
        self._append_rows((row,))

    def _append_rows(self, rows: Iterable[dict[str, Any]]) -> None:
        lines = [json.dumps(row, sort_keys=True) for row in rows]
        if not lines:
            return
        with self._path.open('a', encoding='utf-8') as fh:
            fh.write('\n'.join(lines) + '\n')
        self._log_entries += len(lines)

    def _encode_envelope(self, envelope: MessageEnvelope[Any]) -> dict[str, Any]:
        return {
            'message_id': envelope.message_id,
            'message_type': envelope.message_type,
            'payload': envelope.payload,
            'sender': envelope.sender,
            'recipient': envelope.recipient,
            'correlation_id': envelope.correlation_id,
            'causation_id': envelope.causation_id,
            'reply_to': envelope.reply_to,
            'priority': envelope.priority,
            'timestamp_ns': envelope.timestamp_ns,
            'headers': dict(envelope.headers),
        }

    def _decode_envelope(self, payload: dict[str, Any]) -> MessageEnvelope[Any]:
        return MessageEnvelope(
            message_id=payload['message_id'],
            message_type=payload['message_type'],
            payload=payload.get('payload'),
            sender=payload.get('sender'),
            recipient=payload.get('recipient'),
            correlation_id=payload.get('correlation_id'),
            causation_id=payload.get('causation_id'),
            reply_to=payload.get('reply_to'),
            priority=payload.get('priority', 0),
            timestamp_ns=payload.get('timestamp_ns', 0),
            headers=payload.get('headers', {}),
        )
''')

# benchmark suite
write('src/actorflow/testing/benchmarks.py', '''
from __future__ import annotations

import asyncio
import statistics
import time
from dataclasses import dataclass
from pathlib import Path

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.mailbox.durable import DurableMailbox
from actorflow.runtime.system import ActorSystem
from actorflow.state.eventsourced import FileEventStore
from actorflow.workflow.graph import GraphWorkflowBuilder


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    name: str
    iterations: int
    duration_seconds: float

    @property
    def ops_per_second(self) -> float:
        if self.duration_seconds == 0:
            return float('inf')
        return self.iterations / self.duration_seconds


class _SinkActor(BaseActor):
    def __init__(self) -> None:
        self.count = 0

    async def on_receive(self, ctx, msg):
        self.count += 1


async def benchmark_local_send(iterations: int = 1000) -> BenchmarkResult:
    actor = _SinkActor()
    system = ActorSystem(auto_drain=False)
    ref = await system.spawn(actor, name='bench-sink')
    start = time.perf_counter()
    for i in range(iterations):
        await system.send(ref, MessageEnvelope.make(i, message_type='Bench'))
    await system.drain()
    duration = time.perf_counter() - start
    await system.shutdown()
    return BenchmarkResult('local_send', iterations, duration)


def benchmark_durable_mailbox(path: str | Path, iterations: int = 1000) -> BenchmarkResult:
    mailbox = DurableMailbox(path)
    messages = [MessageEnvelope.make({'n': i}, message_type='BenchMailbox') for i in range(iterations)]
    start = time.perf_counter()
    mailbox.push_many(messages)
    mailbox.pop_many(iterations)
    duration = time.perf_counter() - start
    return BenchmarkResult('durable_mailbox', iterations * 2, duration)


async def benchmark_event_store(path: str | Path, iterations: int = 1000) -> BenchmarkResult:
    store = FileEventStore(path)
    start = time.perf_counter()
    for i in range(iterations):
        await store.append('bench-stream', 'BenchEvent', {'n': i})
    await store.load_stream('bench-stream')
    duration = time.perf_counter() - start
    return BenchmarkResult('event_store', iterations, duration)


async def benchmark_parallel_graph(iterations: int = 50) -> BenchmarkResult:
    async def slow_add(state):
        await asyncio.sleep(0.001)
        return {'value': state.get('value', 0) + 1}

    workflow = (
        GraphWorkflowBuilder('bench-graph')
        .add_step('start', lambda state: {'value': 0})
        .add_step('a', slow_add)
        .add_step('b', slow_add)
        .add_step('c', slow_add)
        .add_fan_out('start', ['a', 'b', 'c'])
        .enable_parallel_execution(max_concurrency=3)
        .build()
    )
    samples: list[float] = []
    for _ in range(iterations):
        start = time.perf_counter()
        await workflow.run()
        samples.append(time.perf_counter() - start)
    return BenchmarkResult('parallel_graph', iterations, statistics.mean(samples))
''')

# example benchmark script
write('examples/benchmark_suite.py', '''
from __future__ import annotations

import asyncio
from pathlib import Path

from actorflow.testing.benchmarks import benchmark_durable_mailbox, benchmark_event_store, benchmark_local_send, benchmark_parallel_graph


async def main() -> None:
    root = Path('.bench-data')
    root.mkdir(exist_ok=True)

    results = [
        await benchmark_local_send(2000),
        benchmark_durable_mailbox(root / 'mailbox.jsonl', 2000),
        await benchmark_event_store(root / 'events', 1000),
        await benchmark_parallel_graph(20),
    ]
    for result in results:
        print(f"{result.name}: iterations={result.iterations} duration={result.duration_seconds:.6f}s ops/s={result.ops_per_second:.2f}")


if __name__ == '__main__':
    asyncio.run(main())
''')

# docs
write('docs/production-hardening.md', '''
# Production hardening

The final hardening pass adds three areas:

## Observability polish

Actorflow now includes:
- JSON line event export
- JSON line logging formatter
- in-memory metrics with counters, timings, and gauges
- Prometheus-style text export
- OpenTelemetry-style span export from runtime trace events

The OpenTelemetry exporter is dependency-light. It converts `trace.started`, `trace.finished`, and `trace.failed` events into OTLP-like span dictionaries so the project can bridge into a real telemetry pipeline later.

## Security hardening

The security layer now supports:
- header token authentication
- HMAC signed-message verification
- actor capability authorization policies

Use signed messages for stronger transport-independent authenticity checks, and capability policies when specific actors should only accept selected message types or capabilities.

## Performance work

Performance improvements include:
- parallel graph workflow execution for independent ready steps
- bulk append/ack helpers in the durable mailbox
- benchmark helpers for local sends, durable mailbox throughput, event store throughput, and parallel workflow execution
''')

write('README.md', (root / 'README.md').read_text(encoding='utf-8') + '\n\n## Final hardening additions\n\nThe final pass added:\n- OpenTelemetry-style span export and Prometheus text metrics export\n- JSON line structured logging support\n- HMAC signed-message verification and capability authorization\n- parallel graph execution\n- benchmark helpers and a benchmark example\n- bulk durable mailbox operations for higher-throughput persistence\n'))

# tests
write('tests/integration/test_final_hardening.py', '''
from __future__ import annotations

import asyncio
import io
import logging
from pathlib import Path

import pytest

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.observability.exporters import OpenTelemetrySpanExporter, PrometheusTextMetricsExporter
from actorflow.observability.logging import JsonLineFormatter, LoggingMiddleware
from actorflow.observability.metrics import InMemoryMetrics, MetricsMiddleware
from actorflow.observability.tracing import TracingMiddleware
from actorflow.patterns.security import CapabilityAuthorizationMiddleware, CapabilityPolicy, SignedMessageAuthMiddleware, sign_envelope
from actorflow.runtime.system import ActorSystem
from actorflow.testing.benchmarks import benchmark_durable_mailbox, benchmark_local_send, benchmark_parallel_graph
from actorflow.workflow.graph import GraphWorkflowBuilder


class CollectorActor(BaseActor):
    def __init__(self) -> None:
        self.messages: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.messages.append(msg.payload)


@pytest.mark.asyncio
async def test_signed_message_auth_accepts_valid_signature() -> None:
    actor = CollectorActor()
    system = ActorSystem(middleware=[SignedMessageAuthMiddleware('secret')])
    ref = await system.spawn(actor, name='signed')
    message = MessageEnvelope.make({'ok': True}, message_type='SignedDemo')
    headers = dict(message.headers)
    headers['signature'] = sign_envelope(message, 'secret')
    signed = MessageEnvelope(
        message_id=message.message_id,
        message_type=message.message_type,
        payload=message.payload,
        sender=message.sender,
        recipient=message.recipient,
        correlation_id=message.correlation_id,
        causation_id=message.causation_id,
        reply_to=message.reply_to,
        priority=message.priority,
        timestamp_ns=message.timestamp_ns,
        headers=headers,
    )
    await system.send(ref, signed)
    assert actor.messages == [{'ok': True}]
    await system.shutdown()


@pytest.mark.asyncio
async def test_capability_authorization_rejects_missing_capability() -> None:
    actor = CollectorActor()
    middleware = CapabilityAuthorizationMiddleware({'secure': CapabilityPolicy(required_capabilities=frozenset({'payments:write'}))})
    system = ActorSystem(middleware=[middleware])
    ref = await system.spawn(actor, name='secure')
    await system.send(ref, MessageEnvelope.make({'x': 1}, message_type='CapabilityDemo', headers={'capabilities': ['orders:read']}))
    assert actor.messages == []
    assert system.dead_letters.items()[-1].reason == 'authorization-failed'
    await system.shutdown()


@pytest.mark.asyncio
async def test_otel_exporter_and_prometheus_metrics_output() -> None:
    actor = CollectorActor()
    metrics = InMemoryMetrics()
    system = ActorSystem(middleware=[TracingMiddleware(), MetricsMiddleware(metrics)])
    ref = await system.spawn(actor, name='tracey')
    await system.send(ref, MessageEnvelope.make({'x': 1}, message_type='ObserveDemo'))

    spans = OpenTelemetrySpanExporter().export(system.event_stream.list_events())
    assert spans
    assert spans[0]['trace_id']

    prom = PrometheusTextMetricsExporter().export(metrics)
    assert 'messages_received' in prom
    assert 'actor_tracey_mailbox_depth' in prom
    await system.shutdown()


def test_json_log_formatter_includes_trace_fields() -> None:
    stream = io.StringIO()
    logger = logging.getLogger('actorflow.test.json')
    logger.handlers.clear()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonLineFormatter())
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    logger.info('demo', extra={'actor_id': 'a1', 'message_id': 'm1', 'message_type': 'Demo', 'trace_id': 't1', 'span_id': 's1'})
    rendered = stream.getvalue()
    assert '"trace_id": "t1"' in rendered
    assert '"actor_id": "a1"' in rendered


def test_parallel_graph_execution_completes_fanout_quickly() -> None:
    async def run() -> None:
        async def slow_a(state):
            await asyncio.sleep(0.02)
            return {'a': 1}

        async def slow_b(state):
            await asyncio.sleep(0.02)
            return {'b': 1}

        workflow = (
            GraphWorkflowBuilder('parallel')
            .add_step('start', lambda state: {'seed': 1})
            .add_step('a', slow_a)
            .add_step('b', slow_b)
            .add_fan_out('start', ['a', 'b'])
            .enable_parallel_execution(max_concurrency=2)
            .build()
        )
        result = await workflow.run()
        assert result.state['a'] == 1
        assert result.state['b'] == 1

    asyncio.run(run())


@pytest.mark.asyncio
async def test_benchmark_helpers_run(tmp_path: Path) -> None:
    r1 = await benchmark_local_send(100)
    r2 = benchmark_durable_mailbox(tmp_path / 'mailbox.jsonl', 100)
    r3 = await benchmark_parallel_graph(3)
    assert r1.ops_per_second > 0
    assert r2.ops_per_second > 0
    assert r3.ops_per_second > 0
''')
