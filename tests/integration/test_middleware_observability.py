from __future__ import annotations

import asyncio

import pytest

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.observability.metrics import InMemoryMetrics, MetricsMiddleware
from actorflow.observability.tracing import TracingMiddleware, current_trace_id
from actorflow.patterns.idempotency import IdempotencyMiddleware
from actorflow.patterns.retry import RetryMiddleware
from actorflow.runtime.system import ActorSystem


class RecordingActor(BaseActor):
    def __init__(self) -> None:
        self.received: list[object] = []
        self.trace_ids: list[str | None] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.received.append(msg.payload)
        self.trace_ids.append(current_trace_id())


class FlakyActor(BaseActor):
    def __init__(self) -> None:
        self.calls = 0
        self.payloads: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("boom")
        self.payloads.append(msg.payload)


@pytest.mark.asyncio
async def test_metrics_and_runtime_events_are_emitted() -> None:
    metrics = InMemoryMetrics()
    system = ActorSystem(middleware=[MetricsMiddleware(metrics), TracingMiddleware()])
    actor = RecordingActor()
    ref = await system.spawn(actor, name="recorder")

    await system.send(ref, MessageEnvelope.make("hello", headers={"trace_id": "trace-123"}))

    assert actor.received == ["hello"]
    assert actor.trace_ids == ["trace-123"]
    assert metrics.count("messages.received") == 1
    assert metrics.count("messages.succeeded") == 1

    event_types = [event.event_type for event in system.event_stream.list_events()]
    assert "actor.spawned" in event_types
    assert "message.enqueued" in event_types
    assert "trace.started" in event_types
    assert "trace.finished" in event_types

    await system.shutdown()


@pytest.mark.asyncio
async def test_idempotency_skips_duplicate_messages() -> None:
    system = ActorSystem(middleware=[IdempotencyMiddleware()])
    actor = RecordingActor()
    ref = await system.spawn(actor, name="dedupe")

    message = MessageEnvelope.make("payload", message_type="demo", headers={"idempotency_key": "same-key"})
    await system.send(ref, message)
    await system.send(ref, MessageEnvelope(
        message_id="different-id",
        message_type=message.message_type,
        payload=message.payload,
        sender=message.sender,
        recipient=message.recipient,
        correlation_id=message.correlation_id,
        causation_id=message.causation_id,
        reply_to=message.reply_to,
        priority=message.priority,
        timestamp_ns=message.timestamp_ns,
        headers=message.headers,
    ))

    assert actor.received == ["payload"]
    duplicate_events = [e for e in system.event_stream.list_events() if e.event_type == "message.duplicate_skipped"]
    assert len(duplicate_events) == 1

    await system.shutdown()


@pytest.mark.asyncio
async def test_retry_middleware_reschedules_failed_message() -> None:
    system = ActorSystem(middleware=[RetryMiddleware(max_attempts=2, base_delay_seconds=0.0)])
    actor = FlakyActor()
    ref = await system.spawn(actor, name="flaky")

    await system.send(ref, MessageEnvelope.make("work-item"))
    await asyncio.sleep(0.05)
    await system.drain()

    assert actor.calls >= 2
    assert actor.payloads == ["work-item"]
    retry_events = [e for e in system.event_stream.list_events() if e.event_type == "message.retry_scheduled"]
    assert len(retry_events) == 1

    await system.shutdown()
