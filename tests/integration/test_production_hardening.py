from __future__ import annotations

from pathlib import Path

import pytest

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.observability.events import RuntimeEvent
from actorflow.observability.exporters import JsonLineEventExporter, MetricsSnapshotExporter
from actorflow.observability.metrics import InMemoryMetrics, MetricsMiddleware
from actorflow.patterns.security import HeaderTokenAuthMiddleware
from actorflow.patterns.validation import MessageValidationMiddleware
from actorflow.runtime.system import ActorSystem


class CollectorActor(BaseActor):
    def __init__(self) -> None:
        self.messages: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.messages.append(msg.payload)


@pytest.mark.asyncio
async def test_validation_middleware_routes_invalid_messages_to_dead_letters() -> None:
    middleware = MessageValidationMiddleware({"CreateOrder": lambda env: isinstance(env.payload, dict) and "order_id" in env.payload})
    actor = CollectorActor()
    system = ActorSystem(middleware=[middleware])
    ref = await system.spawn(actor, name="validator")

    await system.send(ref, MessageEnvelope.make({"bad": True}, message_type="CreateOrder"))

    assert actor.messages == []
    assert system.dead_letters.items()[-1].reason == "validation-failed"
    await system.shutdown()


@pytest.mark.asyncio
async def test_auth_middleware_rejects_invalid_token() -> None:
    actor = CollectorActor()
    middleware = HeaderTokenAuthMiddleware(validator=lambda token, msg: token == "secret")
    system = ActorSystem(middleware=[middleware])
    ref = await system.spawn(actor, name="secure")

    await system.send(ref, MessageEnvelope.make({"ok": False}, message_type="AuthDemo", headers={"auth_token": "wrong"}))

    assert actor.messages == []
    assert system.dead_letters.items()[-1].reason == "auth-failed"
    await system.shutdown()


def test_event_exporter_and_metrics_snapshot(tmp_path: Path) -> None:
    exporter = JsonLineEventExporter(tmp_path / "events.jsonl")
    exporter.export([RuntimeEvent(event_type="demo", actor_id="a-1")])
    text = (tmp_path / "events.jsonl").read_text(encoding="utf-8")
    assert '"event_type": "demo"' in text

    metrics = InMemoryMetrics()
    metrics.increment("messages.received")
    snapshot = MetricsSnapshotExporter().snapshot(metrics)
    assert snapshot["counters"]["messages.received"] == 1


@pytest.mark.asyncio
async def test_metrics_middleware_still_records_after_prod_hardening() -> None:
    actor = CollectorActor()
    metrics = InMemoryMetrics()
    system = ActorSystem(middleware=[MetricsMiddleware(metrics)])
    ref = await system.spawn(actor, name="metrics")

    await system.send(ref, MessageEnvelope.make({"x": 1}, message_type="MetricDemo"))

    assert metrics.count("messages.received") == 1
    assert metrics.count("messages.succeeded") == 1
    await system.shutdown()
