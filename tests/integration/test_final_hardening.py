from __future__ import annotations

import asyncio
import io
import logging
from pathlib import Path

import pytest

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.observability.exporters import OpenTelemetrySpanExporter, PrometheusTextMetricsExporter
from actorflow.observability.logging import JsonLineFormatter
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


def test_parallel_graph_execution_completes_fanout() -> None:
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
