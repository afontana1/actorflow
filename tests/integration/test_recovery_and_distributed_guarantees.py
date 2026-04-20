from __future__ import annotations

import json

import pytest

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.mailbox.durable import DurableMailbox
from actorflow.runtime.system import ActorSystem
from actorflow.state.eventsourced import FileEventStore
from actorflow.state.snapshot import FileSnapshotStore
from actorflow.supervision.backoff import ExponentialBackoff
from actorflow.supervision.strategy import OneForOneSupervisorStrategy
from actorflow.transport.http import HttpTransportServerAdapter
from actorflow.transport.kafka import KafkaTransport
from actorflow.transport.local import InMemoryTransportHub, LocalTransport
from actorflow.transport.redis import RedisTransport


class RecoverableCounterActor(BaseActor):
    def __init__(self) -> None:
        self.count = 0
        self.fail_once = True
        self.recovered = False

    async def on_receive(self, ctx, msg):
        if msg.message_type == 'Increment':
            self.count += int(msg.payload)
            event = await ctx.append_event('Incremented', {'amount': int(msg.payload)})
            await ctx.save_snapshot({'count': self.count}, version=self.count, metadata={'event_sequence': event.sequence if event else 0})
            return
        if msg.message_type == 'Fail':
            if self.fail_once:
                self.fail_once = False
                raise RuntimeError('boom')
            self.count += 100
            return

    def load_snapshot_state(self, state, snapshot):
        self.count = int(state.get('count', 0))
        self.recovered = True

    def apply_event(self, event_type, payload, event):
        if event_type == 'Incremented':
            return None


@pytest.mark.asyncio
async def test_restart_recovers_from_snapshot_and_event_store(tmp_path):
    system = ActorSystem(
        supervisor=OneForOneSupervisorStrategy(default='restart', max_restarts=2, backoff=ExponentialBackoff(min_seconds=0.0)),
        snapshot_store=FileSnapshotStore(tmp_path / 'snapshots'),
        event_store=FileEventStore(tmp_path / 'events'),
    )
    actor = RecoverableCounterActor()
    ref = await system.spawn(actor, name='counter', actor_factory=RecoverableCounterActor)

    await system.send(ref, MessageEnvelope.make(2, message_type='Increment'))
    await system.send(ref, MessageEnvelope.make(3, message_type='Increment'))
    assert actor.count == 5

    await system.send(ref, MessageEnvelope.make(None, message_type='Fail'))

    cell = system._registry.get(ref)
    assert cell.restart_count == 1
    assert getattr(cell.actor, 'recovered', False) is True
    assert cell.actor.count == 5


@pytest.mark.asyncio
async def test_durable_mailbox_uses_append_ack_and_compacts(tmp_path):
    path = tmp_path / 'mailbox.log'
    mailbox = DurableMailbox(path, compact_threshold=4)
    first = MessageEnvelope.make('a', message_type='A')
    second = MessageEnvelope.make('b', message_type='B')
    mailbox.push(first)
    mailbox.push(second)
    assert mailbox.pop().payload == 'a'
    text_before = path.read_text(encoding='utf-8')
    assert '"op": "ack"' in text_before
    mailbox.pop()
    mailbox.compact()
    text_after = path.read_text(encoding='utf-8')
    assert '"op": "ack"' not in text_after
    reloaded = DurableMailbox(path)
    assert reloaded.size() == 0


@pytest.mark.asyncio
async def test_remote_delivery_ack_and_dedupe():
    hub = InMemoryTransportHub()
    transport_a = LocalTransport(hub=hub, max_retries=1)
    transport_b = LocalTransport(hub=hub, max_retries=1)

    sender = ActorSystem(node_id='node-a', transports={'local': transport_a})
    receiver = ActorSystem(node_id='node-b', transports={'local': transport_b})
    await sender.start()
    await receiver.start()

    seen = []

    class Sink(BaseActor):
        async def on_receive(self, ctx, msg):
            seen.append(msg.payload)

    ref = await receiver.spawn(Sink(), name='sink')
    remote_ref = sender.remote_ref(ref.actor_id, node_id='node-b', transport='local')
    message = MessageEnvelope.make('hello', message_type='Greeting')

    result1 = await transport_a.send(sender, remote_ref, message)
    result2 = await transport_a.send(sender, remote_ref, message)

    assert result1.acknowledged is True
    assert result1.duplicate is False
    assert result2.duplicate is True
    assert seen == ['hello']

    await sender.shutdown()
    await receiver.shutdown()


@pytest.mark.asyncio
async def test_http_server_adapter_returns_ack():
    system = ActorSystem(node_id='node-http')
    received = []

    class Sink(BaseActor):
        async def on_receive(self, ctx, msg):
            received.append(msg.payload)

    ref = await system.spawn(Sink(), name='sink')
    adapter = HttpTransportServerAdapter(serializers=system.serializers)
    encoded = system.serializers.encode(MessageEnvelope.make('payload', message_type='Ping'))
    result = await adapter.receive(system, ref.actor_id, encoded.serializer, encoded.schema_version, encoded.payload)
    assert result.acknowledged is True
    assert received == ['payload']


@pytest.mark.asyncio
async def test_redis_and_kafka_consume_helpers():
    system = ActorSystem(node_id='node-x')
    values = []

    class Sink(BaseActor):
        async def on_receive(self, ctx, msg):
            values.append(msg.payload)

    ref = await system.spawn(Sink(), name='sink')
    envelope1 = system.serializers.encode(MessageEnvelope.make({'x': 1}, message_type='Evt'))
    envelope2 = system.serializers.encode(MessageEnvelope.make({'x': 1}, message_type='Evt'))

    redis = RedisTransport(publisher=lambda c, p: None, serializers=system.serializers)
    kafka = KafkaTransport(producer=lambda t, p, k: None, serializers=system.serializers)

    redis_result = await redis.consume(system, ref.actor_id, envelope1.serializer, envelope1.schema_version, envelope1.payload)
    kafka_result = await kafka.consume(system, ref.actor_id, envelope2.serializer, envelope2.schema_version, envelope2.payload)

    assert redis_result.acknowledged is True
    assert kafka_result.acknowledged is True
    assert values == [{'x': 1}, {'x': 1}]
