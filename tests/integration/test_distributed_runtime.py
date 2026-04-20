from __future__ import annotations

import asyncio

import pytest

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem
from actorflow.transport.local import InMemoryTransportHub, LocalTransport


class CollectorActor(BaseActor):
    def __init__(self) -> None:
        self.messages: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.messages.append(msg.payload)


@pytest.mark.asyncio
async def test_local_transport_delivers_across_nodes() -> None:
    hub = InMemoryTransportHub()
    system_a = ActorSystem(node_id="node-a", transports={"local": LocalTransport(hub=hub)})
    system_b = ActorSystem(node_id="node-b", transports={"local": LocalTransport(hub=hub)})
    await system_a.start()
    await system_b.start()

    receiver_actor = CollectorActor()
    receiver = await system_b.spawn(receiver_actor, name="receiver")
    remote_receiver = system_a.remote_ref(receiver.actor_id, node_id="node-b", transport="local")

    await system_a.send(remote_receiver, MessageEnvelope.make({"ok": True}, message_type="RemoteDemo"))
    await asyncio.sleep(0.01)

    assert receiver_actor.messages == [{"ok": True}]
    assert any(event.event_type == "message.sent_remote" for event in system_a.event_stream.list_events())

    await system_a.shutdown()
    await system_b.shutdown()
