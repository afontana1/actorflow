from __future__ import annotations

import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem
from actorflow.transport.local import InMemoryTransportHub, LocalTransport


class PrinterActor(BaseActor):
    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        print(f"[{ctx.actor_id}] received on node={ctx.system.node_id}: {msg.payload}")


async def main() -> None:
    hub = InMemoryTransportHub()
    transport_a = LocalTransport(hub=hub)
    transport_b = LocalTransport(hub=hub)

    system_a = ActorSystem(node_id="node-a", transports={"local": transport_a})
    system_b = ActorSystem(node_id="node-b", transports={"local": transport_b})
    await system_a.start()
    await system_b.start()

    receiver = await system_b.spawn(PrinterActor(), name="printer")
    remote_ref = system_a.remote_ref(receiver.actor_id, node_id="node-b", transport="local")
    await system_a.send(remote_ref, MessageEnvelope.make({"hello": "remote world"}, message_type="demo"))

    await asyncio.sleep(0.05)
    await system_a.shutdown()
    await system_b.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
