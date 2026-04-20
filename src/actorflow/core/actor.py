from __future__ import annotations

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
