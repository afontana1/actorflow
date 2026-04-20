from typing import Any, Protocol

from actorflow.core.message import MessageEnvelope


class Router(Protocol):
    async def route(self, envelope: MessageEnvelope[Any]) -> None: ...
