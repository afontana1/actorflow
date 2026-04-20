from __future__ import annotations

from typing import Any

from actorflow.exceptions import ActorProcessingError
from actorflow.patterns.middleware import MiddlewareChain
from actorflow.runtime.cell import ActorCell


class Dispatcher:
    def __init__(self, *, max_messages_per_run: int = 1, middleware_chain: MiddlewareChain | None = None) -> None:
        if max_messages_per_run <= 0:
            raise ValueError("max_messages_per_run must be greater than zero")
        self._max_messages_per_run = max_messages_per_run
        self._middleware_chain = middleware_chain or MiddlewareChain()

    @property
    def max_messages_per_run(self) -> int:
        return self._max_messages_per_run

    @property
    def middleware_chain(self) -> MiddlewareChain:
        return self._middleware_chain

    async def dispatch_once(self, cell: ActorCell) -> bool:
        if cell.processing or cell.mailbox.is_empty():
            return False
        cell.processing = True
        try:
            envelopes = self._pop_batch(cell.mailbox)
            for envelope in envelopes:
                cell.context.current_message = envelope
                should_handle = await self._middleware_chain.before_receive(cell.context, envelope)
                if not should_handle:
                    cell.context.current_message = None
                    continue
                try:
                    await cell.actor.on_receive(cell.context, envelope)
                except Exception as exc:  # pragma: no cover - exercised through system tests
                    directive = await self._middleware_chain.on_error(cell.context, envelope, exc)
                    if directive.handled:
                        if directive.stop_processing:
                            break
                        continue
                    raise ActorProcessingError(cell.ref.actor_id, envelope, exc) from exc
                else:
                    await self._middleware_chain.after_receive(cell.context, envelope)
                finally:
                    cell.context.current_message = None
        finally:
            cell.processing = False
        return not cell.mailbox.is_empty()

    def _pop_batch(self, mailbox: Any) -> list[Any]:
        if hasattr(mailbox, "pop_many"):
            envelopes = mailbox.pop_many(self._max_messages_per_run)
            if envelopes:
                return envelopes
        return [mailbox.pop()]
