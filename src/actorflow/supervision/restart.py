from __future__ import annotations

import inspect
from typing import Any

from actorflow.runtime.cell import ActorCell


class RestartManager:
    async def restart(self, cell: ActorCell) -> None:
        old_actor = cell.actor
        if hasattr(old_actor, "on_stop"):
            await old_actor.on_stop(cell.context)
        cell.actor = cell.actor_factory()
        cell.restart_count += 1
        cell.processing = False
        await self._recover_state(cell)
        if hasattr(cell.actor, "on_start"):
            await cell.actor.on_start(cell.context)

    async def _recover_state(self, cell: ActorCell) -> None:
        snapshot = None
        if cell.snapshot_store is not None:
            snapshot = await cell.snapshot_store.latest(cell.ref.actor_id)
            if snapshot is not None:
                await self._apply_snapshot(cell.actor, snapshot)
        if cell.event_store is not None:
            stream = self._event_stream_name(cell)
            from_sequence = 1
            if snapshot is not None:
                from_sequence = int(snapshot.metadata.get("event_sequence", 0)) + 1
            events = await cell.event_store.load_stream(stream, from_sequence=from_sequence)
            for event in events:
                await self._apply_event(cell.actor, event)
        if hasattr(cell.actor, 'on_recover'):
            maybe = cell.actor.on_recover(cell.context, snapshot)
            if inspect.isawaitable(maybe):
                await maybe

    def _event_stream_name(self, cell: ActorCell) -> str:
        actor = cell.actor
        if hasattr(actor, 'event_stream_name'):
            value = actor.event_stream_name
            return value() if callable(value) else str(value)
        return cell.ref.actor_id

    async def _apply_snapshot(self, actor: Any, snapshot: Any) -> None:
        if hasattr(actor, 'load_snapshot_state'):
            maybe = actor.load_snapshot_state(dict(snapshot.state), snapshot)
            if inspect.isawaitable(maybe):
                await maybe
            return
        if hasattr(actor, 'state'):
            actor.state = dict(snapshot.state)

    async def _apply_event(self, actor: Any, event: Any) -> None:
        if hasattr(actor, 'apply_event_record'):
            maybe = actor.apply_event_record(event)
            if inspect.isawaitable(maybe):
                await maybe
            return
        if hasattr(actor, 'apply_event'):
            maybe = actor.apply_event(event.event_type, dict(event.payload), event)
            if inspect.isawaitable(maybe):
                await maybe
