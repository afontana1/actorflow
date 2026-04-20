from __future__ import annotations

import asyncio
import inspect
import uuid
from collections import deque
from typing import Any, Callable, Mapping

from actorflow.core.actor import Actor
from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.exceptions import ActorNotFoundError, ActorProcessingError, MailboxFullError
from actorflow.mailbox.base import Mailbox
from actorflow.mailbox.fifo import FifoMailbox
from actorflow.observability.events import EventStream, RuntimeEvent
from actorflow.patterns.middleware import Middleware, MiddlewareChain
from actorflow.patterns.observer import ObserverRegistry
from actorflow.runtime.cell import ActorCell
from actorflow.runtime.dispatcher import Dispatcher
from actorflow.runtime.registry import InMemoryRegistry
from actorflow.runtime.scheduler import FairScheduler, Scheduler, SchedulingHint
from actorflow.runtime.timers import TimerScheduler
from actorflow.serialization.base import SerializedEnvelope
from actorflow.serialization.registry import SerializerRegistry
from actorflow.state.base import EventRecord, EventStore, SnapshotRecord, SnapshotStore
from actorflow.supervision.base import FailureContext
from actorflow.supervision.deadletter import DeadLetterQueue
from actorflow.supervision.restart import RestartManager
from actorflow.supervision.strategy import OneForOneSupervisorStrategy, SupervisorStrategy
from actorflow.supervision.tree import SupervisionTree
from actorflow.transport.base import DeliveryResult, Transport
from actorflow.transport.local import LocalTransport

MailboxFactory = Callable[[], Mailbox[Any]]


class ActorSystem:
    def __init__(
        self,
        *,
        node_id: str | None = None,
        scheduler: Scheduler | None = None,
        supervisor: SupervisorStrategy | None = None,
        mailbox_factory: MailboxFactory | None = None,
        dispatcher: Dispatcher | None = None,
        middleware: list[Middleware] | None = None,
        max_messages_per_run: int = 1,
        auto_drain: bool = True,
        transports: dict[str, Transport] | None = None,
        serializers: SerializerRegistry | None = None,
        snapshot_store: SnapshotStore | None = None,
        event_store: EventStore | None = None,
        remote_dedupe_max: int = 2048,
    ) -> None:
        self._registry = InMemoryRegistry()
        self._scheduler = scheduler or FairScheduler()
        middleware_chain = dispatcher.middleware_chain if dispatcher is not None else MiddlewareChain(middleware)
        self._dispatcher = dispatcher or Dispatcher(max_messages_per_run=max_messages_per_run, middleware_chain=middleware_chain)
        self._topics = ObserverRegistry()
        self._supervisor = supervisor or OneForOneSupervisorStrategy()
        self._tree = SupervisionTree()
        self._dead_letters = DeadLetterQueue()
        self._restart_manager = RestartManager()
        self._timers = TimerScheduler(self)
        self._default_mailbox_factory = mailbox_factory or FifoMailbox
        self._draining = False
        self._auto_drain = auto_drain
        self._event_stream = EventStream()
        self._node_id = node_id
        self._serializers = serializers or SerializerRegistry()
        self._transports: dict[str, Transport] = dict(transports or {})
        self._snapshot_store = snapshot_store
        self._event_store = event_store
        self._remote_dedupe_max = remote_dedupe_max
        self._remote_seen: set[str] = set()
        self._remote_seen_order: deque[str] = deque()
        if self._node_id is not None and 'local' not in self._transports:
            self._transports['local'] = LocalTransport(serializers=self._serializers)

    @property
    def node_id(self) -> str | None:
        return self._node_id

    @property
    def serializers(self) -> SerializerRegistry:
        return self._serializers

    async def start(self) -> None:
        for transport in self._transports.values():
            await transport.start(self)

    async def spawn(
        self,
        actor: Actor,
        *,
        name: str | None = None,
        parent: ActorRef | None = None,
        actor_factory: Callable[[], Actor] | None = None,
        mailbox_factory: MailboxFactory | None = None,
        mailbox: Mailbox[Any] | None = None,
    ) -> ActorRef:
        ref = ActorRef(name or str(uuid.uuid4()), node_id=self._node_id)
        ctx = ActorContext(system=self, self_ref=ref)
        factory = actor_factory or self._infer_actor_factory(actor)
        actor_mailbox = mailbox or (mailbox_factory or self._default_mailbox_factory)()
        cell = ActorCell(ref=ref, actor=actor, context=ctx, mailbox=actor_mailbox, actor_factory=factory, snapshot_store=self._snapshot_store, event_store=self._event_store)
        self._registry.add(cell)
        self._tree.add(ref, parent)
        self._event_stream.emit(self.make_runtime_event('actor.spawned', actor_id=ref.actor_id))
        if hasattr(actor, 'on_start'):
            await actor.on_start(ctx)
        return ref

    async def stop(self, ref: ActorRef) -> None:
        try:
            cell = self._registry.get(ref)
        except ActorNotFoundError:
            return
        if hasattr(cell.actor, 'on_stop'):
            await cell.actor.on_stop(cell.context)
        for topic in list(cell.topics):
            self._topics.unsubscribe(topic, ref)
        self._tree.remove(ref)
        self._registry.remove(ref)
        self._event_stream.emit(self.make_runtime_event('actor.stopped', actor_id=ref.actor_id))

    async def shutdown(self) -> None:
        await self._timers.close()
        for ref in list(self._registry.all_refs()):
            await self.stop(ref)
        for transport in self._transports.values():
            await transport.stop(self)

    def remote_ref(self, actor_id: str, *, node_id: str, transport: str = 'local') -> ActorRef:
        return ActorRef(actor_id=actor_id, node_id=node_id, transport=transport)

    def register_transport(self, name: str, transport: Transport) -> None:
        self._transports[name] = transport

    async def save_actor_snapshot(self, ref: ActorRef, state: Mapping[str, Any], *, version: int = 1, metadata: Mapping[str, Any] | None = None) -> None:
        if self._snapshot_store is None:
            return
        await self._snapshot_store.save(SnapshotRecord(actor_id=ref.actor_id, version=version, state=dict(state), metadata=dict(metadata or {})))

    async def load_actor_snapshot(self, ref: ActorRef) -> SnapshotRecord | None:
        if self._snapshot_store is None:
            return None
        return await self._snapshot_store.latest(ref.actor_id)

    async def append_actor_event(self, ref: ActorRef, event_type: str, payload: Mapping[str, Any], *, stream: str | None = None, metadata: Mapping[str, Any] | None = None) -> EventRecord | None:
        if self._event_store is None:
            return None
        return await self._event_store.append(stream or ref.actor_id, event_type, dict(payload), metadata=dict(metadata or {}))

    async def load_actor_events(self, ref: ActorRef, *, stream: str | None = None, from_sequence: int = 1) -> tuple[EventRecord, ...]:
        if self._event_store is None:
            return ()
        return await self._event_store.load_stream(stream or ref.actor_id, from_sequence=from_sequence)

    async def send(self, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        if to.is_remote_for(self._node_id):
            await self._send_remote(to, msg)
            return
        try:
            cell = self._registry.get(to)
        except ActorNotFoundError:
            self._dead_letters.add_dead_letter(to.actor_id, msg, 'actor-not-found')
            self._event_stream.emit(self.make_runtime_event('message.dead_letter', actor_id=to.actor_id, message=msg, details={'reason': 'actor-not-found'}))
            return
        local_msg = MessageEnvelope(
            message_id=msg.message_id,
            message_type=msg.message_type,
            payload=msg.payload,
            sender=msg.sender,
            recipient=to.actor_id,
            correlation_id=msg.correlation_id,
            causation_id=msg.causation_id,
            reply_to=msg.reply_to,
            priority=msg.priority,
            timestamp_ns=msg.timestamp_ns,
            headers=msg.headers,
        )
        try:
            cell.mailbox.push(local_msg)
        except MailboxFullError:
            self._dead_letters.add_dead_letter(to.actor_id, msg, 'mailbox-full')
            self._event_stream.emit(self.make_runtime_event('message.dead_letter', actor_id=to.actor_id, message=msg, details={'reason': 'mailbox-full'}))
            return
        self._event_stream.emit(self.make_runtime_event('message.enqueued', actor_id=to.actor_id, message=local_msg))
        self._scheduler.mark_runnable(to, hint=SchedulingHint(priority=msg.priority))
        if self._auto_drain:
            await self.drain()

    async def _send_remote(self, to: ActorRef, msg: MessageEnvelope[Any]) -> DeliveryResult | None:
        transport_name = to.transport or 'local'
        transport = self._transports.get(transport_name)
        if transport is None:
            self._dead_letters.add_dead_letter(str(to), msg, f'transport-not-found:{transport_name}')
            self._event_stream.emit(self.make_runtime_event('message.dead_letter', actor_id=to.actor_id, message=msg, details={'reason': f'transport-not-found:{transport_name}'}))
            return None
        result = await transport.send(self, to, msg)
        self._event_stream.emit(self.make_runtime_event('message.sent_remote', actor_id=to.actor_id, message=msg, details={'transport': transport_name, 'acknowledged': result.acknowledged, 'duplicate': result.duplicate, 'attempts': result.attempts, **(result.details or {})}))
        return result

    async def receive_remote_message(self, encoded: SerializedEnvelope, to: ActorRef) -> DeliveryResult:
        msg = self._serializers.decode(encoded)
        if not isinstance(msg, MessageEnvelope):
            raise TypeError('remote payload was not a MessageEnvelope')
        if msg.message_id in self._remote_seen:
            self._event_stream.emit(self.make_runtime_event('message.remote_duplicate', actor_id=to.actor_id, message=msg))
            return DeliveryResult(accepted=True, transport=to.transport or 'remote', acknowledged=True, duplicate=True, ack_id=msg.message_id, details={'actor_id': to.actor_id})
        self._remember_remote(msg.message_id)
        await self.send(ActorRef(to.actor_id, node_id=self._node_id), msg)
        return DeliveryResult(accepted=True, transport=to.transport or 'remote', acknowledged=True, duplicate=False, ack_id=msg.message_id, details={'actor_id': to.actor_id})

    def _remember_remote(self, message_id: str) -> None:
        if message_id in self._remote_seen:
            return
        self._remote_seen.add(message_id)
        self._remote_seen_order.append(message_id)
        while len(self._remote_seen_order) > self._remote_dedupe_max:
            oldest = self._remote_seen_order.popleft()
            self._remote_seen.discard(oldest)

    async def send_after(self, delay_seconds: float, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        self._event_stream.emit(self.make_runtime_event('message.delayed', actor_id=to.actor_id, message=msg, details={'delay_seconds': delay_seconds}))
        self._timers.schedule(delay_seconds, to, msg)

    async def subscribe(self, topic: str, ref: ActorRef) -> None:
        self._topics.subscribe(topic, ref)
        self._registry.get(ref).topics.add(topic)
        self._event_stream.emit(self.make_runtime_event('topic.subscribed', actor_id=ref.actor_id, details={'topic': topic}))

    async def publish(self, topic: str, msg: MessageEnvelope[Any]) -> None:
        self._event_stream.emit(self.make_runtime_event('topic.published', message=msg, details={'topic': topic}))
        for ref in self._topics.subscribers(topic):
            await self.send(ref, msg)

    async def drain(self) -> None:
        if self._draining:
            return
        self._draining = True
        try:
            while True:
                ref = await self._scheduler.next_runnable()
                if ref is None:
                    break
                try:
                    cell = self._registry.get(ref)
                except ActorNotFoundError:
                    continue
                try:
                    has_more = await self._dispatcher.dispatch_once(cell)
                except ActorProcessingError as exc:
                    has_more = False
                    await self._handle_processing_failure(cell, exc)
                if has_more and self._registry.contains(ref):
                    self._scheduler.mark_runnable(ref)
                await asyncio.sleep(0)
        finally:
            self._draining = False


    @property
    def registry(self) -> InMemoryRegistry:
        return self._registry

    @property
    def dead_letters(self) -> DeadLetterQueue:
        return self._dead_letters

    @property
    def supervision_tree(self) -> SupervisionTree:
        return self._tree

    @property
    def timer_scheduler(self) -> TimerScheduler:
        return self._timers

    @property
    def event_stream(self) -> EventStream:
        return self._event_stream

    def make_runtime_event(
        self,
        event_type: str,
        *,
        actor_id: str | None = None,
        message: MessageEnvelope[Any] | None = None,
        details: dict[str, Any] | None = None,
    ) -> RuntimeEvent:
        return RuntimeEvent(
            event_type=event_type,
            actor_id=actor_id,
            message_id=message.message_id if message is not None else None,
            message_type=message.message_type if message is not None else None,
            details=details or {},
        )

    async def _handle_processing_failure(self, cell: ActorCell, exc: ActorProcessingError) -> None:
        self._event_stream.emit(self.make_runtime_event('message.failed', actor_id=cell.ref.actor_id, message=exc.envelope, details={'error': type(exc.cause).__name__}))
        failure = FailureContext(
            cell=cell,
            error=exc.cause,
            envelope=exc.envelope,
            restart_count=cell.restart_count,
        )
        decision = await self._supervisor.handle_failure(failure)
        if decision.action == 'resume':
            return
        if decision.action == 'restart':
            if decision.delay_seconds > 0:
                await asyncio.sleep(decision.delay_seconds)
            await self._restart_manager.restart(cell)
            self._event_stream.emit(self.make_runtime_event('actor.restarted', actor_id=cell.ref.actor_id, message=exc.envelope))
            if not cell.mailbox.is_empty():
                self._scheduler.mark_runnable(cell.ref)
            return
        if decision.action == 'stop':
            if exc.envelope is not None:
                self._dead_letters.add_dead_letter(cell.ref.actor_id, exc.envelope, decision.reason or 'actor-stopped-after-failure')
            await self.stop(cell.ref)
            return
        parent = self._tree.parent_of(cell.ref)
        if parent is None:
            if exc.envelope is not None:
                self._dead_letters.add_dead_letter(cell.ref.actor_id, exc.envelope, decision.reason or 'escalated-without-parent')
            await self.stop(cell.ref)
            return
        parent_cell = self._registry.get(parent)
        parent_failure = FailureContext(cell=parent_cell, error=exc.cause, envelope=exc.envelope, restart_count=parent_cell.restart_count)
        parent_decision = await self._supervisor.handle_failure(parent_failure)
        if parent_decision.action == 'restart':
            await self._restart_manager.restart(parent_cell)
            self._event_stream.emit(self.make_runtime_event('actor.restarted', actor_id=parent_cell.ref.actor_id, message=exc.envelope))
        elif parent_decision.action == 'resume':
            return
        else:
            if exc.envelope is not None:
                self._dead_letters.add_dead_letter(cell.ref.actor_id, exc.envelope, parent_decision.reason or 'escalated-stop')
            await self.stop(cell.ref)

    @staticmethod
    def _infer_actor_factory(actor: Actor) -> Callable[[], Actor]:
        actor_type = type(actor)
        try:
            signature = inspect.signature(actor_type)
        except (TypeError, ValueError):
            return lambda: actor
        required_params = [
            p for p in signature.parameters.values()
            if p.default is inspect._empty and p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
        ]
        if required_params:
            return lambda: actor
        return actor_type
