from pathlib import Path
root = Path('/mnt/data/work/actorflow_repo')

def write(rel, content):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding='utf-8')

# exceptions.py
write('src/actorflow/exceptions.py', '''class ActorflowError(Exception):
    """Base exception for the package."""


class ActorNotFoundError(ActorflowError):
    """Raised when an actor reference is unknown to the registry."""


class MailboxEmptyError(ActorflowError):
    """Raised when a mailbox pop is attempted on an empty mailbox."""


class MailboxFullError(ActorflowError):
    """Raised when a bounded mailbox cannot accept another message."""


class InvalidTransitionError(ActorflowError):
    """Raised when an FSM transition is invalid."""


class ActorProcessingError(ActorflowError):
    """Raised when actor message handling fails."""

    def __init__(self, actor_id: str, envelope, cause: Exception) -> None:
        super().__init__(f"actor {actor_id!r} failed while handling {getattr(envelope, 'message_type', '<unknown>')!r}: {cause}")
        self.actor_id = actor_id
        self.envelope = envelope
        self.cause = cause


class TransportDuplicateError(ActorflowError):
    """Raised when a remote message is detected as a duplicate."""


class RemoteDeliveryError(ActorflowError):
    """Raised when a remote delivery cannot be completed after retries."""
''')

# runtime/cell.py
write('src/actorflow/runtime/cell.py', '''from dataclasses import dataclass, field
from typing import Any, Callable

from actorflow.core.actor import Actor
from actorflow.core.context import ActorContext
from actorflow.core.ref import ActorRef
from actorflow.mailbox.base import Mailbox
from actorflow.state.base import EventStore, SnapshotStore


@dataclass(slots=True)
class ActorCell:
    ref: ActorRef
    actor: Actor
    context: ActorContext
    mailbox: Mailbox[Any]
    actor_factory: Callable[[], Actor] = field(repr=False, default=lambda: None)  # type: ignore[return-value]
    processing: bool = False
    topics: set[str] = field(default_factory=set)
    restart_count: int = 0
    snapshot_store: SnapshotStore | None = None
    event_store: EventStore | None = None
''')

# state/base.py
write('src/actorflow/state/base.py', '''from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Protocol


@dataclass(frozen=True, slots=True)
class SnapshotRecord:
    actor_id: str
    version: int
    state: Mapping[str, Any]
    metadata: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class EventRecord:
    stream: str
    sequence: int
    event_type: str
    payload: Mapping[str, Any]
    metadata: Mapping[str, Any]


class SnapshotStore(Protocol):
    async def save(self, snapshot: SnapshotRecord) -> None: ...
    async def latest(self, actor_id: str) -> SnapshotRecord | None: ...
    async def history(self, actor_id: str) -> tuple[SnapshotRecord, ...]: ...


class EventStore(Protocol):
    async def append(self, stream: str, event_type: str, payload: Mapping[str, Any], *, metadata: Mapping[str, Any] | None = None) -> EventRecord: ...
    async def load_stream(self, stream: str, *, from_sequence: int = 1) -> tuple[EventRecord, ...]: ...
    async def latest_sequence(self, stream: str) -> int: ...
''')

# core/context.py
write('src/actorflow/core/context.py', '''from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.state.base import SnapshotRecord


@dataclass(slots=True)
class ActorContext:
    system: Any
    self_ref: ActorRef
    current_message: MessageEnvelope[Any] | None = None

    async def send(self, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        await self.system.send(to, msg)

    async def publish(self, topic: str, msg: MessageEnvelope[Any]) -> None:
        await self.system.publish(topic, msg)

    async def subscribe(self, topic: str) -> None:
        await self.system.subscribe(topic, self.self_ref)

    async def send_after(self, delay_seconds: float, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        await self.system.send_after(delay_seconds, to, msg)

    async def schedule_timeout(self, delay_seconds: float, message_type: str = 'Timeout', payload: Any = None) -> None:
        await self.send_after(delay_seconds, self.self_ref, MessageEnvelope.make(payload=payload, message_type=message_type))

    async def save_snapshot(self, state: Mapping[str, Any], *, version: int = 1, metadata: Mapping[str, Any] | None = None) -> None:
        await self.system.save_actor_snapshot(self.self_ref, state, version=version, metadata=metadata)

    async def load_latest_snapshot(self) -> SnapshotRecord | None:
        return await self.system.load_actor_snapshot(self.self_ref)

    async def append_event(self, event_type: str, payload: Mapping[str, Any], *, stream: str | None = None, metadata: Mapping[str, Any] | None = None):
        return await self.system.append_actor_event(self.self_ref, event_type, payload, stream=stream, metadata=metadata)

    async def load_events(self, *, stream: str | None = None, from_sequence: int = 1):
        return await self.system.load_actor_events(self.self_ref, stream=stream, from_sequence=from_sequence)
''')

# supervision/restart.py
write('src/actorflow/supervision/restart.py', '''from __future__ import annotations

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
''')

# mailbox/durable.py
write('src/actorflow/mailbox/durable.py', '''from __future__ import annotations

import json
from collections import deque
from pathlib import Path
from typing import Any

from actorflow.core.message import MessageEnvelope
from actorflow.exceptions import MailboxEmptyError
from actorflow.mailbox.base import Mailbox


class DurableMailbox(Mailbox[MessageEnvelope[Any]]):
    """Append/ack file-backed mailbox with periodic compaction.

    Log rows are written as JSON lines with `enqueue` and `ack` operations.
    The in-memory queue mirrors currently unacked messages while the log provides
    crash recovery and replay. When log amplification gets too high, the file is
    compacted to contain only currently pending enqueue rows.
    """

    def __init__(self, path: str | Path, *, compact_threshold: int = 128) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._compact_threshold = compact_threshold
        self._queue: deque[tuple[int, MessageEnvelope[Any]]] = deque()
        self._next_offset = 1
        self._log_entries = 0
        self._acked_since_compaction = 0
        self._load()

    def push(self, msg: MessageEnvelope[Any]) -> None:
        offset = self._next_offset
        self._next_offset += 1
        self._queue.append((offset, msg))
        self._append_row({"op": "enqueue", "offset": offset, "envelope": self._encode_envelope(msg)})

    def pop(self) -> MessageEnvelope[Any]:
        if not self._queue:
            raise MailboxEmptyError("durable mailbox is empty")
        offset, msg = self._queue.popleft()
        self._append_row({"op": "ack", "offset": offset})
        self._acked_since_compaction += 1
        if self._should_compact():
            self.compact()
        return msg

    def is_empty(self) -> bool:
        return not self._queue

    def size(self) -> int:
        return len(self._queue)

    def replay(self) -> tuple[MessageEnvelope[Any], ...]:
        return tuple(message for _, message in self._queue)

    def compact(self) -> None:
        rows = [json.dumps({"op": "enqueue", "offset": offset, "envelope": self._encode_envelope(message)}, sort_keys=True) for offset, message in self._queue]
        payload = ("\n".join(rows) + ("\n" if rows else ""))
        self._path.write_text(payload, encoding="utf-8")
        self._log_entries = len(rows)
        self._acked_since_compaction = 0

    def _should_compact(self) -> bool:
        return self._log_entries >= self._compact_threshold and self._acked_since_compaction >= max(1, self._compact_threshold // 2)

    def _load(self) -> None:
        if not self._path.exists():
            return
        text = self._path.read_text(encoding="utf-8").strip()
        if not text:
            return
        if text.startswith('['):
            # backward compatibility with older list-of-envelopes format
            data = json.loads(text)
            for item in data:
                self._queue.append((self._next_offset, self._decode_envelope(item)))
                self._next_offset += 1
            self.compact()
            return
        pending: dict[int, MessageEnvelope[Any]] = {}
        order: list[int] = []
        for line in text.splitlines():
            row = json.loads(line)
            self._log_entries += 1
            offset = int(row['offset'])
            self._next_offset = max(self._next_offset, offset + 1)
            if row['op'] == 'enqueue':
                pending[offset] = self._decode_envelope(row['envelope'])
                order.append(offset)
            elif row['op'] == 'ack':
                pending.pop(offset, None)
        self._queue = deque((offset, pending[offset]) for offset in order if offset in pending)

    def _append_row(self, row: dict[str, Any]) -> None:
        with self._path.open('a', encoding='utf-8') as fh:
            fh.write(json.dumps(row, sort_keys=True) + '\n')
        self._log_entries += 1

    def _encode_envelope(self, envelope: MessageEnvelope[Any]) -> dict[str, Any]:
        return {
            'message_id': envelope.message_id,
            'message_type': envelope.message_type,
            'payload': envelope.payload,
            'sender': envelope.sender,
            'recipient': envelope.recipient,
            'correlation_id': envelope.correlation_id,
            'causation_id': envelope.causation_id,
            'reply_to': envelope.reply_to,
            'priority': envelope.priority,
            'timestamp_ns': envelope.timestamp_ns,
            'headers': dict(envelope.headers),
        }

    def _decode_envelope(self, payload: dict[str, Any]) -> MessageEnvelope[Any]:
        return MessageEnvelope(
            message_id=payload['message_id'],
            message_type=payload['message_type'],
            payload=payload.get('payload'),
            sender=payload.get('sender'),
            recipient=payload.get('recipient'),
            correlation_id=payload.get('correlation_id'),
            causation_id=payload.get('causation_id'),
            reply_to=payload.get('reply_to'),
            priority=payload.get('priority', 0),
            timestamp_ns=payload.get('timestamp_ns', 0),
            headers=payload.get('headers', {}),
        )
''')

# transport/base.py
write('src/actorflow/transport/base.py', '''from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope


class TransportError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    accepted: bool
    transport: str
    details: dict[str, Any] | None = None
    acknowledged: bool = False
    duplicate: bool = False
    attempts: int = 1
    ack_id: str | None = None


class Transport(Protocol):
    name: str

    async def start(self, system: Any) -> None: ...
    async def stop(self, system: Any) -> None: ...
    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult: ...


class BaseTransport:
    name = 'base'

    async def start(self, system: Any) -> None:
        return None

    async def stop(self, system: Any) -> None:
        return None

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class OutboundTransportMessage:
    to: ActorRef
    envelope: SerializedEnvelope
    sender_node_id: str | None = None
''')

# transport/local.py
write('src/actorflow/transport/local.py', '''from __future__ import annotations

import asyncio
from typing import Any

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult, TransportError


class InMemoryTransportHub:
    def __init__(self) -> None:
        self._systems: dict[str, Any] = {}

    def register(self, node_id: str, system: Any) -> None:
        self._systems[node_id] = system

    def unregister(self, node_id: str) -> None:
        self._systems.pop(node_id, None)

    def get(self, node_id: str) -> Any:
        try:
            return self._systems[node_id]
        except KeyError as exc:
            raise TransportError(f"unknown remote node: {node_id}") from exc


class LocalTransport(BaseTransport):
    name = 'local'

    def __init__(self, *, hub: InMemoryTransportHub | None = None, serializers: SerializerRegistry | None = None, max_retries: int = 0, retry_delay_seconds: float = 0.0) -> None:
        self._hub = hub or InMemoryTransportHub()
        self._serializers = serializers or SerializerRegistry()
        self._max_retries = max_retries
        self._retry_delay_seconds = retry_delay_seconds

    @property
    def hub(self) -> InMemoryTransportHub:
        return self._hub

    async def start(self, system: Any) -> None:
        if system.node_id is not None:
            self._hub.register(system.node_id, system)

    async def stop(self, system: Any) -> None:
        if system.node_id is not None:
            self._hub.unregister(system.node_id)

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        if to.node_id is None:
            raise TransportError('local transport requires a remote ActorRef with node_id')
        last_exc: Exception | None = None
        for attempt in range(1, self._max_retries + 2):
            try:
                target = self._hub.get(to.node_id)
                serialized = self._serializers.encode(message)
                result = await target.receive_remote_message(serialized, to)
                return DeliveryResult(
                    accepted=result.accepted,
                    transport=self.name,
                    details={'node_id': to.node_id, **(result.details or {})},
                    acknowledged=result.acknowledged,
                    duplicate=result.duplicate,
                    attempts=attempt,
                    ack_id=result.ack_id,
                )
            except Exception as exc:
                last_exc = exc
                if attempt > self._max_retries:
                    break
                if self._retry_delay_seconds > 0:
                    await asyncio.sleep(self._retry_delay_seconds)
        raise TransportError(f'remote delivery failed after {self._max_retries + 1} attempts') from last_exc
''')

# transport/http.py
write('src/actorflow/transport/http.py', '''from __future__ import annotations

import asyncio
import json
from typing import Any, Awaitable, Callable
from urllib import request

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult

HttpSender = Callable[[str, bytes, dict[str, str]], Awaitable[bytes | dict[str, Any] | None] | bytes | dict[str, Any] | None]


class HttpTransport(BaseTransport):
    name = 'http'

    def __init__(self, *, endpoint_resolver: Callable[[ActorRef], str], sender: HttpSender | None = None, serializers: SerializerRegistry | None = None) -> None:
        self._endpoint_resolver = endpoint_resolver
        self._sender = sender
        self._serializers = serializers or SerializerRegistry()

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        encoded = self._serializers.encode(message)
        endpoint = self._endpoint_resolver(to)
        headers = {
            'content-type': 'application/json',
            'x-actorflow-serializer': encoded.serializer,
            'x-actorflow-schema-version': str(encoded.schema_version),
            'x-actorflow-actor-id': to.actor_id,
        }
        ack_payload = None
        if self._sender is not None:
            maybe = self._sender(endpoint, encoded.payload, headers)
            ack_payload = await maybe if asyncio.iscoroutine(maybe) else maybe
        else:
            ack_payload = await asyncio.to_thread(self._post, endpoint, encoded.payload, headers)
        details = {'endpoint': endpoint}
        acknowledged = False
        duplicate = False
        ack_id = None
        if isinstance(ack_payload, bytes):
            ack_payload = json.loads(ack_payload.decode('utf-8'))
        if isinstance(ack_payload, dict):
            details.update(ack_payload.get('details', {}))
            acknowledged = bool(ack_payload.get('acknowledged', False))
            duplicate = bool(ack_payload.get('duplicate', False))
            ack_id = ack_payload.get('ack_id')
        return DeliveryResult(accepted=True, transport=self.name, details=details, acknowledged=acknowledged, duplicate=duplicate, ack_id=ack_id)

    @staticmethod
    def _post(endpoint: str, payload: bytes, headers: dict[str, str]) -> bytes:
        req = request.Request(endpoint, data=payload, headers=headers, method='POST')
        with request.urlopen(req, timeout=5) as resp:  # pragma: no cover
            return resp.read()


class HttpTransportServerAdapter:
    def __init__(self, *, serializers: SerializerRegistry | None = None) -> None:
        self._serializers = serializers or SerializerRegistry()

    async def receive(self, system: Any, actor_id: str, serializer_name: str, schema_version: int, payload: bytes):
        encoded = SerializedEnvelope(serializer=serializer_name, schema_version=schema_version, payload=payload)
        return await system.receive_remote_message(encoded, ActorRef(actor_id))
''')

# transport/redis.py
write('src/actorflow/transport/redis.py', '''from __future__ import annotations

import json
from typing import Any, Awaitable, Callable

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult

RedisPublisher = Callable[[str, bytes], Awaitable[None] | None]


class RedisTransport(BaseTransport):
    name = 'redis'

    def __init__(self, *, channel_prefix: str = 'actorflow', publisher: RedisPublisher | None = None, serializers: SerializerRegistry | None = None) -> None:
        self._channel_prefix = channel_prefix
        self._publisher = publisher
        self._serializers = serializers or SerializerRegistry()

    def channel_for(self, ref: ActorRef) -> str:
        node = ref.node_id or 'local'
        return f'{self._channel_prefix}:{node}:{ref.actor_id}'

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        encoded = self._serializers.encode(message)
        channel = self.channel_for(to)
        if self._publisher is None:
            raise RuntimeError('RedisTransport requires an async or sync publisher callback')
        maybe = self._publisher(channel, encoded.payload)
        if hasattr(maybe, '__await__'):
            await maybe  # type: ignore[misc]
        return DeliveryResult(accepted=True, transport=self.name, details={'channel': channel})

    async def consume(self, system: Any, actor_id: str, serializer_name: str, schema_version: int, payload: bytes):
        encoded = SerializedEnvelope(serializer=serializer_name, schema_version=schema_version, payload=payload)
        return await system.receive_remote_message(encoded, ActorRef(actor_id))
''')

# transport/kafka.py
write('src/actorflow/transport/kafka.py', '''from __future__ import annotations

import json
from typing import Any, Awaitable, Callable

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult

KafkaProducer = Callable[[str, bytes, bytes | None], Awaitable[None] | None]


class KafkaTransport(BaseTransport):
    name = 'kafka'

    def __init__(self, *, topic_prefix: str = 'actorflow', producer: KafkaProducer | None = None, serializers: SerializerRegistry | None = None) -> None:
        self._topic_prefix = topic_prefix
        self._producer = producer
        self._serializers = serializers or SerializerRegistry()

    def topic_for(self, ref: ActorRef) -> str:
        node = ref.node_id or 'local'
        return f'{self._topic_prefix}.{node}'

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        encoded = self._serializers.encode(message)
        topic = self.topic_for(to)
        if self._producer is None:
            raise RuntimeError('KafkaTransport requires a producer callback')
        key = to.actor_id.encode('utf-8')
        maybe = self._producer(topic, encoded.payload, key)
        if hasattr(maybe, '__await__'):
            await maybe  # type: ignore[misc]
        return DeliveryResult(accepted=True, transport=self.name, details={'topic': topic, 'key': to.actor_id})

    async def consume(self, system: Any, actor_id: str, serializer_name: str, schema_version: int, payload: bytes):
        encoded = SerializedEnvelope(serializer=serializer_name, schema_version=schema_version, payload=payload)
        return await system.receive_remote_message(encoded, ActorRef(actor_id))
''')

# runtime/system.py
write('src/actorflow/runtime/system.py', '''from __future__ import annotations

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
''')

# tests
write('tests/integration/test_recovery_and_distributed_guarantees.py', '''from __future__ import annotations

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
        supervisor=OneForOneSupervisorStrategy(default='restart', max_restarts=2, backoff=ExponentialBackoff(base_seconds=0.0)),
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
    envelope = system.serializers.encode(MessageEnvelope.make({'x': 1}, message_type='Evt'))

    redis = RedisTransport(publisher=lambda c, p: None, serializers=system.serializers)
    kafka = KafkaTransport(producer=lambda t, p, k: None, serializers=system.serializers)

    redis_result = await redis.consume(system, ref.actor_id, envelope.serializer, envelope.schema_version, envelope.payload)
    kafka_result = await kafka.consume(system, ref.actor_id, envelope.serializer, envelope.schema_version, envelope.payload)

    assert redis_result.acknowledged is True
    assert kafka_result.acknowledged is True
    assert values == [{'x': 1}, {'x': 1}]
''')

# docs update concise
readme = (root/'README.md').read_text(encoding='utf-8')
if 'Recovery and delivery hardening' not in readme:
    readme += '\n\n## Recovery and delivery hardening\n\nThis pass adds three major improvements:\n- supervised actor restart can now restore snapshot state and replay events\n- durable mailboxes use append/ack JSONL logs with compaction\n- remote delivery now returns acknowledgments, detects duplicates, and exposes consumer helpers for HTTP/Redis/Kafka adapters\n'
(root/'README.md').write_text(readme, encoding='utf-8')

workflow = (root/'docs/production-hardening.md').read_text(encoding='utf-8')
if 'Recovery and delivery hardening' not in workflow:
    workflow += '\n\n## Recovery and delivery hardening\n\n### Restart recovery\nActors can now recover state during supervised restart by combining:\n- latest snapshots from a snapshot store\n- event replay from an event store after the snapshot sequence\n\nActors opt in via duck-typed hooks such as `load_snapshot_state(...)` and `apply_event(...)`.\n\n### Durable mailbox internals\nThe durable mailbox now uses an append/ack JSONL log. This improves write behavior and supports compaction instead of rewriting the full queue after every mutation.\n\n### Distributed guarantees\nRemote delivery surfaces acknowledgments and duplicate detection. The in-memory local transport supports retry attempts, and the HTTP/Redis/Kafka adapters expose consume/receive hooks that feed inbound serialized envelopes into the runtime.\n'
(root/'docs/production-hardening.md').write_text(workflow, encoding='utf-8')
