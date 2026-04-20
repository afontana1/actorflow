from __future__ import annotations

import json
from collections import deque
from pathlib import Path
from typing import Any, Iterable

from actorflow.core.message import MessageEnvelope
from actorflow.exceptions import MailboxEmptyError
from actorflow.mailbox.base import Mailbox


class DurableMailbox(Mailbox[MessageEnvelope[Any]]):
    """Append/ack file-backed mailbox with periodic compaction."""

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
        self.push_many((msg,))

    def push_many(self, messages: Iterable[MessageEnvelope[Any]]) -> int:
        rows: list[dict[str, Any]] = []
        count = 0
        for msg in messages:
            offset = self._next_offset
            self._next_offset += 1
            self._queue.append((offset, msg))
            rows.append({"op": "enqueue", "offset": offset, "envelope": self._encode_envelope(msg)})
            count += 1
        if rows:
            self._append_rows(rows)
        return count

    def pop(self) -> MessageEnvelope[Any]:
        items = self.pop_many(1)
        if not items:
            raise MailboxEmptyError("durable mailbox is empty")
        return items[0]

    def pop_many(self, max_items: int) -> list[MessageEnvelope[Any]]:
        if max_items <= 0 or not self._queue:
            return []
        drained: list[tuple[int, MessageEnvelope[Any]]] = []
        while self._queue and len(drained) < max_items:
            drained.append(self._queue.popleft())
        self.ack_many(offset for offset, _ in drained)
        return [message for _, message in drained]

    def ack_many(self, offsets: Iterable[int]) -> int:
        rows: list[dict[str, Any]] = []
        count = 0
        for offset in offsets:
            rows.append({"op": "ack", "offset": int(offset)})
            count += 1
        if rows:
            self._append_rows(rows)
            self._acked_since_compaction += count
            if self._should_compact():
                self.compact()
        return count

    def is_empty(self) -> bool:
        return not self._queue

    def size(self) -> int:
        return len(self._queue)

    def replay(self) -> tuple[MessageEnvelope[Any], ...]:
        return tuple(message for _, message in self._queue)

    def compact(self) -> None:
        rows = [json.dumps({"op": "enqueue", "offset": offset, "envelope": self._encode_envelope(message)}, sort_keys=True) for offset, message in self._queue]
        self._path.write_text("\n".join(rows) + ("\n" if rows else ""), encoding="utf-8")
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

    def _append_rows(self, rows: Iterable[dict[str, Any]]) -> None:
        lines = [json.dumps(row, sort_keys=True) for row in rows]
        if not lines:
            return
        with self._path.open('a', encoding='utf-8') as fh:
            fh.write('\n'.join(lines) + '\n')
        self._log_entries += len(lines)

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
