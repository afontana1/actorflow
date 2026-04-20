from __future__ import annotations

from collections import deque
from typing import Deque, Generic, Literal, TypeVar

from actorflow.exceptions import MailboxEmptyError, MailboxFullError

T = TypeVar("T")
OverflowPolicy = Literal["reject", "drop_oldest", "drop_newest"]


class BoundedMailbox(Generic[T]):
    """A bounded FIFO mailbox with explicit overflow semantics."""

    def __init__(self, maxsize: int, *, overflow_policy: OverflowPolicy = "reject") -> None:
        if maxsize <= 0:
            raise ValueError("maxsize must be greater than zero")
        self._maxsize = maxsize
        self._overflow_policy = overflow_policy
        self._items: Deque[T] = deque()
        self.dropped_count = 0

    @property
    def maxsize(self) -> int:
        return self._maxsize

    @property
    def overflow_policy(self) -> OverflowPolicy:
        return self._overflow_policy

    def push(self, msg: T) -> None:
        if len(self._items) < self._maxsize:
            self._items.append(msg)
            return

        if self._overflow_policy == "drop_oldest":
            self._items.popleft()
            self._items.append(msg)
            self.dropped_count += 1
            return
        if self._overflow_policy == "drop_newest":
            self.dropped_count += 1
            return
        raise MailboxFullError(f"mailbox is full (maxsize={self._maxsize})")

    def pop(self) -> T:
        if not self._items:
            raise MailboxEmptyError("mailbox is empty")
        return self._items.popleft()

    def is_empty(self) -> bool:
        return not self._items

    def size(self) -> int:
        return len(self._items)
