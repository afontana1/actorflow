from collections import deque
from typing import Deque, Generic, TypeVar

from actorflow.exceptions import MailboxEmptyError

T = TypeVar("T")


class FifoMailbox(Generic[T]):
    def __init__(self) -> None:
        self._items: Deque[T] = deque()

    def push(self, msg: T) -> None:
        self._items.append(msg)

    def pop(self) -> T:
        if not self._items:
            raise MailboxEmptyError("mailbox is empty")
        return self._items.popleft()

    def is_empty(self) -> bool:
        return not self._items

    def size(self) -> int:
        return len(self._items)
