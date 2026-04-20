import pytest

from actorflow.core.message import MessageEnvelope
from actorflow.exceptions import MailboxFullError
from actorflow.mailbox.batching import BatchingMailbox
from actorflow.mailbox.bounded import BoundedMailbox
from actorflow.mailbox.priority import PriorityMailbox


def test_priority_mailbox_pops_highest_priority_first() -> None:
    mailbox = PriorityMailbox[MessageEnvelope[str]]()
    mailbox.push(MessageEnvelope.make("low", message_type="value", priority=1))
    mailbox.push(MessageEnvelope.make("high", message_type="value", priority=10))
    mailbox.push(MessageEnvelope.make("mid", message_type="value", priority=5))

    assert mailbox.pop().payload == "high"
    assert mailbox.pop().payload == "mid"
    assert mailbox.pop().payload == "low"


def test_priority_mailbox_preserves_insertion_order_with_equal_priority() -> None:
    mailbox = PriorityMailbox[MessageEnvelope[str]]()
    mailbox.push(MessageEnvelope.make("first", message_type="value", priority=3))
    mailbox.push(MessageEnvelope.make("second", message_type="value", priority=3))

    assert mailbox.pop().payload == "first"
    assert mailbox.pop().payload == "second"


def test_bounded_mailbox_reject_policy_raises_when_full() -> None:
    mailbox = BoundedMailbox[int](maxsize=1)
    mailbox.push(1)

    with pytest.raises(MailboxFullError):
        mailbox.push(2)


def test_bounded_mailbox_drop_oldest_keeps_latest_messages() -> None:
    mailbox = BoundedMailbox[int](maxsize=2, overflow_policy="drop_oldest")
    mailbox.push(1)
    mailbox.push(2)
    mailbox.push(3)

    assert mailbox.pop() == 2
    assert mailbox.pop() == 3
    assert mailbox.dropped_count == 1


def test_bounded_mailbox_drop_newest_ignores_new_message() -> None:
    mailbox = BoundedMailbox[int](maxsize=2, overflow_policy="drop_newest")
    mailbox.push(1)
    mailbox.push(2)
    mailbox.push(3)

    assert mailbox.pop() == 1
    assert mailbox.pop() == 2
    assert mailbox.dropped_count == 1


def test_batching_mailbox_pop_many_drains_batch() -> None:
    mailbox = BatchingMailbox[int]()
    for value in (1, 2, 3):
        mailbox.push(value)

    assert mailbox.pop_many(2) == [1, 2]
    assert mailbox.pop_many(10) == [3]
    assert mailbox.is_empty()
