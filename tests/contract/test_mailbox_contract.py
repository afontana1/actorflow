from actorflow.mailbox.bounded import BoundedMailbox
from actorflow.mailbox.fifo import FifoMailbox
from actorflow.mailbox.priority import PriorityMailbox


def _assert_basic_contract(mailbox) -> None:
    mailbox.push(1)
    assert mailbox.size() == 1
    assert mailbox.pop() == 1
    assert mailbox.is_empty()


def test_fifo_mailbox_contract() -> None:
    _assert_basic_contract(FifoMailbox[int]())


def test_priority_mailbox_contract() -> None:
    _assert_basic_contract(PriorityMailbox[int]())


def test_bounded_mailbox_contract() -> None:
    _assert_basic_contract(BoundedMailbox[int](maxsize=2))
