from actorflow.core.message import MessageEnvelope
from actorflow.mailbox.fifo import FifoMailbox


def test_fifo_mailbox_preserves_order() -> None:
    mailbox = FifoMailbox[int]()
    mailbox.push(1)
    mailbox.push(2)
    assert mailbox.pop() == 1
    assert mailbox.pop() == 2


def test_fifo_mailbox_reports_size() -> None:
    mailbox = FifoMailbox[MessageEnvelope[str]]()
    mailbox.push(MessageEnvelope.make("one", message_type="value"))
    assert mailbox.size() == 1
