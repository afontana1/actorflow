from __future__ import annotations

from actorflow.core.message import MessageEnvelope
from actorflow.mailbox.durable import DurableMailbox


def test_durable_mailbox_persists_and_replays(tmp_path):
    path = tmp_path / "mailboxes" / "actor-a.json"
    mailbox = DurableMailbox(path)
    first = MessageEnvelope.make({"value": 1}, message_type="First")
    second = MessageEnvelope.make({"value": 2}, message_type="Second")
    mailbox.push(first)
    mailbox.push(second)

    reloaded = DurableMailbox(path)
    replayed = reloaded.replay()
    assert [item.message_type for item in replayed] == ["First", "Second"]

    popped = reloaded.pop()
    assert popped.message_type == "First"
    after_pop = DurableMailbox(path)
    assert [item.message_type for item in after_pop.replay()] == ["Second"]
