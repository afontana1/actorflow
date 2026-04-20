from actorflow.core.message import MessageEnvelope


def test_message_envelope_make_sets_defaults() -> None:
    msg = MessageEnvelope.make("hello")
    assert msg.payload == "hello"
    assert msg.message_type == "str"
    assert msg.message_id
