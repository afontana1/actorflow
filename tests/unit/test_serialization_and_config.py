from __future__ import annotations

from pathlib import Path

from actorflow.config.loader import build_actor_system, load_runtime_config
from actorflow.core.message import MessageEnvelope
from actorflow.serialization.json import JsonSerializer
from actorflow.serialization.registry import SerializerRegistry
from actorflow.serialization.schema import SchemaRegistry


def test_json_serializer_round_trips_message_envelope() -> None:
    serializer = JsonSerializer(schema_version=1)
    envelope = MessageEnvelope.make({"value": 3}, message_type="Example", headers={"schema_version": 1})
    restored = serializer.loads(serializer.dumps(envelope))

    assert isinstance(restored, MessageEnvelope)
    assert restored.message_type == "Example"
    assert restored.payload == {"value": 3}


def test_schema_registry_upcasts_payload() -> None:
    schemas = SchemaRegistry()
    schemas.register_upcaster("Example", 1, lambda payload: {**payload, "new_field": "added"})
    serializer = JsonSerializer(schema_version=2, schema_registry=schemas)
    old = MessageEnvelope.make({"value": 1}, message_type="Example", headers={"schema_version": 1})

    restored = serializer.loads(serializer.dumps(old))
    assert restored.payload == {"value": 1, "new_field": "added"}


def test_runtime_config_loader_builds_actor_system(tmp_path: Path) -> None:
    config_path = tmp_path / "actorflow.toml"
    config_path.write_text(
        """
node_id = "demo-node"
scheduler = "priority"
mailbox = "priority"
max_messages_per_run = 3
auto_drain = true
middleware = ["metrics", "tracing"]

[[transports]]
name = "local"

[security]
enabled = true
auth_header = "auth_token"
required_token = "secret"

[validation]
enabled = true

[validation.required_fields_by_message_type]
CreateOrder = ["order_id"]
""".strip(),
        encoding="utf-8",
    )

    config = load_runtime_config(config_path)
    system = build_actor_system(config)

    assert config.node_id == "demo-node"
    assert system.node_id == "demo-node"
    assert "local" in system._transports  # noqa: SLF001
