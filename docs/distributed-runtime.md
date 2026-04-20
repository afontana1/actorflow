# Distributed runtime and transports

Actorflow now supports a **remote-address-aware runtime surface**.

## Core ideas

- `ActorRef` can include `node_id` and `transport`
- `ActorSystem(node_id=...)` can register one or more transports
- `ActorSystem.remote_ref(...)` creates a remote-capable reference
- `ActorSystem.send(...)` routes locally when possible and remotely when the reference targets another node

## Transport model

The transport interface is intentionally small:

- `start(system)`
- `stop(system)`
- `send(system, to, message)`

This keeps transports decoupled from the rest of the runtime.

## Implemented transports

### LocalTransport
A process-local in-memory transport backed by a hub of registered systems.

Use this to simulate remote nodes cleanly in tests and examples.

### MultiprocessingTransport
A single-host bridge using `multiprocessing.Queue`.

This adapter is local-first and process-safe. It serializes messages and can be drained back into a target system.

### HttpTransport
A lightweight client/server adapter built around serialized envelopes and standard HTTP POST semantics.

The included implementation works best with an injected sender callback for testing and embedding.

### RedisTransport
A publisher-style adapter that encodes envelopes and writes them to actor-specific channels.

### KafkaTransport
A producer-style adapter that encodes envelopes and writes them to node topics using actor IDs as keys.

## Serialization

Transports use the `SerializerRegistry`.

The default serializer is JSON and supports `MessageEnvelope` round-trips. A schema registry is included for message payload upcasting.

## Honest status

The transport layer is now **architecturally real** and usable for:

- local multi-node simulation
- queue-bridged process communication
- testable HTTP / Redis / Kafka integration through injected adapters

It is not yet a full cluster/runtime platform with discovery, broker consumers, lease management, or consensus.
