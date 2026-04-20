from __future__ import annotations

import json
import tomllib
from pathlib import Path
from typing import Any

from actorflow.config.models import RuntimeConfig, SecurityConfig, TransportConfig, ValidationConfig
from actorflow.mailbox.batching import BatchingMailbox
from actorflow.mailbox.bounded import BoundedMailbox
from actorflow.mailbox.fifo import FifoMailbox
from actorflow.mailbox.priority import PriorityMailbox
from actorflow.observability.logging import LoggingMiddleware
from actorflow.observability.metrics import MetricsMiddleware
from actorflow.observability.tracing import TracingMiddleware
from actorflow.patterns.idempotency import IdempotencyMiddleware
from actorflow.patterns.retry import RetryMiddleware
from actorflow.patterns.security import HeaderTokenAuthMiddleware
from actorflow.patterns.validation import MessageValidationMiddleware
from actorflow.runtime.scheduler import DeadlineScheduler, FairScheduler, PriorityScheduler
from actorflow.runtime.system import ActorSystem
from actorflow.transport.local import LocalTransport
from actorflow.transport.multiprocessing import MultiprocessingTransport


def load_runtime_config(path: str | Path) -> RuntimeConfig:
    p = Path(path)
    if p.suffix == ".json":
        raw = json.loads(p.read_text(encoding="utf-8"))
    elif p.suffix in {".toml", ".tml"}:
        raw = tomllib.loads(p.read_text(encoding="utf-8"))
    else:
        raise ValueError("config file must be .json or .toml")
    return _parse_runtime_config(raw)


def _parse_runtime_config(raw: dict[str, Any]) -> RuntimeConfig:
    transports = tuple(TransportConfig(name=item["name"], options=dict(item.get("options", {}))) for item in raw.get("transports", []))
    security_raw = raw.get("security", {})
    validation_raw = raw.get("validation", {})
    return RuntimeConfig(
        node_id=str(raw.get("node_id", "local")),
        scheduler=str(raw.get("scheduler", "fair")),
        mailbox=str(raw.get("mailbox", "fifo")),
        max_messages_per_run=int(raw.get("max_messages_per_run", 1)),
        auto_drain=bool(raw.get("auto_drain", True)),
        middleware=tuple(raw.get("middleware", ())),
        transports=transports,
        security=SecurityConfig(
            enabled=bool(security_raw.get("enabled", False)),
            auth_header=str(security_raw.get("auth_header", "auth_token")),
            required_token=str(security_raw.get("required_token", "actorflow-dev-token")),
        ),
        validation=ValidationConfig(
            enabled=bool(validation_raw.get("enabled", False)),
            required_fields_by_message_type={
                str(k): tuple(v) for k, v in dict(validation_raw.get("required_fields_by_message_type", {})).items()
            },
        ),
    )


def build_actor_system(config: RuntimeConfig) -> ActorSystem:
    scheduler_map = {
        "fair": FairScheduler,
        "priority": PriorityScheduler,
        "deadline": DeadlineScheduler,
    }
    mailbox_map = {
        "fifo": FifoMailbox,
        "priority": PriorityMailbox,
        "batching": BatchingMailbox,
        "bounded": lambda: BoundedMailbox(maxsize=1024),
    }
    middleware = []
    for name in config.middleware:
        if name == "logging":
            middleware.append(LoggingMiddleware())
        elif name == "metrics":
            middleware.append(MetricsMiddleware())
        elif name == "tracing":
            middleware.append(TracingMiddleware())
        elif name == "idempotency":
            middleware.append(IdempotencyMiddleware())
        elif name == "retry":
            middleware.append(RetryMiddleware())
    if config.security.enabled:
        middleware.append(
            HeaderTokenAuthMiddleware(
                header_name=config.security.auth_header,
                validator=lambda token, msg: token == config.security.required_token,
            )
        )
    if config.validation.enabled:
        validators = {
            msg_type: (lambda env, fields=fields: isinstance(env.payload, dict) and all(field in env.payload for field in fields))
            for msg_type, fields in config.validation.required_fields_by_message_type.items()
        }
        middleware.append(MessageValidationMiddleware(validators))
    transports = {}
    for transport_cfg in config.transports:
        if transport_cfg.name == "local":
            transports["local"] = LocalTransport()
        elif transport_cfg.name == "multiprocessing":
            transports["multiprocessing"] = MultiprocessingTransport()
    system = ActorSystem(
        node_id=config.node_id,
        scheduler=scheduler_map.get(config.scheduler, FairScheduler)(),
        mailbox_factory=mailbox_map.get(config.mailbox, FifoMailbox),
        middleware=middleware,
        max_messages_per_run=config.max_messages_per_run,
        auto_drain=config.auto_drain,
        transports=transports,
    )
    return system
