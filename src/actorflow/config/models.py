from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class TransportConfig:
    name: str
    options: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class SecurityConfig:
    enabled: bool = False
    auth_header: str = "auth_token"
    required_token: str = "actorflow-dev-token"


@dataclass(frozen=True, slots=True)
class ValidationConfig:
    enabled: bool = False
    required_fields_by_message_type: dict[str, tuple[str, ...]] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    node_id: str = "local"
    scheduler: str = "fair"
    mailbox: str = "fifo"
    max_messages_per_run: int = 1
    auto_drain: bool = True
    middleware: tuple[str, ...] = ()
    transports: tuple[TransportConfig, ...] = ()
    security: SecurityConfig = field(default_factory=SecurityConfig)
    validation: ValidationConfig = field(default_factory=ValidationConfig)
