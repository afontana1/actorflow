from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

SupervisionAction = Literal["resume", "restart", "stop", "escalate"]


@dataclass(frozen=True, slots=True)
class SupervisionDecision:
    action: SupervisionAction
    delay_seconds: float = 0.0
    reason: str | None = None
