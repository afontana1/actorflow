from __future__ import annotations

from typing import Protocol

from actorflow.supervision.backoff import ExponentialBackoff
from actorflow.supervision.base import FailureContext
from actorflow.supervision.decisions import SupervisionAction, SupervisionDecision


class SupervisorStrategy(Protocol):
    async def handle_failure(self, failure: FailureContext) -> SupervisionDecision: ...


class OneForOneSupervisorStrategy:
    def __init__(
        self,
        *,
        default: SupervisionAction = "stop",
        max_restarts: int | None = None,
        retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
        backoff: ExponentialBackoff | None = None,
    ) -> None:
        self._default = default
        self._max_restarts = max_restarts
        self._retryable_exceptions = retryable_exceptions
        self._backoff = backoff

    async def handle_failure(self, failure: FailureContext) -> SupervisionDecision:
        if self._default != "restart":
            return SupervisionDecision(action=self._default)
        if not isinstance(failure.error, self._retryable_exceptions):
            return SupervisionDecision(action="stop", reason="exception-not-retryable")
        if self._max_restarts is not None and failure.restart_count >= self._max_restarts:
            return SupervisionDecision(action="stop", reason="max-restarts-exceeded")
        delay = self._backoff.delay(failure.restart_count + 1) if self._backoff is not None else 0.0
        return SupervisionDecision(action="restart", delay_seconds=delay)
