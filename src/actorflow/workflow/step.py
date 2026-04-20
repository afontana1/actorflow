from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Mapping

StepHandler = Callable[[Any], Any | Awaitable[Any]]
WorkflowHandler = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
CompensationHandler = Callable[[dict[str, Any]], None | Awaitable[None]]


async def maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_retries: int = 0
    delay_seconds: float = 0.0
    retry_on: tuple[type[BaseException], ...] = (Exception,)


@dataclass(frozen=True, slots=True)
class PipelineStep:
    name: str
    handler: StepHandler


@dataclass(frozen=True, slots=True)
class OrchestratedStep:
    name: str
    handler: WorkflowHandler
    compensation: CompensationHandler | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    timeout_seconds: float | None = None


class StepExecutionError(RuntimeError):
    def __init__(self, step_name: str, cause: BaseException) -> None:
        super().__init__(f"step '{step_name}' failed")
        self.step_name = step_name
        self.cause = cause


class StepTimeoutError(TimeoutError):
    def __init__(self, step_name: str, timeout_seconds: float) -> None:
        super().__init__(f"step '{step_name}' timed out after {timeout_seconds} seconds")
        self.step_name = step_name
        self.timeout_seconds = timeout_seconds


async def execute_step_handler(step_name: str, handler: WorkflowHandler, state: dict[str, Any], *, retry_policy: RetryPolicy | None = None, timeout_seconds: float | None = None) -> dict[str, Any]:
    policy = retry_policy or RetryPolicy()
    attempt = 0
    while True:
        try:
            if timeout_seconds is None:
                result = await maybe_await(handler(state))
            else:
                try:
                    async with asyncio.timeout(timeout_seconds):
                        result = await maybe_await(handler(state))
                except TimeoutError as exc:
                    raise StepTimeoutError(step_name, timeout_seconds) from exc
            return dict(result or {})
        except BaseException as exc:
            is_retryable = isinstance(exc, policy.retry_on)
            if not is_retryable or attempt >= policy.max_retries:
                if isinstance(exc, StepTimeoutError):
                    raise exc
                raise StepExecutionError(step_name, exc) from exc
            attempt += 1
            if policy.delay_seconds > 0:
                await asyncio.sleep(policy.delay_seconds)
