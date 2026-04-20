from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from actorflow.exceptions import InvalidTransitionError

Guard = Callable[[Any], bool]
Action = Callable[[Any], Awaitable[None]]


@dataclass(slots=True)
class Transition:
    target: str
    action: Action | None = None
    guard: Guard | None = None


class FiniteStateMachine:
    def __init__(self, initial_state: str) -> None:
        self.state = initial_state
        self._transitions: dict[str, dict[str, Transition]] = {}

    def add_transition(self, state: str, event: str, transition: Transition) -> None:
        self._transitions.setdefault(state, {})[event] = transition

    async def apply(self, event: str, payload: Any = None) -> str:
        state_transitions = self._transitions.get(self.state, {})
        transition = state_transitions.get(event)
        if transition is None:
            raise InvalidTransitionError(f"no transition from {self.state!r} on {event!r}")
        if transition.guard is not None and not transition.guard(payload):
            raise InvalidTransitionError(f"guard failed from {self.state!r} on {event!r}")
        if transition.action is not None:
            await transition.action(payload)
        self.state = transition.target
        return self.state
