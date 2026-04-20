from __future__ import annotations

from collections import defaultdict
from typing import Any, Callable

Upcaster = Callable[[dict[str, Any]], dict[str, Any]]


class SchemaRegistry:
    def __init__(self) -> None:
        self._upcasters: dict[str, dict[int, Upcaster]] = defaultdict(dict)

    def register_upcaster(self, message_type: str, from_version: int, upcaster: Upcaster) -> None:
        self._upcasters[message_type][from_version] = upcaster

    def upgrade(self, message_type: str, version: int, payload: dict[str, Any], *, target_version: int) -> dict[str, Any]:
        current = version
        upgraded = dict(payload)
        while current < target_version:
            upcaster = self._upcasters.get(message_type, {}).get(current)
            if upcaster is None:
                break
            upgraded = upcaster(upgraded)
            current += 1
        return upgraded
