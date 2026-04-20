from collections import OrderedDict, defaultdict
from typing import DefaultDict, Iterable

from actorflow.core.ref import ActorRef


class ObserverRegistry:
    def __init__(self) -> None:
        self._topics: DefaultDict[str, OrderedDict[str, ActorRef]] = defaultdict(OrderedDict)

    def subscribe(self, topic: str, ref: ActorRef) -> None:
        self._topics[topic][ref.actor_id] = ref

    def unsubscribe(self, topic: str, ref: ActorRef) -> None:
        self._topics[topic].pop(ref.actor_id, None)

    def subscribers(self, topic: str) -> Iterable[ActorRef]:
        return tuple(self._topics[topic].values())
