from __future__ import annotations

import random
from collections.abc import Iterable
from dataclasses import dataclass

from nearpeer.mesh.peer import Peer
from nearpeer.mesh.regions import estimate_rtt_ms

# Каждый запрос, который уже висит на пире, делает его на 25% "дальше".
# Этого хватает, чтобы раскидать нагрузку на такого же близкого соседа,
# но точно не хватит, чтобы погнать трафик через океан.
LOAD_PENALTY = 0.25

# Каждая ошибка подряд удваивает цену пира. Есть потолок, чтобы он потом мог отмыться.
FAILURE_BACKOFF = 2.0
MAX_FAILURE_STEPS = 6

MIN_RTT_MS = 0.5


@dataclass(frozen=True, slots=True)
class Route:
    peer: Peer
    rtt_ms: float
    measured: bool
    cost: float


class Router:
    """Сортирует пиров по тому, во сколько нам обойдётся качать с них прямо сейчас.

    ``cost = rtt * (1 + LOAD_PENALTY * inflight) * FAILURE_BACKOFF ** failures``

    RTT берём замеренный, если уже мерили. Если нет, прикидываем по карте.
    """

    def __init__(self, region: str) -> None:
        self.region = region

    def route(self, peer: Peer) -> Route:
        measured = peer.rtt_ms is not None
        rtt = peer.rtt_ms if peer.rtt_ms is not None else estimate_rtt_ms(self.region, peer.region)
        rtt = max(rtt, MIN_RTT_MS)

        load = 1 + LOAD_PENALTY * peer.inflight
        health = FAILURE_BACKOFF ** min(peer.failures, MAX_FAILURE_STEPS)
        return Route(peer=peer, rtt_ms=rtt, measured=measured, cost=rtt * load * health)

    def rank(self, peers: Iterable[Peer]) -> list[Route]:
        return sorted(map(self.route, peers), key=lambda route: route.cost)

    def best(self, peers: Iterable[Peer]) -> Peer | None:
        ranked = self.rank(peers)
        return ranked[0].peer if ranked else None


class RandomRouter(Router):
    """Базовая линия для экспериментов: про задержку и загрузку не знает ничего.

    Порядок случайный, но пиры с ошибками всё равно уходят в конец, иначе
    сравнение было бы нечестным: мёртвый узел тормозил бы каждый кусок.
    """

    def __init__(self, region: str, *, seed: int | None = None) -> None:
        super().__init__(region)
        self._rng = random.Random(seed)

    def rank(self, peers: Iterable[Peer]) -> list[Route]:
        routes = list(map(self.route, peers))
        self._rng.shuffle(routes)
        return sorted(routes, key=lambda route: min(route.peer.failures, MAX_FAILURE_STEPS))
