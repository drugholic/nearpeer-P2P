from __future__ import annotations

import random
import time
from collections.abc import Callable, Iterable

from nearpeer.mesh.peer import Peer
from nearpeer.protocol import PeerInfo


class PeerTable:
    """Список соседей, который держится на gossip.

    У каждой записи про пира есть версия ``(generation, heartbeat)``, и мы
    принимаем только то, что новее. Если версия пира не растёт ``ttl`` секунд,
    выкидываем его и запоминаем. А то старые слухи про него ещё гуляют по сети
    и могли бы его воскресить.
    """

    def __init__(
        self,
        self_id: str,
        *,
        ttl: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._self_id = self_id
        self._ttl = ttl
        self._clock = clock
        self._peers: dict[str, Peer] = {}
        self._graveyard: dict[str, tuple[int, int]] = {}

    def __len__(self) -> int:
        return len(self._peers)

    def __contains__(self, node_id: object) -> bool:
        return node_id in self._peers

    def get(self, node_id: str) -> Peer | None:
        return self._peers.get(node_id)

    def peers(self) -> list[Peer]:
        return list(self._peers.values())

    def holders(self, cid: str) -> list[Peer]:
        return [peer for peer in self._peers.values() if cid in peer.holdings]

    def sample(self, k: int) -> list[Peer]:
        peers = self.peers()
        return random.sample(peers, min(k, len(peers)))

    def snapshot(self) -> list[PeerInfo]:
        return [peer.info for peer in self._peers.values()]

    def merge(self, claims: Iterable[PeerInfo]) -> list[Peer]:
        """Вливаем слухи и возвращаем тех, про кого раньше не знали."""
        now = self._clock()
        discovered: list[Peer] = []

        for info in claims:
            if info.node_id == self._self_id:
                continue

            known = self._peers.get(info.node_id)
            if known is not None:
                if info.version > known.info.version:
                    known.refresh(info, now)
                continue

            buried_at = self._graveyard.get(info.node_id)
            if buried_at is not None and info.version <= buried_at:
                continue

            self._graveyard.pop(info.node_id, None)
            peer = Peer(info=info, last_seen=now)
            self._peers[info.node_id] = peer
            discovered.append(peer)

        return discovered

    def evict_stale(self) -> list[Peer]:
        cutoff = self._clock() - self._ttl
        dead = [peer for peer in self._peers.values() if peer.last_seen < cutoff]
        for peer in dead:
            del self._peers[peer.node_id]
            self._graveyard[peer.node_id] = peer.info.version
        return dead
