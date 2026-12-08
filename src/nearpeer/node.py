from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable, Coroutine
from pathlib import PurePath
from typing import Any

import httpx

from nearpeer.config import Settings
from nearpeer.content import ContentStore, Manifest
from nearpeer.content.chunker import Readable
from nearpeer.content.manifest import MAX_NAME_LENGTH
from nearpeer.mesh import Peer, PeerTable, RandomRouter, Router
from nearpeer.protocol import NODE_HEADER, REGION_HEADER, GossipEnvelope, PeerInfo
from nearpeer.swarm import FetchReport, Swarm
from nearpeer.transport import PeerClient, PeerError

log = logging.getLogger(__name__)


class Node:
    """Один узел сети: своё хранилище, список соседей и два фоновых цикла,
    которые этот список держат свежим (gossip и пинги)."""

    def __init__(self, settings: Settings, *, http: httpx.AsyncClient | None = None) -> None:
        self.settings = settings
        self.store = ContentStore(settings.data_dir)
        self.table = PeerTable(settings.node_id, ttl=settings.peer_ttl)
        self.router = (
            RandomRouter(settings.region, seed=settings.routing_seed)
            if settings.routing == "random"
            else Router(settings.region)
        )

        self._owns_http = http is None
        self._http = http or httpx.AsyncClient(timeout=settings.request_timeout)
        self.client = PeerClient(
            self._http,
            identity={NODE_HEADER: settings.node_id, REGION_HEADER: settings.region},
        )
        self.swarm = Swarm(
            self.store,
            self.table,
            self.router,
            self.client,
            parallel=settings.max_parallel_chunks,
        )

        self._generation = time.time_ns() // 1_000_000
        self._heartbeat = 0
        self._tasks: set[asyncio.Task[None]] = set()

    @property
    def node_id(self) -> str:
        return self.settings.node_id

    @property
    def info(self) -> PeerInfo:
        return PeerInfo(
            node_id=self.node_id,
            url=self.settings.advertised_url,
            region=self.settings.region,
            generation=self._generation,
            heartbeat=self._heartbeat,
            holdings=self.store.holdings(),
        )

    async def start(self, *, background: bool = True) -> None:
        await self.store.open()
        await self.gossip_round()

        if background:
            self._spawn(self._every(self.settings.gossip_interval, self.gossip_round, "gossip"))
            self._spawn(self._every(self.settings.probe_interval, self.probe_round, "probe"))

        log.info(
            "node %s up in %s at %s, %d files, %d peers",
            self.node_id,
            self.settings.region,
            self.settings.advertised_url,
            len(self.store.holdings()),
            len(self.table),
        )

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        if self._owns_http:
            await self._http.aclose()

    async def share(self, source: Readable, name: str) -> Manifest:
        safe_name = PurePath(name.replace("\\", "/")).name[:MAX_NAME_LENGTH] or "unnamed"
        return await self.store.ingest(source, name=safe_name, chunk_size=self.settings.chunk_size)

    async def fetch(self, cid: str) -> FetchReport:
        return await self.swarm.fetch(cid)

    # -- слухи (gossip) -------------------------------------------------------

    def receive_gossip(self, envelope: GossipEnvelope) -> GossipEnvelope:
        self._welcome(self.table.merge([envelope.sender, *envelope.peers]))
        return self._envelope()

    async def gossip_round(self) -> None:
        self._heartbeat += 1

        for peer in self.table.evict_stale():
            log.info("peer %s (%s) went silent, dropping it", peer.node_id, peer.region)

        targets = [peer.url for peer in self.table.sample(self.settings.gossip_fanout)]

        # Bootstrap, которого сейчас нет среди соседей, всё равно дёргаем, по одному
        # за раунд. Если он перезапустился, то потерял все адреса, а мы его уже
        # выкинули по таймауту. Не постучим сами, так и будем жить двумя сетями.
        known = {peer.url for peer in self.table.peers()} | {self.settings.advertised_url}
        absent = [url for url in self.settings.bootstrap if url not in known]
        if absent:
            targets.append(random.choice(absent))

        await asyncio.gather(*(self._exchange(url) for url in targets))

    async def _exchange(self, url: str) -> None:
        try:
            reply = await self.client.gossip(url, self._envelope())
        except PeerError as exc:
            # Кто угодно может ответить криво, в том числе bootstrap при старте.
            # Это не повод падать, просто с этим соседом в этот раз не поговорили.
            log.debug("gossip with %s failed: %s", url, exc)
            return
        self._welcome(self.table.merge([reply.sender, *reply.peers]))

    def _envelope(self) -> GossipEnvelope:
        return GossipEnvelope(sender=self.info, peers=self.table.snapshot())

    def _welcome(self, peers: list[Peer]) -> None:
        for peer in peers:
            log.info("discovered %s in %s at %s", peer.node_id, peer.region, peer.url)

    # -- пинги ----------------------------------------------------------------

    async def probe_round(self) -> None:
        await asyncio.gather(*(self._probe(peer) for peer in self.table.peers()))

    async def _probe(self, peer: Peer) -> None:
        try:
            rtt = await self.client.ping(peer.url)
        except PeerError:
            peer.record_failure()
            return
        peer.observe_rtt(rtt)
        # Отвечает, значит ожил. Снимаем по одной ошибке за пинг, так что пир
        # возвращается постепенно. Если он снова начнёт слать мусор, опять получит штраф.
        peer.record_success()

    # -- всякая обвязка -------------------------------------------------------

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)

    @staticmethod
    async def _every(interval: float, job: Callable[[], Awaitable[None]], name: str) -> None:
        while True:
            # Чуть рандомим интервал, а то узлы, запущенные разом, так и будут болтать хором.
            await asyncio.sleep(interval * random.uniform(0.8, 1.2))
            try:
                await job()
            except Exception:
                log.exception("%s round failed", name)
