"""Качаем файл из сети по кускам, каждый кусок у того, с кем дешевле."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter, deque

from pydantic import BaseModel

from nearpeer.content import ChunkRef, ContentStore, IntegrityError, Manifest, digest
from nearpeer.mesh import Peer, PeerTable, Router
from nearpeer.transport import PeerClient, PeerError

log = logging.getLogger(__name__)


class FetchError(Exception):
    pass


class NoHolders(FetchError):
    def __init__(self, cid: str) -> None:
        super().__init__(f"no known peer holds {cid}")


class ChunkUnavailable(FetchError):
    def __init__(self, chunk_digest: str, tried: int) -> None:
        reason = f"all {tried} holder(s) failed to serve it intact" if tried else "no peer holds it any more"
        super().__init__(f"chunk {chunk_digest[:12]} unavailable: {reason}")


class FetchReport(BaseModel):
    cid: str
    name: str
    size: int
    chunks: int
    downloaded: int
    elapsed_ms: float
    sources: dict[str, int]


class Swarm:
    """Качает файл по CID у тех, у кого он есть.

    Куски тянем параллельно. Для каждого куска роутер выбирает самого дешёвого
    пира на этот момент, так что если кто-то занят или глючит, нагрузка
    сама уходит к следующему ближайшему. Каждый кусок проверяем по хэшу,
    прежде чем сохранить. Кто подсунул мусор, получает штраф, и мы идём дальше.
    """

    def __init__(
        self,
        store: ContentStore,
        table: PeerTable,
        router: Router,
        client: PeerClient,
        *,
        parallel: int,
    ) -> None:
        self._store = store
        self._table = table
        self._router = router
        self._client = client
        self._parallel = parallel
        # Один на все загрузки узла. Хоть десять fetch разом запусти,
        # в сети всё равно будет не больше `parallel` запросов кусков.
        self._slots = asyncio.Semaphore(parallel)

    async def fetch(self, cid: str) -> FetchReport:
        started = time.perf_counter()

        # Раз пользователь просит fetch, а файл вроде есть, не верим на слово и
        # перечитываем все куски. Сгнившие и пропавшие audit сам выкинет, их и докачаем.
        held = self._store.get_complete(cid)
        if held is not None and await self._store.audit(held):
            return _report(cid, held, downloaded=0, sources=Counter(), started=started)

        raw, manifest = await self._local_manifest(cid) or await self._fetch_manifest(cid)
        unique = {ref.digest: ref for ref in manifest.chunks}.values()
        missing = [ref for ref in unique if not await self._store.has_intact_chunk(ref.digest)]

        sources: Counter[str] = Counter()
        queue = deque(missing)

        async def worker() -> None:
            while queue:
                ref = queue.popleft()
                async with self._slots:
                    peer = await self._fetch_chunk(cid, ref)
                sources[peer.node_id] += 1

        tasks = [asyncio.create_task(worker()) for _ in range(min(self._parallel, len(missing)))]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

        try:
            await self._store.commit(raw, manifest)
        except IntegrityError as exc:
            raise FetchError(f"refusing {cid[:12]}: {exc}") from exc
        report = _report(cid, manifest, downloaded=len(missing), sources=sources, started=started)
        log.info(
            "fetched %s (%d chunks, %.0f ms) from %s",
            manifest.name,
            report.downloaded,
            report.elapsed_ms,
            dict(sources),
        )
        return report

    async def _local_manifest(self, cid: str) -> tuple[bytes, Manifest] | None:
        """Манифест, который уже лежит у нас с прошлого раза, если он целый."""
        raw = await self._store.read_manifest(cid)
        if raw is None:
            return None
        try:
            return raw, Manifest.decode(raw, expect=cid)
        except ValueError:
            return None

    async def _fetch_manifest(self, cid: str) -> tuple[bytes, Manifest]:
        holders = self._table.holders(cid)
        if not holders:
            raise NoHolders(cid)

        for route in self._router.rank(holders):
            try:
                raw = await self._client.manifest(route.peer.url, cid)
                return raw, Manifest.decode(raw, expect=cid)
            except (PeerError, ValueError) as exc:
                route.peer.record_failure()
                log.warning("manifest %s from %s failed: %s", cid[:12], route.peer.node_id, exc)

        raise FetchError(f"no holder could serve the manifest for {cid}")

    async def _fetch_chunk(self, cid: str, ref: ChunkRef) -> Peer:
        tried: set[str] = set()

        # Пока есть кого спросить, спрашиваем. Если сдаваться после N попыток,
        # то обломаемся там, где пятый пир спокойно бы отдал.
        while True:
            candidates = [p for p in self._table.holders(cid) if p.node_id not in tried]
            peer = self._router.best(candidates)
            if peer is None:
                break
            tried.add(peer.node_id)

            peer.inflight += 1
            try:
                data = await self._client.chunk(peer.url, ref.digest, size=ref.size)
            except PeerError as exc:
                peer.record_failure()
                log.warning("chunk %s from %s failed: %s", ref.digest[:12], peer.node_id, exc)
                continue
            finally:
                peer.inflight -= 1

            if len(data) != ref.size or digest(data) != ref.digest:
                peer.record_failure()
                log.warning("chunk %s from %s is corrupt", ref.digest[:12], peer.node_id)
                continue

            peer.record_success()
            await self._store.write_chunk(data)
            return peer

        raise ChunkUnavailable(ref.digest, tried=len(tried))


def _report(
    cid: str,
    manifest: Manifest,
    *,
    downloaded: int,
    sources: Counter[str],
    started: float,
) -> FetchReport:
    return FetchReport(
        cid=cid,
        name=manifest.name,
        size=manifest.size,
        chunks=len(manifest.chunks),
        downloaded=downloaded,
        elapsed_ms=round((time.perf_counter() - started) * 1000, 1),
        sources=dict(sources.most_common()),
    )
