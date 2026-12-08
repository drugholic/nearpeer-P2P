from __future__ import annotations

import time
from collections.abc import Mapping

import httpx
from pydantic import ValidationError

from nearpeer.protocol import GossipEnvelope

# Сколько максимум готовы принять в ответ на служебные запросы. Манифест на
# миллион кусков весит около 90 МБ, так что 16 МБ хватит с запасом для нормальных
# файлов, а от соседа, который решил залить нам гигабайт, спасёт.
MAX_MANIFEST_BYTES = 16 << 20
MAX_GOSSIP_BYTES = 16 << 20
MAX_PING_BYTES = 4 << 10


class PeerError(Exception):
    """С пиром что-то не так: не ответил, ответил ошибкой или прислал фигню.

    Для того, кто вызывает, разницы нет: этот пир сейчас не помог, идём к другому.
    """


class PeerClient:
    """Как мы сами стучимся к другим узлам.

    В каждом запросе шлём свой id и регион, чтобы на той стороне знали, кто пришёл
    (а в режиме эмуляции WAN ещё и задержали как надо).

    Любой ответ читаем потоком и обрываем, как только он стал больше, чем мы
    ждали. Так сосед не сможет забить нам память одним жирным ответом.
    Все проблемы с пиром вылетают как ``PeerError``.
    """

    def __init__(self, http: httpx.AsyncClient, identity: Mapping[str, str]) -> None:
        self._http = http
        self._headers = dict(identity)

    async def ping(self, base_url: str) -> float:
        """Сколько миллисекунд туда и обратно до ``base_url``."""
        started = time.perf_counter()
        await self._fetch("GET", f"{base_url}/mesh/ping", limit=MAX_PING_BYTES)
        return (time.perf_counter() - started) * 1000

    async def gossip(self, base_url: str, envelope: GossipEnvelope) -> GossipEnvelope:
        body = await self._fetch(
            "POST",
            f"{base_url}/mesh/gossip",
            limit=MAX_GOSSIP_BYTES,
            content=envelope.model_dump_json(),
            headers={"content-type": "application/json"},
        )
        try:
            return GossipEnvelope.model_validate_json(body)
        except ValidationError as exc:
            raise PeerError(f"{base_url} answered gossip with something that is not gossip") from exc

    async def manifest(self, base_url: str, cid: str) -> bytes:
        return await self._fetch("GET", f"{base_url}/mesh/manifests/{cid}", limit=MAX_MANIFEST_BYTES)

    async def chunk(self, base_url: str, chunk_digest: str, *, size: int) -> bytes:
        """Кусок ровно ``size`` байт. Если пришло больше, даже не дочитываем."""
        return await self._fetch("GET", f"{base_url}/mesh/chunks/{chunk_digest}", limit=size)

    async def _fetch(
        self,
        method: str,
        url: str,
        *,
        limit: int,
        content: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> bytes:
        try:
            async with self._http.stream(
                method, url, content=content, headers={**self._headers, **(headers or {})}
            ) as response:
                response.raise_for_status()
                declared = response.headers.get("content-length")
                if declared is not None and declared.isdigit() and int(declared) > limit:
                    raise PeerError(f"{url}: reply of {declared} bytes is larger than {limit}")

                body = bytearray()
                async for block in response.aiter_bytes():
                    body += block
                    if len(body) > limit:
                        raise PeerError(f"{url}: reply is larger than {limit} bytes")
                return bytes(body)
        except (httpx.HTTPError, httpx.InvalidURL, httpx.StreamError) as exc:
            # InvalidURL и StreamError в httpx не наследуют HTTPError, ловим отдельно.
            # Для нас это всё одно и то же: с этим пиром не получилось.
            raise PeerError(f"{url}: {exc}") from exc
