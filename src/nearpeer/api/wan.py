import asyncio
import time
from collections.abc import Callable

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from nearpeer.mesh.regions import estimate_rtt_ms
from nearpeer.protocol import REGION_HEADER


class WanEmulator:
    """Придерживает каждый запрос по сети на столько, сколько бы он шёл
    по-настоящему из региона того, кто спрашивает, до нашего.

    Короче с этой штукой весь мир влезает на один ноут (или в один
    docker-compose), а маршруты выбираются так же, как в реальной сети.
    На проде не включать, это чисто поиграться.
    """

    def __init__(self, app: ASGIApp, region: str) -> None:
        self.app = app
        self.region = region

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope["path"].startswith("/mesh/"):
            caller = Headers(scope=scope).get(REGION_HEADER)
            if caller:
                await asyncio.sleep(estimate_rtt_ms(caller, self.region) / 1000)
        await self.app(scope, receive, send)


class Uplink:
    """Один общий исходящий канал узла заданной ширины.

    Каждый кусок ответа бронирует себе окно времени в очереди, так что все
    одновременные ответы делят канал между собой, а в сумме не превышают ``rate``.
    """

    def __init__(self, bytes_per_second: float, clock: Callable[[], float] = time.monotonic) -> None:
        self.rate = bytes_per_second
        self._clock = clock
        self._free_at = 0.0

    def reserve(self, size: int) -> float:
        """Бронирует место под ``size`` байт и говорит, сколько секунд ждать до конца отправки."""
        now = self._clock()
        self._free_at = max(self._free_at, now) + size / self.rate
        return self._free_at - now


class UplinkLimiter:
    """Ограничивает исходящий канал узла, чтобы можно было сравнивать маршруты
    не только по задержке, но и по скорости. Как и ``WanEmulator``, только для опытов.

    Большие тела ответов режутся на части по ``SLICE`` байт. Каждая часть ждёт
    своей очереди в общем канале, так что параллельные ответы делят его честно.
    """

    SLICE = 64 << 10

    def __init__(self, app: ASGIApp, mbps: float) -> None:
        self.app = app
        self.uplink = Uplink(mbps * 1_000_000 / 8)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def paced(message: Message) -> None:
            if message["type"] != "http.response.body":
                await send(message)
                return
            body: bytes = message.get("body", b"")
            more: bool = message.get("more_body", False)
            if not body:
                await send(message)
                return
            for start in range(0, len(body), self.SLICE):
                piece = body[start : start + self.SLICE]
                await asyncio.sleep(self.uplink.reserve(len(piece)))
                last = start + self.SLICE >= len(body)
                await send({"type": "http.response.body", "body": piece, "more_body": more or not last})

        await self.app(scope, receive, paced)
