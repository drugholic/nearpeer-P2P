import asyncio

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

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
