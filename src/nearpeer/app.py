from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from nearpeer import __version__
from nearpeer.api import files, peering, status
from nearpeer.api.wan import UplinkLimiter, WanEmulator
from nearpeer.config import Settings
from nearpeer.node import Node


def create_app(settings: Settings | None = None, *, node: Node | None = None) -> FastAPI:
    if settings is None:
        settings = node.settings if node is not None else Settings()
    node = node or Node(settings)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await node.start()
        try:
            yield
        finally:
            await node.stop()

    app = FastAPI(
        title="nearpeer",
        version=__version__,
        summary="Region-aware peer-to-peer file distribution.",
        lifespan=lifespan,
    )
    app.state.node = node

    # Добавленный последним middleware стоит снаружи: сначала задержка до
    # узла, потом уже ответ ползёт через узкий канал.
    if settings.emulate_uplink_mbps:
        app.add_middleware(UplinkLimiter, mbps=settings.emulate_uplink_mbps)
    if settings.emulate_wan:
        app.add_middleware(WanEmulator, region=settings.region)

    app.include_router(files.router)
    app.include_router(status.router)
    app.include_router(peering.router)
    return app
