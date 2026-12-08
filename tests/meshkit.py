"""Вся сеть в одном процессе.

У каждого узла настоящее FastAPI приложение, а все исходящие запросы идут через
транспорт, который по имени хоста сразу кидает их в нужное приложение. Никаких
сокетов, поэтому тесты быстрые и стабильные, но каждый байт проходит через
те же ручки, что и в бою.
"""

from __future__ import annotations

import io
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path

import httpx
from fastapi import FastAPI
from starlette.types import ASGIApp

from nearpeer.app import create_app
from nearpeer.config import Settings
from nearpeer.node import Node

CHUNK_SIZE = 4096


class MeshTransport(httpx.AsyncBaseTransport):
    def __init__(self) -> None:
        self._hosts: dict[str, httpx.ASGITransport] = {}

    def attach(self, host: str, app: ASGIApp) -> None:
        self._hosts[host] = httpx.ASGITransport(app=app)

    def detach(self, host: str) -> None:
        self._hosts.pop(host, None)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        transport = self._hosts.get(request.url.host)
        if transport is None:
            raise httpx.ConnectError(f"{request.url.host} is unreachable", request=request)
        return await transport.handle_async_request(request)


class Bytes:
    """Асинхронно читает из буфера в памяти, прикидывается ``UploadFile``."""

    def __init__(self, data: bytes) -> None:
        self._buffer = io.BytesIO(data)

    async def read(self, size: int = -1) -> bytes:
        return self._buffer.read(size)


class Mesh:
    def __init__(self, root: Path) -> None:
        self.transport = MeshTransport()
        self.nodes: dict[str, Node] = {}
        self.apps: dict[str, FastAPI] = {}
        self._root = root
        self._clients: list[httpx.AsyncClient] = []

    async def spawn(self, name: str, region: str, *, bootstrap: Sequence[str] = ()) -> Node:
        settings = Settings(
            _env_file=None,
            node_id=name,
            region=region,
            public_url=f"http://{name}.test",
            data_dir=self._root / name,
            bootstrap=[f"http://{peer}.test" for peer in bootstrap],
            chunk_size=CHUNK_SIZE,
            max_parallel_chunks=4,
        )
        node = Node(settings, http=self._client())
        app = create_app(settings, node=node)
        self.transport.attach(f"{name}.test", app)
        await node.start(background=False)

        self.nodes[name] = node
        self.apps[name] = app
        return node

    def api(self, name: str) -> httpx.AsyncClient:
        """Клиент к публичному API узла."""
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.apps[name]),
            base_url=f"http://{name}.test",
        )
        self._clients.append(client)
        return client

    async def kill(self, name: str) -> None:
        """Выключаем узел: до него не достучаться, и сам он больше никому не пишет."""
        self.transport.detach(f"{name}.test")
        await self.nodes.pop(name).stop()
        self.apps.pop(name)

    async def converge(self, rounds: int = 3) -> None:
        for _ in range(rounds):
            for node in self.nodes.values():
                await node.gossip_round()

    async def close(self) -> None:
        for node in self.nodes.values():
            await node.stop()
        for client in self._clients:
            await client.aclose()

    def _client(self) -> httpx.AsyncClient:
        client = httpx.AsyncClient(transport=self.transport)
        self._clients.append(client)
        return client


ShareFn = Callable[[Node, bytes, str], Awaitable[str]]
