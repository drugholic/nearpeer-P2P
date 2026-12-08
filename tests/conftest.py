from __future__ import annotations

import random
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from meshkit import CHUNK_SIZE, Bytes, Mesh, ShareFn
from nearpeer.node import Node


@pytest.fixture
async def mesh(tmp_path: Path) -> AsyncIterator[Mesh]:
    world = Mesh(tmp_path)
    yield world
    await world.close()


@pytest.fixture
def payload() -> bytes:
    # Пять полных кусков и хвостик, все разные, чтобы дедупликация их не склеила.
    return random.Random(42).randbytes(CHUNK_SIZE * 5 + 100)


@pytest.fixture
def share() -> ShareFn:
    async def _share(node: Node, data: bytes, name: str = "blob.bin") -> str:
        return (await node.share(Bytes(data), name)).cid

    return _share
