from collections.abc import AsyncIterator
from typing import Protocol


class Readable(Protocol):
    async def read(self, size: int = -1) -> bytes: ...


async def split(source: Readable, chunk_size: int) -> AsyncIterator[bytes]:
    """Отдаёт куски ровно по ``chunk_size``, только последний может быть короче.

    Если source отдал меньше, чем просили, докусываем до полного куска.
    Так границы кусков зависят только от самих данных, а не от того,
    как сеть их по дороге порезала.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    buffer = bytearray()
    while block := await source.read(chunk_size - len(buffer)):
        buffer += block
        if len(buffer) == chunk_size:
            yield bytes(buffer)
            buffer.clear()
    if buffer:
        yield bytes(buffer)
