from __future__ import annotations

import asyncio
import logging
import os
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

from nearpeer.content.chunker import Readable, split
from nearpeer.content.integrity import IntegrityError, digest, is_digest
from nearpeer.content.manifest import ChunkRef, Manifest

log = logging.getLogger(__name__)


class ContentStore:
    """Куски и манифесты на диске, всё лежит по хэшу.

    Как лежит::

        <root>/chunks/ab/abcdef...     сами куски
        <root>/manifests/<cid>.json    манифест байт в байт, как пришёл

    Манифест пишем, только когда все его куски уже на диске. Значит, если
    манифест есть, то файл у нас целиком и его можно раздавать.
    """

    def __init__(self, root: Path) -> None:
        self._chunks = root / "chunks"
        self._manifests = root / "manifests"
        self._complete: dict[str, Manifest] = {}

    async def open(self) -> None:
        await asyncio.to_thread(self._scan)

    def holdings(self) -> list[str]:
        return sorted(self._complete)

    def files(self) -> dict[str, Manifest]:
        return dict(self._complete)

    def get_complete(self, cid: str) -> Manifest | None:
        return self._complete.get(cid)

    def has_chunk(self, chunk_digest: str) -> bool:
        """Просто смотрим, есть ли файл. Целый он или битый, отсюда не понять."""
        return self._chunk_path(chunk_digest).is_file()

    async def read_chunk(self, chunk_digest: str) -> bytes | None:
        """Читаем кусок и каждый раз заново считаем хэш.

        Диски гниют, люди лазят руками в папку с данными, всякое бывает. Если кусок
        пропал или уже не сходится со своим хэшем, все файлы с ним сразу перестаём
        объявлять, а битый ещё и удаляем. Следующий fetch скачает нормальный.
        """
        data = await asyncio.to_thread(_read_or_none, self._chunk_path(chunk_digest))
        if data is not None and await asyncio.to_thread(digest, data) == chunk_digest:
            return data
        await self._lose(chunk_digest, corrupt=data is not None)
        return None

    async def has_intact_chunk(self, chunk_digest: str) -> bool:
        """Есть ли у нас целый кусок. Если файла нет совсем, даже не читаем."""
        return self.has_chunk(chunk_digest) and await self.read_chunk(chunk_digest) is not None

    async def audit(self, manifest: Manifest) -> bool:
        """Перечитываем все куски файла. False, если хоть один сгнил, пропал
        или по длине не совпадает с тем, что написано в манифесте.

        Проходим до конца, а не до первой ошибки, чтобы разом выкинуть всё битое.
        """
        intact = True
        for ref in {ref.digest: ref for ref in manifest.chunks}.values():
            data = await self.read_chunk(ref.digest)
            if data is None:
                intact = False
            elif len(data) != ref.size:
                # Кусок целый, это манифест врёт. Такой файл не раздаём.
                self._complete.pop(manifest.cid, None)
                intact = False
        return intact

    async def write_chunk(self, data: bytes) -> str:
        chunk_digest = digest(data)
        if not await self.has_intact_chunk(chunk_digest):
            await asyncio.to_thread(_atomic_write, self._chunk_path(chunk_digest), data)
        return chunk_digest

    async def read_manifest(self, cid: str) -> bytes | None:
        return await asyncio.to_thread(_read_or_none, self._manifest_path(cid))

    async def commit(self, raw: bytes, manifest: Manifest) -> None:
        """Объявляем файл своим. Все куски к этому моменту уже должны быть на диске,
        и каждый ровно той длины, что в манифесте. Иначе файл соберётся не того
        размера, что обещали, и Content-Length будет врать."""
        missing = [ref for ref in manifest.chunks if self._size_on_disk(ref.digest) is None]
        if missing:
            raise RuntimeError(f"cannot commit {manifest.name}: {len(missing)} chunks missing")
        for ref in manifest.chunks:
            actual = self._size_on_disk(ref.digest)
            if actual != ref.size:
                raise IntegrityError(
                    f"{manifest.name}: chunk {ref.digest[:12]} is {actual} bytes, manifest says {ref.size}"
                )
        cid = digest(raw)
        await asyncio.to_thread(_atomic_write, self._manifest_path(cid), raw)
        self._complete[cid] = manifest

    async def ingest(self, source: Readable, *, name: str, chunk_size: int) -> Manifest:
        refs: list[ChunkRef] = []
        total = 0
        async for block in split(source, chunk_size):
            refs.append(ChunkRef(digest=await self.write_chunk(block), size=len(block)))
            total += len(block)

        manifest = Manifest(name=name, size=total, chunk_size=chunk_size, chunks=tuple(refs))
        await self.commit(manifest.encode(), manifest)
        return manifest

    async def stream(self, manifest: Manifest) -> AsyncIterator[bytes]:
        for ref in manifest.chunks:
            data = await self.read_chunk(ref.digest)
            if data is None:
                raise FileNotFoundError(f"chunk {ref.digest} vanished from the store")
            yield data

    async def _lose(self, chunk_digest: str, *, corrupt: bool) -> None:
        if corrupt:
            log.warning("chunk %s is corrupt on disk, discarding it", chunk_digest[:12])
            await asyncio.to_thread(self._chunk_path(chunk_digest).unlink, missing_ok=True)

        for cid, manifest in list(self._complete.items()):
            if any(ref.digest == chunk_digest for ref in manifest.chunks):
                del self._complete[cid]
                log.warning("%s lost chunk %s, no longer serving it", manifest.name, chunk_digest[:12])

    def _scan(self) -> None:
        self._chunks.mkdir(parents=True, exist_ok=True)
        self._manifests.mkdir(parents=True, exist_ok=True)
        for path in self._manifests.glob("*.json"):
            try:
                manifest = Manifest.decode(path.read_bytes(), expect=path.stem)
            except ValueError:
                log.warning("ignoring damaged manifest %s", path.name)
                continue
            if all(self._size_on_disk(ref.digest) == ref.size for ref in manifest.chunks):
                self._complete[path.stem] = manifest

    def _size_on_disk(self, chunk_digest: str) -> int | None:
        try:
            return self._chunk_path(chunk_digest).stat().st_size
        except FileNotFoundError:
            return None

    def _chunk_path(self, chunk_digest: str) -> Path:
        if not is_digest(chunk_digest):
            raise ValueError(f"not a chunk digest: {chunk_digest!r}")
        return self._chunks / chunk_digest[:2] / chunk_digest

    def _manifest_path(self, cid: str) -> Path:
        if not is_digest(cid):
            raise ValueError(f"not a content id: {cid!r}")
        return self._manifests / f"{cid}.json"


def _read_or_none(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)
