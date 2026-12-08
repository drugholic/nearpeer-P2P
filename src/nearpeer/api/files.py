from __future__ import annotations

from urllib.parse import quote

from fastapi import APIRouter, HTTPException, UploadFile, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from nearpeer.api.deps import ContentId, NodeDep
from nearpeer.content import Manifest
from nearpeer.swarm import FetchError, FetchReport, NoHolders

router = APIRouter(prefix="/files", tags=["files"])


class StoredFile(BaseModel):
    cid: str
    name: str
    size: int
    chunks: int

    @classmethod
    def of(cls, cid: str, manifest: Manifest) -> StoredFile:
        return cls(cid=cid, name=manifest.name, size=manifest.size, chunks=len(manifest.chunks))


@router.post("", status_code=status.HTTP_201_CREATED)
async def share_file(node: NodeDep, file: UploadFile) -> StoredFile:
    """Режем файл на куски, кладём к себе и говорим всем, что он у нас есть."""
    manifest = await node.share(file, file.filename or "unnamed")
    return StoredFile.of(manifest.cid, manifest)


@router.get("")
async def list_files(node: NodeDep) -> list[StoredFile]:
    return [StoredFile.of(cid, manifest) for cid, manifest in node.store.files().items()]


@router.post("/{cid}/fetch")
async def fetch_file(node: NodeDep, cid: ContentId) -> FetchReport:
    """Тянем файл к себе с ближайших соседей, у кого он есть."""
    try:
        return await node.fetch(cid)
    except NoHolders as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(exc)) from exc
    except FetchError as exc:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, str(exc)) from exc


@router.get("/{cid}")
async def download_file(node: NodeDep, cid: ContentId) -> StreamingResponse:
    """Отдаём файл, если он лежит у нас целиком."""
    manifest = node.store.get_complete(cid)
    if manifest is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"{cid} is not held here; POST /files/{cid}/fetch to pull it from the mesh",
        )
    return StreamingResponse(
        node.store.stream(manifest),
        media_type="application/octet-stream",
        headers={
            "content-length": str(manifest.size),
            "content-disposition": f"attachment; filename*=UTF-8''{quote(manifest.name)}",
        },
    )
