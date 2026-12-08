from __future__ import annotations

from fastapi import APIRouter, HTTPException, Response, status

from nearpeer.api.deps import ChunkDigest, ContentId, NodeDep
from nearpeer.protocol import PROTOCOL_VERSION, GossipEnvelope, Pong

router = APIRouter(prefix="/mesh", tags=["mesh"])


@router.get("/ping")
async def ping(node: NodeDep) -> Pong:
    return Pong(node_id=node.node_id, region=node.settings.region)


@router.post("/gossip")
async def gossip(node: NodeDep, envelope: GossipEnvelope) -> GossipEnvelope:
    if envelope.version != PROTOCOL_VERSION:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"protocol v{envelope.version} is not supported, this node speaks v{PROTOCOL_VERSION}",
        )
    return node.receive_gossip(envelope)


@router.get("/manifests/{cid}")
async def manifest(node: NodeDep, cid: ContentId) -> Response:
    raw = await node.store.read_manifest(cid)
    if raw is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "unknown content id")
    return Response(raw, media_type="application/json")


@router.get("/chunks/{chunk_digest}")
async def chunk(node: NodeDep, chunk_digest: ChunkDigest) -> Response:
    data = await node.store.read_chunk(chunk_digest)
    if data is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "unknown chunk")
    return Response(
        data,
        media_type="application/octet-stream",
        headers={"cache-control": "public, max-age=31536000, immutable"},
    )
