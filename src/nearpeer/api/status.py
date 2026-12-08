from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

from nearpeer.api.deps import NodeDep
from nearpeer.mesh import Route

router = APIRouter(tags=["status"])


class Health(BaseModel):
    status: str
    node_id: str
    region: str
    peers: int
    files: int


class PeerView(BaseModel):
    node_id: str
    region: str
    url: str
    rtt_ms: float
    measured: bool
    cost: float
    failures: int
    files: int

    @classmethod
    def of(cls, route: Route) -> PeerView:
        peer = route.peer
        return cls(
            node_id=peer.node_id,
            region=peer.region,
            url=peer.url,
            rtt_ms=round(route.rtt_ms, 2),
            measured=route.measured,
            cost=round(route.cost, 2),
            failures=peer.failures,
            files=len(peer.holdings),
        )


@router.get("/health")
async def health(node: NodeDep) -> Health:
    return Health(
        status="ok",
        node_id=node.node_id,
        region=node.settings.region,
        peers=len(node.table),
        files=len(node.store.holdings()),
    )


@router.get("/peers")
async def list_peers(node: NodeDep) -> list[PeerView]:
    """Соседи, сверху те, до кого дешевле всего."""
    return [PeerView.of(route) for route in node.router.rank(node.table.peers())]
