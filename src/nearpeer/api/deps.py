from typing import Annotated

from fastapi import Depends, Path, Request

from nearpeer.node import Node

HASH_PATTERN = r"^[0-9a-f]{64}$"


def get_node(request: Request) -> Node:
    node: Node = request.app.state.node
    return node


NodeDep = Annotated[Node, Depends(get_node)]
ContentId = Annotated[str, Path(pattern=HASH_PATTERN, description="SHA-256 of the manifest")]
ChunkDigest = Annotated[str, Path(pattern=HASH_PATTERN, description="SHA-256 of the chunk")]
