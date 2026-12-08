"""Формат, на котором узлы общаются между собой через ``/mesh/*``."""

from __future__ import annotations

import logging

import httpx
from pydantic import BaseModel, Field, ValidationError, field_validator

log = logging.getLogger(__name__)

PROTOCOL_VERSION = 1

NODE_HEADER = "x-nearpeer-node"
REGION_HEADER = "x-nearpeer-region"


class PeerInfo(BaseModel):
    """Что узел говорит про себя и что другие пересказывают про него.

    По ``(generation, heartbeat)`` понимаем, какая запись свежее. generation
    ставится при запуске процесса, heartbeat растёт каждый раунд gossip.
    Так что перезапущенный узел всегда главнее своей старой версии.
    """

    node_id: str = Field(min_length=1, max_length=64)
    url: str
    region: str
    generation: int = 0
    heartbeat: int = 0
    holdings: list[str] = Field(default_factory=list)

    @property
    def version(self) -> tuple[int, int]:
        return self.generation, self.heartbeat

    @field_validator("url")
    @classmethod
    def _reachable_looking_url(cls, url: str) -> str:
        # Адрес приходит от чужих людей, а мы потом по нему ходим. Пусть хотя бы
        # будет похож на адрес, а не на "http://bad:INVALID".
        try:
            parsed = httpx.URL(url)
        except httpx.InvalidURL as exc:
            raise ValueError(f"bad peer url {url!r}: {exc}") from exc
        if parsed.scheme not in {"http", "https"} or not parsed.host:
            raise ValueError(f"bad peer url {url!r}: need http(s)://host[:port]")
        return url.rstrip("/")


class GossipEnvelope(BaseModel):
    version: int = PROTOCOL_VERSION
    sender: PeerInfo
    peers: list[PeerInfo] = Field(default_factory=list)

    @field_validator("peers", mode="before")
    @classmethod
    def _skip_broken_rumours(cls, value: object) -> object:
        # Сосед может пересказать нам кривую запись про кого-то третьего. Из-за
        # неё не выкидываем весь конверт, а то один сломанный узел испортит
        # общение между всеми честными. Выкидываем только саму кривую запись.
        if not isinstance(value, list):
            return value
        kept: list[PeerInfo] = []
        for item in value:
            try:
                kept.append(PeerInfo.model_validate(item))
            except ValidationError as exc:
                log.debug("dropping a broken peer record from gossip: %s", exc.errors()[0]["msg"])
        return kept


class Pong(BaseModel):
    node_id: str
    region: str
