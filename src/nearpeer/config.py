import secrets
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from nearpeer.mesh.regions import REGIONS


class Settings(BaseSettings):
    """Настройки узла. Любое поле можно задать через ``NEARPEER_<ПОЛЕ>``."""

    model_config = SettingsConfigDict(env_prefix="NEARPEER_", env_file=".env", extra="ignore")

    node_id: str = Field(default_factory=lambda: secrets.token_hex(4))
    region: str = "eu-central"

    host: str = "127.0.0.1"
    port: int = 7400
    public_url: str | None = None
    data_dir: Path = Path("data")
    bootstrap: Annotated[list[str], NoDecode] = Field(default_factory=list)

    chunk_size: int = Field(default=1 << 20, gt=0)
    max_parallel_chunks: int = Field(default=8, gt=0)
    request_timeout: float = 10.0

    gossip_interval: float = 2.0
    gossip_fanout: int = 3
    probe_interval: float = 5.0
    peer_ttl: float = 30.0

    emulate_wan: bool = False
    # Только для экспериментов (bench/): ограничить исходящий канал узла и
    # сменить способ выбора пира на случайный, чтобы было с чем сравнивать.
    emulate_uplink_mbps: float | None = Field(default=None, gt=0)
    routing: Literal["cost", "random"] = "cost"
    routing_seed: int | None = None

    @property
    def advertised_url(self) -> str:
        return (self.public_url or f"http://{self.host}:{self.port}").rstrip("/")

    @field_validator("region")
    @classmethod
    def _known_region(cls, region: str) -> str:
        if region not in REGIONS:
            raise ValueError(f"unknown region {region!r}, expected one of: {', '.join(REGIONS)}")
        return region

    @field_validator("bootstrap", mode="before")
    @classmethod
    def _split_urls(cls, value: object) -> object:
        if isinstance(value, str):
            value = value.split(",")
        if isinstance(value, list | tuple):
            return [str(url).strip().rstrip("/") for url in value if str(url).strip()]
        return value
