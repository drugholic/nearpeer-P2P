from __future__ import annotations

from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, field_validator, model_validator

from nearpeer.content.integrity import IntegrityError, digest

# Манифест присылает чужой пир, и написать там он может что угодно.
# Хэш сошёлся, значит байты по дороге не побились, но это не значит, что внутри не бред.
# Поэтому проверяем всё так, будто прислал вредитель.
MAX_CHUNK_SIZE = 64 << 20
MAX_NAME_LENGTH = 255

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class ChunkRef(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    digest: Sha256
    size: int = Field(gt=0, le=MAX_CHUNK_SIZE)


class Manifest(BaseModel):
    """Описание файла: какие куски и в каком порядке.

    Файл узнаём по CID, это SHA-256 от байтов манифеста. Когда манифест
    приходит к нам, храним ровно те байты, что пришли, и заново его не собираем.
    А то другая версия pydantic соберёт JSON чуть иначе, и CID уплывёт.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    size: int = Field(ge=0)
    chunk_size: int = Field(gt=0, le=MAX_CHUNK_SIZE)
    chunks: tuple[ChunkRef, ...]

    _raw: bytes = PrivateAttr(default=b"")

    def model_post_init(self, context: object, /) -> None:
        self._raw = self.model_dump_json().encode()

    @property
    def cid(self) -> str:
        return digest(self._raw)

    def encode(self) -> bytes:
        return self._raw

    @classmethod
    def decode(cls, raw: bytes, *, expect: str | None = None) -> Manifest:
        if expect is not None and digest(raw) != expect:
            raise IntegrityError(f"manifest does not hash to {expect}")
        manifest = cls.model_validate_json(raw)
        manifest._raw = raw
        return manifest

    @field_validator("name")
    @classmethod
    def _plain_file_name(cls, name: str) -> str:
        # CLI сохраняет файл под этим именем, так что никаких путей тут быть не должно.
        if "/" in name or "\\" in name or "\x00" in name or name in {".", ".."}:
            raise ValueError("file name must not contain path separators")
        return name

    @model_validator(mode="after")
    def _chunks_add_up(self) -> Self:
        sizes: dict[str, int] = {}
        for ref in self.chunks:
            # Одинаковый хэш значит одинаковые байты, а значит и одинаковая длина.
            if sizes.setdefault(ref.digest, ref.size) != ref.size:
                raise ValueError(f"chunk {ref.digest[:12]} is listed with different sizes")
        if sum(ref.size for ref in self.chunks) != self.size:
            raise ValueError("chunk sizes do not add up to the file size")
        if self.chunks:
            *body, last = self.chunks
            if any(ref.size != self.chunk_size for ref in body):
                raise ValueError("only the last chunk may be shorter than chunk_size")
            if last.size > self.chunk_size:
                raise ValueError("last chunk is larger than chunk_size")
        return self
