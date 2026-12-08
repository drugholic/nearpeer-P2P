import hashlib
import re

_DIGEST = re.compile(r"[0-9a-f]{64}")


class IntegrityError(ValueError):
    """Пришли байты, а хэш не сходится. Кто-то подсунул фигню."""


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def is_digest(value: str) -> bool:
    return _DIGEST.fullmatch(value) is not None
