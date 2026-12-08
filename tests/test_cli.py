from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest

from nearpeer.cli import pull

CID = "a" * 64


def node_serving(body: bytes | Iterator[bytes], *, name: str = "movie.mkv", size: int = 100) -> httpx.Client:
    report = {"name": name, "size": size, "chunks": 1, "downloaded": 1, "elapsed_ms": 1, "sources": {"x": 1}}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json=report)
        return httpx.Response(200, content=body)

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://node.test")


def cut_off() -> Iterator[bytes]:
    yield b"first half of the mov"
    raise httpx.ReadError("connection reset by peer")


@pytest.fixture
def precious(tmp_path: Path) -> Path:
    target = tmp_path / "movie.mkv"
    target.write_bytes(b"my precious old file")
    return target


def test_dropped_connection_keeps_the_old_file(precious: Path) -> None:
    with node_serving(cut_off()) as client, pytest.raises(httpx.ReadError):
        pull(client, CID, precious)

    assert precious.read_bytes() == b"my precious old file"
    assert list(precious.parent.iterdir()) == [precious]


def test_short_body_is_not_saved(precious: Path) -> None:
    with node_serving(b"too short") as client, pytest.raises(httpx.RemoteProtocolError, match="got 9 of 100"):
        pull(client, CID, precious)

    assert precious.read_bytes() == b"my precious old file"
    assert list(precious.parent.iterdir()) == [precious]


def test_complete_download_replaces_the_file(precious: Path) -> None:
    with node_serving(b"x" * 100) as client:
        _, saved = pull(client, CID, precious)

    assert saved == precious
    assert precious.read_bytes() == b"x" * 100


def test_name_from_the_node_cannot_escape_the_current_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with node_serving(b"x" * 100, name="../../evil.sh") as client:
        _, saved = pull(client, CID, None)

    assert saved == Path("evil.sh")
    assert (tmp_path / "evil.sh").exists()
