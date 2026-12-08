from pathlib import Path

import pytest

from meshkit import Bytes
from nearpeer.content import ContentStore, IntegrityError, Manifest, digest
from nearpeer.content.chunker import split


class Trickle(Bytes):
    """Отдаёт данные по чуть-чуть, как медленный сокет."""

    async def read(self, size: int = -1) -> bytes:
        return await super().read(min(size, 7))


async def collect(reader: Bytes, chunk_size: int) -> list[bytes]:
    return [block async for block in split(reader, chunk_size)]


async def test_split_cuts_fixed_size_blocks_with_a_short_tail() -> None:
    blocks = await collect(Bytes(b"x" * 25), chunk_size=10)
    assert [len(b) for b in blocks] == [10, 10, 5]


async def test_split_boundaries_do_not_depend_on_read_sizes() -> None:
    data = bytes(range(256)) * 4
    assert await collect(Trickle(data), 100) == await collect(Bytes(data), 100)


async def test_split_of_empty_input_yields_nothing() -> None:
    assert await collect(Bytes(b""), chunk_size=10) == []


async def test_store_roundtrip(tmp_path: Path, payload: bytes) -> None:
    store = ContentStore(tmp_path)
    await store.open()

    manifest = await store.ingest(Bytes(payload), name="blob.bin", chunk_size=4096)

    assert manifest.size == len(payload)
    assert store.holdings() == [manifest.cid]
    assert b"".join([block async for block in store.stream(manifest)]) == payload


async def test_store_remembers_files_across_restarts(tmp_path: Path, payload: bytes) -> None:
    first = ContentStore(tmp_path)
    await first.open()
    manifest = await first.ingest(Bytes(payload), name="blob.bin", chunk_size=4096)

    second = ContentStore(tmp_path)
    await second.open()
    assert second.get_complete(manifest.cid) == manifest


async def test_identical_chunks_are_stored_once(tmp_path: Path) -> None:
    store = ContentStore(tmp_path)
    await store.open()

    manifest = await store.ingest(Bytes(b"a" * 4096 * 3), name="same.bin", chunk_size=4096)

    assert len({ref.digest for ref in manifest.chunks}) == 1
    assert len(list((tmp_path / "chunks").rglob("*"))) == 2  # одна папка и один кусок


async def test_store_rejects_path_like_digests(tmp_path: Path) -> None:
    store = ContentStore(tmp_path)
    with pytest.raises(ValueError, match="not a chunk digest"):
        await store.read_chunk("../../etc/passwd")


def test_manifest_cid_is_stable_and_tamper_evident() -> None:
    manifest = Manifest(name="a", size=0, chunk_size=3, chunks=())
    raw = manifest.encode()

    assert Manifest.decode(raw, expect=manifest.cid) == manifest
    assert manifest.cid == digest(raw)

    with pytest.raises(IntegrityError):
        Manifest.decode(raw.replace(b'"a"', b'"b"'), expect=manifest.cid)


def test_cid_survives_foreign_json_formatting() -> None:
    # Другая реализация может поставить поля в другом порядке или иначе расставить пробелы.
    # CID это хэш от пришедших байтов, так что меняться он не должен.
    raw = b'{ "chunks": [],\n  "chunk_size": 3, "size": 0, "name": "a" }'
    manifest = Manifest.decode(raw, expect=digest(raw))

    assert manifest.cid == digest(raw)
    assert manifest.encode() == raw


async def test_foreign_manifest_keeps_its_cid_across_restarts(tmp_path: Path) -> None:
    raw = b'{"size": 0, "name": "empty", "chunk_size": 8, "chunks": []}'
    store = ContentStore(tmp_path)
    await store.open()
    await store.commit(raw, Manifest.decode(raw))

    reopened = ContentStore(tmp_path)
    await reopened.open()
    assert reopened.holdings() == [digest(raw)]


GOOD = "a" * 64
OTHER = "b" * 64


@pytest.mark.parametrize(
    ("fields", "complaint"),
    [
        ({"size": -1, "chunks": []}, "greater than or equal"),
        ({"chunk_size": 0}, "greater than 0"),
        ({"size": 5}, "do not add up"),
        ({"size": 6, "chunks": [{"digest": GOOD, "size": 2}, {"digest": OTHER, "size": 4}]}, "only the last"),
        (
            {"size": 8, "chunks": [{"digest": GOOD, "size": 4}, {"digest": GOOD, "size": 3}]},
            "different sizes",
        ),
        ({"size": 5, "chunks": [{"digest": GOOD, "size": 5}]}, "larger than chunk_size"),
        ({"chunks": [{"digest": "../../x", "size": 4}]}, "pattern"),
        ({"name": "../../.bashrc"}, "path separators"),
        ({"name": ".."}, "path separators"),
        ({"extra": True}, "Extra inputs"),
    ],
)
def test_nonsense_manifests_are_rejected(fields: dict[str, object], complaint: str) -> None:
    sane: dict[str, object] = {
        "name": "f",
        "size": 4,
        "chunk_size": 4,
        "chunks": [{"digest": GOOD, "size": 4}],
    }
    with pytest.raises(ValueError, match=complaint):
        Manifest.model_validate({**sane, **fields})


async def test_corrupt_chunk_on_disk_is_discarded(tmp_path: Path, payload: bytes) -> None:
    store = ContentStore(tmp_path)
    await store.open()
    manifest = await store.ingest(Bytes(payload), name="blob.bin", chunk_size=4096)
    victim = manifest.chunks[2].digest
    (tmp_path / "chunks" / victim[:2] / victim).write_bytes(b"bit rot")

    assert await store.read_chunk(victim) is None
    assert not store.has_chunk(victim)
    assert store.holdings() == []


async def test_reingesting_repairs_a_corrupt_chunk(tmp_path: Path, payload: bytes) -> None:
    store = ContentStore(tmp_path)
    await store.open()
    manifest = await store.ingest(Bytes(payload), name="blob.bin", chunk_size=4096)
    victim = manifest.chunks[0].digest
    (tmp_path / "chunks" / victim[:2] / victim).write_bytes(b"bit rot")

    await store.ingest(Bytes(payload), name="blob.bin", chunk_size=4096)

    assert await store.read_chunk(victim) is not None
    assert store.holdings() == [manifest.cid]
