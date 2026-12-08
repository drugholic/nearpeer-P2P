"""Как ведут себя несколько узлов, которые по-честному общаются через HTTP."""

import asyncio
import random
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from starlette.responses import PlainTextResponse, Response, StreamingResponse
from starlette.types import Receive, Scope, Send

from meshkit import Bytes, Mesh, ShareFn
from nearpeer.content import ChunkRef, Manifest, digest
from nearpeer.node import Node
from nearpeer.protocol import PeerInfo
from nearpeer.swarm import FetchError, NoHolders
from nearpeer.transport import PeerError


@pytest.fixture
async def triangle(mesh: Mesh) -> Mesh:
    """Франкфурт посередине, Дублин рядом, Вирджиния за океаном."""
    await mesh.spawn("fra", "eu-central")
    await mesh.spawn("dub", "eu-west", bootstrap=["fra"])
    await mesh.spawn("nyc", "us-east", bootstrap=["fra"])
    return mesh


async def test_nodes_discover_each_other_through_a_bootstrap_peer(triangle: Mesh) -> None:
    await triangle.converge()
    for name, node in triangle.nodes.items():
        assert {p.node_id for p in node.table.peers()} == set(triangle.nodes) - {name}


async def test_every_chunk_comes_from_the_nearest_holder(
    triangle: Mesh, share: ShareFn, payload: bytes
) -> None:
    fra, dub, nyc = (triangle.nodes[n] for n in ("fra", "dub", "nyc"))
    cid = await share(nyc, payload)
    assert await share(dub, payload) == cid
    await triangle.converge()

    report = await fra.fetch(cid)

    assert report.sources == {"dub": report.downloaded}
    manifest = fra.store.get_complete(cid)
    assert manifest is not None
    assert b"".join([block async for block in fra.store.stream(manifest)]) == payload


async def test_corrupt_peer_is_bypassed_and_penalised(
    triangle: Mesh, share: ShareFn, payload: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    fra, dub, nyc = (triangle.nodes[n] for n in ("fra", "dub", "nyc"))
    cid = await share(nyc, payload)
    await share(dub, payload)
    await triangle.converge()

    async def rotten(chunk_digest: str) -> bytes:
        return b"\x00" * 4096

    monkeypatch.setattr(dub.store, "read_chunk", rotten)

    report = await fra.fetch(cid)

    assert report.sources == {"nyc": report.downloaded}
    dub_seen_by_fra = fra.table.get("dub")
    assert dub_seen_by_fra is not None
    assert dub_seen_by_fra.failures > 0


async def test_unreachable_holder_falls_back_to_the_next_one(
    triangle: Mesh, share: ShareFn, payload: bytes
) -> None:
    fra, dub, nyc = (triangle.nodes[n] for n in ("fra", "dub", "nyc"))
    cid = await share(nyc, payload)
    await share(dub, payload)
    await triangle.converge()

    triangle.transport.detach("dub.test")
    report = await fra.fetch(cid)

    assert report.sources == {"nyc": report.downloaded}


async def test_a_fetched_file_is_reshared(triangle: Mesh, share: ShareFn, payload: bytes) -> None:
    fra = triangle.nodes["fra"]
    cid = await share(triangle.nodes["nyc"], payload)
    await triangle.converge()
    await fra.fetch(cid)

    # Новенький во Франкфурте теперь качает у соседа, а не из Америки.
    ber = await triangle.spawn("ber", "eu-central", bootstrap=["fra"])
    await triangle.converge()
    report = await ber.fetch(cid)

    assert report.sources == {"fra": report.downloaded}


async def test_fetching_something_nobody_has(triangle: Mesh) -> None:
    with pytest.raises(NoHolders):
        await triangle.nodes["fra"].fetch("0" * 64)


async def test_http_api_share_fetch_download(triangle: Mesh, payload: bytes) -> None:
    await triangle.converge()
    nyc, fra = triangle.api("nyc"), triangle.api("fra")

    stored = (await nyc.post("/files", files={"file": ("data.bin", payload)})).json()
    await triangle.converge()

    missing = await fra.get(f"/files/{stored['cid']}")
    assert missing.status_code == 404

    report = (await fra.post(f"/files/{stored['cid']}/fetch")).json()
    assert report["sources"] == {"nyc": stored["chunks"]}

    download = await fra.get(f"/files/{stored['cid']}")
    assert download.status_code == 200
    assert download.content == payload
    assert "data.bin" in download.headers["content-disposition"]

    peers = (await fra.get("/peers")).json()
    assert [p["node_id"] for p in peers] == ["dub", "nyc"]


async def test_api_rejects_malformed_ids(triangle: Mesh) -> None:
    fra = triangle.api("fra")
    assert (await fra.get("/files/not-a-hash")).status_code == 422
    assert (await fra.get("/mesh/chunks/..%2F..%2Fsecret")).status_code in {404, 422}


async def test_gossip_from_a_future_protocol_is_refused(triangle: Mesh) -> None:
    fra = triangle.api("fra")
    envelope = {
        "version": 99,
        "sender": {"node_id": "x", "url": "http://x.test", "region": "eu-west"},
    }
    assert (await fra.post("/mesh/gossip", json=envelope)).status_code == 409


def chunk_file(node: Node, chunk_digest: str) -> Path:
    return node.settings.data_dir / "chunks" / chunk_digest[:2] / chunk_digest


async def fetched_by_fra(triangle: Mesh, share: ShareFn, payload: bytes) -> tuple[Node, str, Manifest]:
    fra = triangle.nodes["fra"]
    cid = await share(triangle.nodes["dub"], payload)
    await triangle.converge()
    await fra.fetch(cid)
    manifest = fra.store.get_complete(cid)
    assert manifest is not None
    return fra, cid, manifest


@pytest.mark.parametrize("damage", ["corrupt", "delete"])
async def test_plain_fetch_repairs_a_damaged_local_copy(
    triangle: Mesh, share: ShareFn, payload: bytes, damage: str
) -> None:
    fra, cid, manifest = await fetched_by_fra(triangle, share, payload)
    victim = chunk_file(fra, manifest.chunks[1].digest)
    if damage == "corrupt":
        victim.write_bytes(b"bit rot")
    else:
        victim.unlink()

    # Ничего заранее не трогаем, просто fetch, как сделал бы человек.
    report = await fra.fetch(cid)

    assert report.downloaded == 1
    repaired = fra.store.get_complete(cid)
    assert repaired is not None
    assert b"".join([block async for block in fra.store.stream(repaired)]) == payload


async def test_node_stops_advertising_a_file_once_a_chunk_goes_missing(
    triangle: Mesh, share: ShareFn, payload: bytes
) -> None:
    fra, cid, manifest = await fetched_by_fra(triangle, share, payload)
    chunk_file(fra, manifest.chunks[0].digest).unlink()

    response = await triangle.api("fra").get(f"/mesh/chunks/{manifest.chunks[0].digest}")

    assert response.status_code == 404
    assert cid not in fra.info.holdings


async def test_garbage_from_bootstrap_does_not_kill_startup(mesh: Mesh) -> None:
    async def liar(scope: Scope, receive: Receive, send: Send) -> None:
        await PlainTextResponse("i am not json")(scope, receive, send)

    mesh.transport.attach("liar.test", liar)

    node = await mesh.spawn("fra", "eu-central", bootstrap=["liar"])

    assert len(node.table) == 0


async def test_successful_pings_win_a_recovered_peer_back(triangle: Mesh) -> None:
    fra = triangle.nodes["fra"]
    await triangle.converge()
    dub = fra.table.get("dub")
    assert dub is not None
    dub.failures = 6
    assert fra.router.route(dub).cost > 50 * fra.router.route(dub).rtt_ms

    for _ in range(6):
        await fra.probe_round()

    # Штрафа больше нет, цена это чистая задержка.
    assert dub.failures == 0
    assert fra.router.route(dub).cost == fra.router.route(dub).rtt_ms


@pytest.mark.parametrize("honest_length", [True, False], ids=["content-length", "endless-stream"])
async def test_oversized_reply_is_cut_off_instead_of_buffered(mesh: Mesh, honest_length: bool) -> None:
    fra = await mesh.spawn("fra", "eu-central")

    async def flood() -> AsyncIterator[bytes]:
        for _ in range(1000):
            yield b"\x00" * 4096

    async def hog(scope: Scope, receive: Receive, send: Send) -> None:
        if honest_length:
            response: Response = Response(b"\x00" * (50 * 4096))
        else:
            # Без content-length: понять, что ответ жирный, можно только по ходу чтения.
            response = StreamingResponse(flood())
        await response(scope, receive, send)

    mesh.transport.attach("hog.test", hog)

    with pytest.raises(PeerError, match="larger than"):
        await fra.client.chunk("http://hog.test", "a" * 64, size=4096)
    # Сколько байт успел отправить сосед, тут не проверить: тестовый ASGITransport
    # сначала собирает ответ целиком. На настоящем сокете клиент рвёт соединение раньше.


async def test_a_good_holder_is_found_behind_many_bad_ones(
    mesh: Mesh, share: ShareFn, payload: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    fra = await mesh.spawn("fra", "eu-central")
    liars = [
        ("ber", "eu-central"),
        ("dub", "eu-west"),
        ("sto", "eu-north"),
        ("msk", "ru-central"),
        ("dxb", "me-central"),
    ]
    for name, region in [*liars, ("syd", "au-east")]:
        node = await mesh.spawn(name, region, bootstrap=["fra"])
        await share(node, payload)

    async def rotten(chunk_digest: str) -> bytes:
        return b"\x00" * 4096

    for name, _ in liars:
        monkeypatch.setattr(mesh.nodes[name].store, "read_chunk", rotten)
    await mesh.converge()

    report = await fra.fetch(await share(mesh.nodes["syd"], payload))

    assert report.sources == {"syd": report.downloaded}


async def test_concurrent_downloads_share_one_node_wide_limit(
    triangle: Mesh, share: ShareFn, monkeypatch: pytest.MonkeyPatch
) -> None:
    fra, nyc = triangle.nodes["fra"], triangle.nodes["nyc"]
    cids = [await share(nyc, random.Random(seed).randbytes(4096 * 6), f"f{seed}") for seed in range(3)]
    await triangle.converge()

    in_flight = peak = 0
    real_chunk = fra.client.chunk

    async def counting_chunk(base_url: str, chunk_digest: str, *, size: int) -> bytes:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            await asyncio.sleep(0.005)
            return await real_chunk(base_url, chunk_digest, size=size)
        finally:
            in_flight -= 1

    monkeypatch.setattr(fra.client, "chunk", counting_chunk)
    await asyncio.gather(*(fra.fetch(cid) for cid in cids))

    assert peak == fra.settings.max_parallel_chunks


async def test_mesh_reassembles_after_the_bootstrap_node_restarts(mesh: Mesh) -> None:
    await mesh.spawn("fra", "eu-central")
    dub = await mesh.spawn("dub", "eu-west", bootstrap=["fra"])
    nyc = await mesh.spawn("nyc", "us-east", bootstrap=["fra"])
    await mesh.converge()

    # fra пропадает надолго, соседи выкидывают его по таймауту.
    await mesh.kill("fra")
    for node in (dub, nyc):
        gone = node.table.get("fra")
        assert gone is not None
        gone.last_seen = -1e9
    await mesh.converge()
    assert "fra" not in dub.table

    # fra поднимается с пустой памятью и сам ни к кому не стучится.
    fra = await mesh.spawn("fra", "eu-central")
    await mesh.converge()

    assert {p.node_id for p in fra.table.peers()} == {"dub", "nyc"}
    assert "fra" in dub.table
    assert "fra" in nyc.table


async def test_a_peer_with_a_broken_address_is_skipped(
    triangle: Mesh, share: ShareFn, payload: bytes
) -> None:
    fra = triangle.nodes["fra"]
    cid = await share(triangle.nodes["nyc"], payload)
    await triangle.converge()

    # Запись мимо валидации, как будто как-то пролезла. Регион рядом, чтобы её выбрали первой.
    broken = PeerInfo.model_construct(
        node_id="bad",
        url="http://bad:INVALID",
        region="eu-central",
        generation=1,
        heartbeat=1,
        holdings=[cid],
    )
    fra.table.merge([broken])

    response = await triangle.api("fra").post(f"/files/{cid}/fetch")

    assert response.status_code == 200
    assert list(response.json()["sources"]) == ["nyc"]


async def test_gossip_drops_a_broken_record_but_keeps_the_rest(triangle: Mesh) -> None:
    fra = triangle.nodes["fra"]
    envelope = {
        "sender": {"node_id": "ams", "url": "http://ams.test", "region": "eu-west"},
        "peers": [
            {"node_id": "bad-port", "url": "http://bad:INVALID", "region": "eu-west"},
            {"node_id": "bad-scheme", "url": "ftp://files.test", "region": "eu-west"},
            {"node_id": "bad-junk", "url": "not a url at all", "region": "eu-west"},
            {"node_id": "ok", "url": "http://ok.test", "region": "eu-west"},
        ],
    }

    response = await triangle.api("fra").post("/mesh/gossip", json=envelope)

    assert response.status_code == 200
    assert {p.node_id for p in fra.table.peers()} == {"dub", "nyc", "ams", "ok"}


async def test_manifest_lying_about_chunk_size_is_refused(triangle: Mesh) -> None:
    fra, dub = triangle.nodes["fra"], triangle.nodes["dub"]
    data = b"8 bytes!"
    await fra.share(Bytes(data), "real.bin")
    await dub.share(Bytes(data), "real.bin")

    lie = Manifest(name="lie.bin", size=5, chunk_size=8, chunks=(ChunkRef(digest=digest(data), size=5),))
    # dub раздаёт враньё: кладём манифест мимо проверок его хранилища.
    (dub.settings.data_dir / "manifests" / f"{lie.cid}.json").write_bytes(lie.encode())
    dub.store._complete[lie.cid] = lie
    await triangle.converge()

    with pytest.raises(FetchError, match="manifest says 5"):
        await fra.fetch(lie.cid)
    assert fra.store.get_complete(lie.cid) is None
