import pytest

from nearpeer.api.wan import Uplink
from nearpeer.mesh import Peer, RandomRouter, Router
from nearpeer.mesh.regions import REGIONS, SAME_REGION_RTT_MS, UNKNOWN_RTT_MS, estimate_rtt_ms
from nearpeer.protocol import PeerInfo


def peer(node_id: str, region: str, **state: float) -> Peer:
    p = Peer(info=PeerInfo(node_id=node_id, url=f"http://{node_id}", region=region), last_seen=0)
    for key, value in state.items():
        setattr(p, key, value)
    return p


class TestEstimates:
    def test_same_region_is_near(self) -> None:
        assert estimate_rtt_ms("eu-west", "eu-west") == SAME_REGION_RTT_MS

    def test_transatlantic_lands_in_a_realistic_band(self) -> None:
        # Франкфурт <-> Ашберн в жизни где-то 90 мс.
        assert 80 < estimate_rtt_ms("eu-central", "us-east") < 120

    def test_estimates_are_symmetric(self) -> None:
        for a in REGIONS:
            for b in REGIONS:
                assert estimate_rtt_ms(a, b) == pytest.approx(estimate_rtt_ms(b, a))

    def test_unknown_region_gets_a_pessimistic_default(self) -> None:
        assert estimate_rtt_ms("eu-central", "mars-north") == UNKNOWN_RTT_MS


class TestRouter:
    router = Router("eu-central")

    def ranked(self, *peers: Peer) -> list[str]:
        return [route.peer.node_id for route in self.router.rank(peers)]

    def test_geography_decides_before_anything_is_measured(self) -> None:
        assert self.ranked(peer("sgp", "ap-southeast"), peer("nyc", "us-east"), peer("dub", "eu-west")) == [
            "dub",
            "nyc",
            "sgp",
        ]

    def test_measurements_override_geography(self) -> None:
        congested = peer("dub", "eu-west", rtt_ms=180.0)
        assert self.ranked(congested, peer("nyc", "us-east")) == ["nyc", "dub"]

    def test_busy_peer_sheds_load_to_an_equally_close_one(self) -> None:
        busy = peer("a", "eu-central", inflight=4)
        assert self.ranked(busy, peer("b", "eu-central")) == ["b", "a"]

    def test_load_alone_never_sends_traffic_across_an_ocean(self) -> None:
        busy = peer("fra", "eu-central", inflight=8)
        assert self.ranked(busy, peer("nyc", "us-east")) == ["fra", "nyc"]

    def test_failing_peer_is_avoided_until_it_recovers(self) -> None:
        flaky = peer("dub", "eu-west", failures=4)
        assert self.ranked(flaky, peer("nyc", "us-east")) == ["nyc", "dub"]

        for _ in range(4):
            flaky.record_success()
        assert self.ranked(flaky, peer("nyc", "us-east")) == ["dub", "nyc"]

    def test_rtt_samples_are_smoothed(self) -> None:
        p = peer("x", "eu-west")
        p.observe_rtt(10)
        p.observe_rtt(110)
        assert p.rtt_ms == pytest.approx(40)


class TestRandomRouter:
    def test_ignores_distance(self) -> None:
        router = RandomRouter("eu-central", seed=1)
        peers = [peer("dub", "eu-west"), peer("sgp", "ap-southeast")]
        firsts = {router.best(peers).node_id for _ in range(50)}  # type: ignore[union-attr]
        assert firsts == {"dub", "sgp"}

    def test_failed_peers_go_last(self) -> None:
        router = RandomRouter("eu-central", seed=1)
        peers = [peer("dub", "eu-west", failures=2), peer("sgp", "ap-southeast")]
        for _ in range(20):
            assert router.best(peers).node_id == "sgp"  # type: ignore[union-attr]


def test_uplink_shares_one_rate() -> None:
    now = [0.0]
    link = Uplink(1000, clock=lambda: now[0])
    assert link.reserve(500) == pytest.approx(0.5)
    assert link.reserve(500) == pytest.approx(1.0)  # второй ответ ждёт первого
    now[0] = 5.0
    assert link.reserve(100) == pytest.approx(0.1)  # канал простаивал, очереди нет
