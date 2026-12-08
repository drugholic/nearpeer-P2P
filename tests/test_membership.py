import pytest

from nearpeer.config import Settings
from nearpeer.mesh import PeerTable
from nearpeer.protocol import PeerInfo


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def claim(node_id: str, heartbeat: int, generation: int = 1, holdings: tuple[str, ...] = ()) -> PeerInfo:
    return PeerInfo(
        node_id=node_id,
        url=f"http://{node_id}",
        region="eu-west",
        generation=generation,
        heartbeat=heartbeat,
        holdings=list(holdings),
    )


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def table(clock: Clock) -> PeerTable:
    return PeerTable("me", ttl=10, clock=clock)


def test_merge_reports_only_new_peers(table: PeerTable) -> None:
    assert [p.node_id for p in table.merge([claim("a", 1), claim("b", 1)])] == ["a", "b"]
    assert table.merge([claim("a", 2)]) == []
    assert len(table) == 2


def test_we_never_add_ourselves(table: PeerTable) -> None:
    table.merge([claim("me", 1)])
    assert "me" not in table


def test_older_claims_are_ignored(table: PeerTable) -> None:
    table.merge([claim("a", 5, holdings=("new",))])
    table.merge([claim("a", 3, holdings=("old",))])

    peer = table.get("a")
    assert peer is not None
    assert peer.holdings == {"new"}


def test_restart_outranks_previous_life(table: PeerTable) -> None:
    table.merge([claim("a", heartbeat=900, generation=1)])
    table.merge([claim("a", heartbeat=1, generation=2, holdings=("fresh",))])

    peer = table.get("a")
    assert peer is not None
    assert peer.holdings == {"fresh"}


def test_silent_peers_are_evicted(table: PeerTable, clock: Clock) -> None:
    table.merge([claim("a", 1), claim("b", 1)])
    clock.now = 8
    table.merge([claim("b", 2)])
    clock.now = 12

    assert [p.node_id for p in table.evict_stale()] == ["a"]
    assert "a" not in table
    assert "b" in table


def test_stale_gossip_cannot_resurrect_the_dead(table: PeerTable, clock: Clock) -> None:
    table.merge([claim("a", 7)])
    clock.now = 20
    table.evict_stale()

    table.merge([claim("a", 7)])
    assert "a" not in table

    table.merge([claim("a", 8)])
    assert "a" in table


def test_holders_filters_by_content(table: PeerTable) -> None:
    table.merge([claim("a", 1, holdings=("x",)), claim("b", 1, holdings=("y",))])
    assert [p.node_id for p in table.holders("x")] == ["a"]


def test_bootstrap_accepts_a_comma_separated_env_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEARPEER_BOOTSTRAP", "http://a:7400/, http://b:7400")
    assert Settings(_env_file=None).bootstrap == ["http://a:7400", "http://b:7400"]


def test_unknown_region_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown region"):
        Settings(_env_file=None, region="atlantis")
