from __future__ import annotations

from dataclasses import dataclass, field

from nearpeer.protocol import PeerInfo

# Насколько верим свежему замеру RTT. С 0.3 за пару пингов всё устаканивается,
# а один тормознутый пинг не перетрясёт все маршруты.
RTT_SMOOTHING = 0.3


@dataclass(slots=True, eq=False)
class Peer:
    """Чужой узел и всё, что мы про него сами узнали."""

    info: PeerInfo
    last_seen: float
    holdings: frozenset[str] = field(init=False)
    rtt_ms: float | None = None
    failures: int = 0
    inflight: int = 0

    def __post_init__(self) -> None:
        self.holdings = frozenset(self.info.holdings)

    @property
    def node_id(self) -> str:
        return self.info.node_id

    @property
    def url(self) -> str:
        return self.info.url

    @property
    def region(self) -> str:
        return self.info.region

    def refresh(self, info: PeerInfo, now: float) -> None:
        self.info = info
        self.holdings = frozenset(info.holdings)
        self.last_seen = now

    def observe_rtt(self, sample_ms: float) -> None:
        if self.rtt_ms is None:
            self.rtt_ms = sample_ms
        else:
            self.rtt_ms += RTT_SMOOTHING * (sample_ms - self.rtt_ms)

    def record_success(self) -> None:
        self.failures = max(0, self.failures - 1)

    def record_failure(self) -> None:
        self.failures += 1
