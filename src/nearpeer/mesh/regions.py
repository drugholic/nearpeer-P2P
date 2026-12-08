"""Просто география, чтобы было с чего начать, пока ничего не замерили.

Узел ещё никого не пинговал, а качать откуда-то уже надо. Расстояние между
городами с дата-центрами оказывается нормальной прикидкой для RTT,
а через пару секунд её всё равно заменят настоящие замеры.
"""

import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Region:
    code: str
    city: str
    lat: float
    lon: float


REGIONS: dict[str, Region] = {
    r.code: r
    for r in (
        Region("us-east", "Ashburn", 39.04, -77.49),
        Region("us-west", "Portland", 45.52, -122.68),
        Region("sa-east", "Sao Paulo", -23.55, -46.63),
        Region("eu-west", "Dublin", 53.35, -6.26),
        Region("eu-central", "Frankfurt", 50.11, 8.68),
        Region("eu-north", "Stockholm", 59.33, 18.07),
        Region("ru-central", "Moscow", 55.76, 37.62),
        Region("me-central", "Dubai", 25.20, 55.27),
        Region("ap-south", "Mumbai", 19.08, 72.88),
        Region("ap-southeast", "Singapore", 1.35, 103.82),
        Region("ap-northeast", "Tokyo", 35.68, 139.69),
        Region("au-east", "Sydney", -33.87, 151.21),
    )
}

EARTH_RADIUS_KM = 6371.0

# Свет по оптике летит примерно 200 км за мс, а кабель никогда не идёт по прямой.
# Обычно считают, что путь в 1.5 раза длиннее, вот и мы так считаем.
FIBER_KM_PER_MS = 200.0 / 1.5
SAME_REGION_RTT_MS = 2.0
ROUTER_OVERHEAD_MS = 5.0
UNKNOWN_RTT_MS = 150.0


def distance_km(a: Region, b: Region) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (a.lat, a.lon, b.lat, b.lon))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(h))


def estimate_rtt_ms(src: str, dst: str) -> float:
    a, b = REGIONS.get(src), REGIONS.get(dst)
    if a is None or b is None:
        return UNKNOWN_RTT_MS
    if a == b:
        return SAME_REGION_RTT_MS
    return 2 * distance_km(a, b) / FIBER_KM_PER_MS + ROUTER_OVERHEAD_MS
