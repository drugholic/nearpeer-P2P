"""Эксперимент: правда ли качать у ближайшего быстрее.

Поднимает настоящие процессы nearpeer (каждый на своём порту, с эмуляцией WAN
и узким исходящим каналом), раскладывает файл по сидам и одновременно качает
его на нескольких клиентах. Сравниваем три способа:

  single   файл лежит только на origin, все качают с него
  random   файл на всех сидах, кусок берём у случайного
  nearest  файл на всех сидах, текущий выбор по цене (rtt, загрузка, ошибки)

и три сценария:

  fair     у всех сидов одинаковый канал
  trap     ближайший к части клиентов сид сидит на узком канале
  failure  как fair, но через секунду после старта убиваем fra
  staggered как fair, но клиенты приходят по одному, а не разом. Канал не
           забит, и те, кто уже скачал, сами становятся источниками

запуск:  python bench/experiment.py --trials 3
"""

import argparse
import asyncio
import json
import os
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nearpeer.mesh.regions import estimate_rtt_ms  # noqa: E402

CHUNK = 256 << 10
FILE_SIZE = 16 << 20
BASE_PORT = 7600

# id, регион, канал в Мбит/с. origin это "сервер", остальные сиды это реплики
SEEDS = [
    ("origin", "us-east", 40),
    ("fra", "eu-central", 20),
    ("sgp", "ap-southeast", 20),
    ("sto", "eu-north", 20),
]
CLIENTS = [
    ("msk", "ru-central"),
    ("arn", "eu-north"),
    ("dub", "eu-west"),
    ("mum", "ap-south"),
    ("tok", "ap-northeast"),
]
CLIENT_MBPS = 20
TRAP_MBPS = 4  # sto в сценарии trap

KEEP = False

REGION = dict([(s[0], s[1]) for s in SEEDS] + CLIENTS)


def spawn(workdir, idx, node_id, region, mbps, routing, seed):
    port = BASE_PORT + idx
    env = dict(os.environ)
    env.update(
        NEARPEER_EMULATE_UPLINK_MBPS=str(mbps),
        NEARPEER_ROUTING=routing,
        NEARPEER_ROUTING_SEED=str(seed),
        NEARPEER_CHUNK_SIZE=str(CHUNK),
        NEARPEER_GOSSIP_INTERVAL="0.5",
        NEARPEER_PROBE_INTERVAL="1",
        NEARPEER_REQUEST_TIMEOUT="30",
    )
    args = [sys.executable, "-m", "nearpeer", "serve", "--node-id", node_id, "--region", region,
            "--port", str(port), "--data-dir", str(workdir / node_id), "--emulate-wan", "--log-level", "warning"]
    if idx:
        args += ["--bootstrap", f"http://127.0.0.1:{BASE_PORT}"]
    log = open(workdir / f"{node_id}.log", "w")
    proc = subprocess.Popen(args, cwd=workdir, env=env, stdout=log, stderr=subprocess.STDOUT)
    return proc, f"http://127.0.0.1:{port}"


async def wait_until(check, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if await check():
            return
        await asyncio.sleep(0.3)
    raise RuntimeError("mesh did not converge in time")


async def trial(scenario, strategy, seed, payload):
    workdir = Path(tempfile.mkdtemp(prefix=f"nearpeer-{scenario}-{strategy}-"))
    routing = "random" if strategy == "random" else "cost"
    procs, urls = {}, {}
    nodes = [(n, r, (TRAP_MBPS if scenario == "trap" and n == "sto" else m)) for n, r, m in SEEDS]
    nodes += [(n, r, CLIENT_MBPS) for n, r in CLIENTS]
    for i, (n, r, m) in enumerate(nodes):
        procs[n], urls[n] = spawn(workdir, i, n, r, m, routing, seed * 100 + i)

    try:
        async with httpx.AsyncClient(timeout=120) as http:

            async def all_up():
                for u in urls.values():
                    try:
                        await http.get(u + "/health")
                    except httpx.TransportError:
                        return False
                return True

            await wait_until(all_up)

            seeds = ["origin"] if strategy == "single" else [s[0] for s in SEEDS]
            cid = None
            for s in seeds:
                r = await http.post(urls[s] + "/files", files={"file": ("payload.bin", payload)})
                cid = r.json()["cid"]

            # ждём, пока каждый клиент узнает про всех сидов и успеет их попинговать
            async def converged():
                for c, _ in CLIENTS:
                    peers = (await http.get(urls[c] + "/peers")).json()
                    holders = [p for p in peers if p["node_id"] in seeds and p["files"] > 0 and p["measured"]]
                    if len(holders) < len(seeds):
                        return False
                return True

            await wait_until(converged)
            await asyncio.sleep(1.5)  # пара пингов, чтобы rtt устоялся

            async def pull(c):
                t0 = time.perf_counter()
                r = await http.post(urls[c] + f"/files/{cid}/fetch")
                return c, r.status_code, r.json(), time.perf_counter() - t0

            async def killer():
                await asyncio.sleep(1.0)
                procs["fra"].kill()

            if scenario == "staggered":
                results = []
                for c, _ in CLIENTS:
                    results.append(await pull(c))
                    await asyncio.sleep(1.5)  # чтобы gossip разнёс, что у клиента теперь есть файл
            else:
                tasks = [pull(c) for c, _ in CLIENTS]
                if scenario == "failure":
                    tasks.append(killer())
                results = [x for x in await asyncio.gather(*tasks) if x]
    finally:
        for p in procs.values():
            p.kill()
        for p in procs.values():
            p.wait()
    # каждое испытание оставляет ~150 МБ кусков, логи нужны только если что-то пошло не так
    if all(status == 200 for _, status, _, _ in results) and not KEEP:
        shutil.rmtree(workdir, ignore_errors=True)
    else:
        print("  logs kept in", workdir, flush=True)

    out = []
    for c, status, body, wall in results:
        if status != 200:
            out.append({"client": c, "ok": False, "error": body.get("detail")})
            continue
        out.append({"client": c, "ok": True, "seconds": round(wall, 2), "sources": body["sources"]})
    return out


def summarize(runs):
    times, bytes_from, rtt_bytes, total, fails = [], {}, 0.0, 0, 0
    for run in runs:
        for r in run:
            if not r["ok"]:
                fails += 1
                continue
            times.append(r["seconds"])
            for src, n in r["sources"].items():
                b = n * CHUNK
                bytes_from[src] = bytes_from.get(src, 0) + b
                total += b
                rtt_bytes += b * estimate_rtt_ms(REGION[r["client"]], REGION.get(src, "?"))
    times.sort()
    return {
        "median_s": round(statistics.median(times), 2) if times else None,
        "p90_s": round(times[int(0.9 * (len(times) - 1))], 2) if times else None,
        "max_s": max(times) if times else None,
        "failed": fails,
        "rtt_per_byte_ms": round(rtt_bytes / total, 1) if total else None,
        "share": {k: round(v / total, 3) for k, v in sorted(bytes_from.items(), key=lambda kv: -kv[1])},
    }


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=3)
    ap.add_argument("--scenarios", default="fair,trap,failure,staggered")
    ap.add_argument("--strategies", default="single,random,nearest")
    ap.add_argument("--out", default="bench/results.json")
    ap.add_argument("--keep", action="store_true", help="не удалять папки узлов с логами")
    a = ap.parse_args()
    global KEEP
    KEEP = a.keep

    payload = random.Random(42).randbytes(FILE_SIZE)
    report = {"config": {"chunk": CHUNK, "file": FILE_SIZE, "seeds": SEEDS, "clients": CLIENTS,
                         "client_mbps": CLIENT_MBPS, "trap_mbps": TRAP_MBPS, "trials": a.trials}, "results": {}}

    for scenario in a.scenarios.split(","):
        for strategy in a.strategies.split(","):
            if scenario == "failure" and strategy == "single":
                continue  # fra не сид, убивать нечего
            runs = []
            for t in range(a.trials):
                run = await trial(scenario, strategy, t, payload)
                runs.append(run)
                print(scenario, strategy, t, [(r["client"], r.get("seconds"), r.get("sources")) for r in run], flush=True)
            report["results"][f"{scenario}/{strategy}"] = {"summary": summarize(runs), "runs": runs}

    Path(a.out).write_text(json.dumps(report, indent=1, ensure_ascii=False))
    print()
    print("| сценарий | способ | медиана, с | p90, с | макс, с | упало | RTT на байт, мс | откуда байты |")
    print("|---|---|---|---|---|---|---|---|")
    for key, v in report["results"].items():
        s = v["summary"]
        sc, st = key.split("/")
        share = ", ".join(f"{k} {int(x*100)}%" for k, x in list(s["share"].items())[:4])
        print(f"| {sc} | {st} | {s['median_s']} | {s['p90_s']} | {s['max_s']} | {s['failed']} | {s['rtt_per_byte_ms']} | {share} |")


if __name__ == "__main__":
    asyncio.run(main())
