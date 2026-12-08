"""Командная строка: запустить узел или потыкать в него."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import httpx

DEFAULT_NODE = os.environ.get("NEARPEER_NODE", "http://127.0.0.1:7400")

Handler = Callable[[argparse.Namespace], int]


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    handler: Handler = args.handler
    try:
        return handler(args)
    except httpx.HTTPStatusError as exc:
        print(f"error: {exc.response.status_code} {_detail(exc.response)}", file=sys.stderr)
    except httpx.HTTPError as exc:
        print(f"error: cannot reach {args.node if 'node' in args else 'node'}: {exc}", file=sys.stderr)
    return 1


def serve(args: argparse.Namespace) -> int:
    import uvicorn

    from nearpeer.app import create_app
    from nearpeer.config import Settings

    overrides: dict[str, Any] = {
        "node_id": args.node_id,
        "region": args.region,
        "host": args.host,
        "port": args.port,
        "public_url": args.public_url,
        "data_dir": args.data_dir,
        "bootstrap": args.bootstrap,
        "emulate_wan": args.emulate_wan or None,
    }
    settings = Settings(**{key: value for key, value in overrides.items() if value is not None})

    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)-7s %(name)-18s %(message)s",
        datefmt="%H:%M:%S",
    )
    # httpx пишет строчку на каждый пинг и gossip, за ними ничего не видно. Глушим.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    uvicorn.run(create_app(settings), host=settings.host, port=settings.port, log_level="warning")
    return 0


def share(args: argparse.Namespace) -> int:
    path: Path = args.path
    with path.open("rb") as fh:
        response = httpx.post(f"{args.node}/files", files={"file": (path.name, fh)}, timeout=None)
    response.raise_for_status()
    stored = response.json()
    print(f"{stored['cid']}  {stored['name']}  {_size(stored['size'])}, {stored['chunks']} chunks")
    return 0


def get(args: argparse.Namespace) -> int:
    with httpx.Client(base_url=args.node, timeout=None) as client:
        report, target = pull(client, args.cid, args.output)

    if report["downloaded"]:
        origin = ", ".join(f"{node} x{count}" for node, count in report["sources"].items())
        pulled = f"{report['downloaded']}/{report['chunks']}"
        print(f"pulled {pulled} chunks in {report['elapsed_ms']:.0f} ms from {origin}")
    else:
        print("already held by the node, nothing to pull")
    print(f"saved {target} ({_size(report['size'])})")
    return 0


def pull(client: httpx.Client, cid: str, output: Path | None) -> tuple[dict[str, Any], Path]:
    """Тянем файл через узел и кладём на диск.

    Пишем во временный файл рядом и подменяем целевой, только когда всё скачалось
    и размер сошёлся. Если связь оборвётся, старый файл с таким именем останется
    как был, а обрывок удалим.
    """
    response = client.post(f"/files/{cid}/fetch")
    response.raise_for_status()
    report: dict[str, Any] = response.json()

    # Имя приходит с узла. Узел его проверяет, но свой диск лучше беречь самим.
    target = output or Path(Path(str(report["name"])).name or "download")
    partial = target.with_name(f".{target.name}.{os.getpid()}.part")
    try:
        written = 0
        with client.stream("GET", f"/files/{cid}") as download:
            download.raise_for_status()
            with partial.open("wb") as fh:
                for block in download.iter_bytes():
                    fh.write(block)
                    written += len(block)
        if written != report["size"]:
            raise httpx.RemoteProtocolError(f"got {written} of {report['size']} bytes, not saving")
        os.replace(partial, target)
    finally:
        partial.unlink(missing_ok=True)
    return report, target


def peers(args: argparse.Namespace) -> int:
    response = httpx.get(f"{args.node}/peers")
    response.raise_for_status()
    rows = [
        (
            p["node_id"],
            p["region"],
            f"{p['rtt_ms']:.1f} ms" + ("" if p["measured"] else " (est.)"),
            f"{p['cost']:.1f}",
            str(p["files"]),
            p["url"],
        )
        for p in response.json()
    ]
    _table(("NODE", "REGION", "RTT", "COST", "FILES", "URL"), rows)
    return 0


def files(args: argparse.Namespace) -> int:
    response = httpx.get(f"{args.node}/files")
    response.raise_for_status()
    rows = [(f["cid"][:16], f["name"], _size(f["size"]), str(f["chunks"])) for f in response.json()]
    _table(("CID", "NAME", "SIZE", "CHUNKS"), rows)
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="nearpeer", description=__doc__)
    commands = parser.add_subparsers(required=True, metavar="command")

    run = commands.add_parser("serve", help="run a node")
    run.add_argument("--node-id")
    run.add_argument("--region", help="e.g. eu-central, us-east, ap-southeast")
    run.add_argument("--host")
    run.add_argument("--port", type=int)
    run.add_argument("--public-url", help="address other nodes should use to reach this one")
    run.add_argument("--data-dir", type=Path)
    run.add_argument("--bootstrap", action="append", metavar="URL", help="peer to join through (repeatable)")
    run.add_argument("--emulate-wan", action="store_true", help="delay mesh traffic by geographic distance")
    run.add_argument("--log-level", default="info", choices=("debug", "info", "warning"))
    run.set_defaults(handler=serve)

    def client_command(name: str, handler: Handler, help_text: str) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=help_text)
        sub.add_argument("--node", default=DEFAULT_NODE, help=f"node to talk to (default {DEFAULT_NODE})")
        sub.set_defaults(handler=handler)
        return sub

    client_command("share", share, "add a file to a node").add_argument("path", type=Path)

    fetch = client_command("get", get, "pull a file through a node and save it")
    fetch.add_argument("cid")
    fetch.add_argument("-o", "--output", type=Path)

    client_command("peers", peers, "show a node's peers, nearest first")
    client_command("files", files, "list files a node holds")
    return parser


def _table(header: Sequence[str], rows: Sequence[Sequence[str]]) -> None:
    if not rows:
        print("(none)")
        return
    widths = [max(len(str(cell)) for cell in column) for column in zip(header, *rows, strict=False)]
    for row in (header, *rows):
        print("  ".join(str(cell).ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip())


def _size(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    raise AssertionError("unreachable")


def _detail(response: httpx.Response) -> str:
    try:
        return str(response.json()["detail"])
    except (ValueError, KeyError, TypeError):
        return response.text
