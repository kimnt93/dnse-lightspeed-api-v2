"""One step of the functional walk, in a Python process of its own: ``python walk.py <json>``.

The process has a scratch home, the folder ``site`` for what pip installs, DNSE's stand-in for the
requests, and a WebSocket server on 127.0.0.1 for the stream. It prints one JSON object. An audit hook
ends the process at a connection that leaves this machine.
"""

from __future__ import annotations

import asyncio
import base64
import csv
import hashlib
import io
import json
import shutil
import subprocess
import sys
import tomllib
from decimal import Decimal
from importlib import metadata
from pathlib import Path
from typing import Any

PLUGIN = "kimnt93/dnse-lightspeed-api-v2"
PACKAGE = PLUGIN.replace("/", ".")


def official() -> str:
    """The plugin repository of vth, as the core names it."""
    from vector_trading.connectors.install_proof import official_repositories

    (found,) = (url for url in official_repositories() if url.endswith("/vth-community"))
    return found


# ---------------------------------------------------------------- the local catalog


class Files:
    """The catalog's file host, answered from the scratch repository."""

    def __init__(self, repo: Path) -> None:
        self.repo = repo

    def get(self, path: str, *, etag: str | None, limit: int, timeout: float = 10.0) -> Any:
        from vector_trading.services.plugin_sources.raw_http import Reply

        file = self.repo.joinpath(*path.split("/")[4:])  # /<owner>/<repository>/<revision>/<file>
        if not file.is_file():
            return Reply(404, None, b"")
        body = file.read_bytes()
        tag = f'"{hashlib.sha256(body).hexdigest()[:16]}"'
        return Reply(304, tag, b"") if etag == tag else Reply(200, tag, body)


def use_local_catalog(asked: dict[str, Any]) -> None:
    """vth's one plugin source is the scratch repository; git reads it as files."""
    from vector_trading.services import plugin_manager
    from vector_trading.services.plugin_sources import registry
    from vector_trading.services.plugin_sources.raw_source import RawSource

    repo = Path(asked["repo"])
    source = RawSource(
        "github", official(), cache=Path(asked["cache"]), http=Files(repo), stage_url=repo.as_uri()
    )
    registry.sources = lambda: (source,)
    plugin_manager.GIT_PROTOCOL = "file"
    real = plugin_manager._run

    def run(argv: list[str], **how: Any) -> Any:
        if argv[1:3] == ["-m", "pip"]:
            return pip(argv[3:], repo, Path(asked["site"]))
        return real(argv, **how)

    plugin_manager._run = run


# ----------------------------------------------------------------- what pip leaves behind


def pip(argv: list[str], repo: Path, site: Path) -> subprocess.CompletedProcess[str]:
    """pip without its index: a build would load setuptools. ``make build`` runs the real one."""
    if argv[0] == "install":
        into = Path(argv[argv.index("--target") + 1]) if "--target" in argv else site
        build(argv[-1], repo, into)
    elif argv[0] == "uninstall":
        (dist,) = metadata.distributions(path=[str(site)], name=argv[-1])
        for file in dist.files or []:
            Path(str(dist.locate_file(file))).unlink(missing_ok=True)
        shutil.rmtree(dist._path)  # type: ignore[attr-defined]
    return subprocess.CompletedProcess(argv, 0, "pip 26\n", "")


def build(requirement: str, repo: Path, into: Path) -> None:
    """The files of the package at the commit that ``requirement`` names, with pip's records."""
    _, _, address = requirement.partition(" @ git+")
    url, _, rest = address.rpartition("@")
    commit, _, folder = rest.partition("^0#subdirectory=")
    assert url == repo.as_uri(), url
    shown = subprocess.run(
        ["git", "-C", str(repo), "show", f"{commit}:{folder}/pyproject.toml"],
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    stated = tomllib.loads(shown.stdout)["project"]
    into.mkdir(parents=True, exist_ok=True)
    shutil.copytree(repo / folder / "src", into, dirs_exist_ok=True)
    info = (
        into / f"{stated['name'].replace('.', '_').replace('-', '_')}-{stated['version']}.dist-info"
    )
    (info / "licenses").mkdir(parents=True, exist_ok=True)
    for name in stated["license-files"]:
        shutil.copy(repo / folder / name, info / "licenses" / name)
    points = [
        line
        for group, items in stated["entry-points"].items()
        for line in (f"[{group}]", *(f"{name} = {value}" for name, value in items.items()))
    ]
    texts = {
        "METADATA": f"Metadata-Version: 2.4\nName: {stated['name']}\nVersion: {stated['version']}\n"
        + "".join(f"License-File: {name}\n" for name in stated["license-files"]),
        "entry_points.txt": "\n".join([*points, ""]),
        "direct_url.json": json.dumps(
            {"url": official(), "subdirectory": folder,
             "vcs_info": {"vcs": "git", "commit_id": commit}}
        ),
    }  # fmt: skip
    for name, text in texts.items():
        (info / name).write_text(text, encoding="utf-8")
    record = io.StringIO()
    rows = csv.writer(record, lineterminator="\n")
    for path in sorted(p for p in into.rglob("*") if p.is_file() and p.name != "RECORD"):
        digest = base64.urlsafe_b64encode(hashlib.sha256(path.read_bytes()).digest())
        stamp = f"sha256={digest.rstrip(b'=').decode()}"
        rows.writerow([path.relative_to(into).as_posix(), stamp, path.stat().st_size])
    rows.writerow([f"{info.name}/RECORD", "", ""])
    (info / "RECORD").write_text(record.getvalue(), encoding="utf-8")


# ----------------------------------------------------------------------------- the steps


def change(asked: dict[str, Any]) -> Any:
    """``vth plugins install`` or ``remove`` below the command, which only a person's terminal runs."""
    from vector_trading.services import plugin_install
    from vector_trading.services.settings import load_settings

    how: dict[str, Any] = {
        "settings": load_settings(),
        "notice": lambda _text: None,
        "progress": lambda *_args, **_more: None,
    }
    if asked["do"] == "install":
        return plugin_install.install(PLUGIN, None, **how)
    return plugin_install.remove(PLUGIN, **how)


def add_forms() -> dict[str, Any]:
    """What the form "Add account" shows for each connector of the package."""
    from vector_trading.connectors import registry

    listed = {item["id"]: item for item in registry.describe_all()}
    return {name: item for name, item in listed.items() if name.startswith("dnse-lightspeed")}


async def use(asked: dict[str, Any]) -> dict[str, Any]:
    """Add an account, sign in, read everything, follow the stream, and remove the account."""
    from vector_trading.connectors import stream
    from vector_trading.connectors.service import AccountRef, ConnectorService
    from venue import CODE, FIELDS, Venue
    from websockets.asyncio import client, server

    from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import Side

    venue = Venue(Side[asked["side"]])
    order = venue.order()
    waiting = venue.order(filled=False)
    target = f"{venue.cls.id}:main"
    heard: list[dict[str, Any]] = []
    addresses: list[str] = []
    said: dict[str, Any] = {"order": order, "waiting": waiting, "class": venue.cls.__module__}

    async def dnse(socket: Any) -> None:
        await socket.send(json.dumps({"action": "welcome", "session_id": "session-1"}))
        async for text in socket:
            heard.append(json.loads(text))
            if heard[-1]["action"] == "auth":
                await socket.send(json.dumps({"action": "auth_success"}))
            elif heard[-1]["action"] == "subscribe":
                await socket.send(json.dumps({"action": "subscribed"}))
                await socket.send(json.dumps({"action": "ping", "timestamp": 7}))
                for message in asked["messages"]:
                    await socket.send(json.dumps(message))

    async def follow(service: ConnectorService) -> None:
        updates: list[stream.WatchUpdate] = []

        async def here(url: str) -> Any:
            addresses.append(url)
            return await client.connect(f"ws://127.0.0.1:{port}", proxy=None)

        def done() -> bool:
            kinds = [heard_["action"] for heard_ in heard]
            read = any(u.orders is not None for u in updates) and any(u.account for u in updates)
            return (
                read and "pong" in kinds and (not asked["quote"] or any(u.quote for u in updates))
            )

        async with server.serve(dnse, "127.0.0.1", 0) as local:
            port = local.sockets[0].getsockname()[1]
            watching = asyncio.create_task(
                stream.watch(
                    service, AccountRef.parse(target), updates.append, ("ACB",), open_socket=here
                )
            )
            async with asyncio.timeout(30):
                while not done():
                    if watching.done():
                        watching.result()
                    await asyncio.sleep(0.02)
            await stream.close_all(service)
            await watching
        said["stream"] = {
            "addresses": addresses,
            "actions": [message["action"] for message in heard],
            "channels": [c["name"] for m in heard for c in m.get("channels", [])],
            "fills": [f["fill_id"] for u in updates for f in u.fills or []],
            "skipped": updates[-1].skipped,
        }

    async with ConnectorService(
        Path(asked["home"]), clock=venue.mock.clock, demo_transport=venue.transport
    ) as service:
        said["account"] = service.add_account(target, fields=FIELDS)
        answer = await service.auth(target, dict(FIELDS))
        said["steps"] = [answer["step"] and answer["step"]["id"]]
        if answer["step"]:
            said["steps"].append((await service.auth(target, dict(CODE)))["step"])
        said["snapshot"] = await service.account_snapshot(target)
        said["open"] = [row["venue_order_id"] for row in await service.open_orders(target)]
        said["fills"] = [row["fill_id"] for row in (await service.fills(target, None))["fills"]]
        quote = await service.quote(target, "ACB")
        said["quote"] = None if quote is None else quote.to_dict()
        said["instruments"] = await refused(service.instruments(target))
        await follow(service)
        said["removed"] = await service.remove_account(target)
        said["accounts"] = service.accounts()
    said["requests"] = sorted({f"{r.method} {r.url.scheme}://{r.url.host}" for r in venue.requests})
    return said


async def refused(call: Any) -> str:
    """The code of the refusal, or ``no error``."""
    from vector_trading.connectors.errors import ConnectorError

    try:
        await call
    except ConnectorError as exc:
        return exc.code
    return "no error"


async def trade(asked: dict[str, Any]) -> dict[str, Any]:
    """Add a sandbox account with a cap, sign in and order; the core proves the install itself.

    A live account is beside it. ``said["requests"]`` holds every order and cancel request that left,
    and all that went to the live host. With ``asked["prices"]`` the fills have a price, as in DNSE's
    document; without it the sandbox answers as it was seen.
    """
    import httpx
    from vector_trading.connectors.service import ConnectorService
    from venue import CODE, FIELDS, LIVE, SANDBOX, Venue, order

    from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import Side

    venue, live_venue = Venue(Side.SANDBOX, prices=asked["prices"]), Venue(Side.LIVE)
    target, live = f"{SANDBOX.id}:main", f"{LIVE.id}:main"

    def dnse(request: httpx.Request) -> httpx.Response:
        side = venue if request.url.host == "sb-openapi.dnse.com.vn" else live_venue
        return side._handle(request)

    def at_dnse(number: str, **row: Any) -> None:
        venue.mock._orders[number].update(row, modifiedDate=venue.mock._stamp())

    async def send(name: str) -> Any:
        said = await service.submit(target, order(name, qty=Decimal("300")), dry_run=False)
        return said["ack"]

    async def seen() -> list[Any]:
        rows = await service.open_orders(target)
        return [[row["client_order_id"], row["status"], row["filled_qty"]] for row in rows]

    async def booked() -> list[Any]:
        page = await service.fills(target, None)
        shown = [[f["client_order_id"], f["qty"], f["price"], f["fee"]] for f in page["fills"]]
        said["shown"] = shown
        fills, _ = service.fill_journal(target).read()
        return [[fill["client_order_id"], fill["qty"], fill["price"]] for fill in fills]

    said: dict[str, Any] = {}
    async with ConnectorService(
        Path(asked["home"]),
        clock=venue.mock.clock,
        demo_transport=httpx.MockTransport(dnse),
    ) as service:
        service.add_account(target, fields=FIELDS, max_order_value="7500000", caps_currency="VND")
        said["before the code"] = [await refused(send("early"))]
        said["steps"] = [(await service.auth(target, dict(FIELDS)))["step"]["id"]]
        said["before the code"].append(await refused(send("early")))
        said["steps"].append((await service.auth(target, dict(CODE)))["step"])
        said["orders before the code"] = len(venue.writes("POST"))

        first = await send("one")
        number = first["venue_order_id"]
        said["first"] = [first["status"], first["duplicate"]]
        said["states"] = [await seen()]
        at_dnse(number, orderStatus="New")
        said["states"].append(await seen())
        at_dnse(number, orderStatus="PartiallyFilled", fillQuantity=100, leaveQuantity=200)
        said["states"].append(await seen())
        venue.mock.fill(number)
        said["states"].append(await seen())
        said["fills"] = [await booked(), await booked()]
        again = await send("one")
        said["again"] = [again["venue_order_id"] == number, again["duplicate"]]

        await send("two")
        said["cancel an open one"] = await refused(service.cancel(target, "two"))
        said["open after it"] = await seen()
        third = await send("three")
        venue.mock.fill(third["venue_order_id"])
        try:
            await service.cancel(target, "three")
        except Exception as exc:
            said["cancel a filled one"] = [getattr(exc, "code", ""), str(exc)]
        said["all fills"] = await booked()

        service.halt(target, "a test")
        sent = len(venue.requests)
        said["halted"] = await refused(send("four"))
        said["requests of the halted one"] = len(venue.requests) - sent

        if asked["live"]:  # vth's demo-only mode adds no live account
            service.add_account(live, fields=FIELDS)
            await service.auth(live, dict(FIELDS))
            before = len(live_venue.requests)
            said["live"] = [
                await refused(service.submit(live, order("live"), dry_run=False)),
                await refused(service.cancel(live, "one")),
            ]
            said["requests of the live orders"] = len(live_venue.requests) - before
    said["requests"] = [
        f"{r.method} {r.url.host}{r.url.path}" for r in venue.requests if r.method != "GET"
    ]
    said["live methods"] = sorted({r.method for r in live_venue.requests})
    return said


def main(asked: dict[str, Any]) -> Any:
    use_local_catalog(asked)
    if asked["do"] in ("use", "trade"):
        return asyncio.run(use(asked) if asked["do"] == "use" else trade(asked))
    if asked["do"] == "forms":
        return add_forms()
    return change(asked)


def on_this_machine(event: str, args: tuple[Any, ...]) -> None:
    if event == "socket.connect" and (
        isinstance(args[1], (str, bytes)) or args[1][0] == "127.0.0.1"
    ):
        return
    if event == "socket.getaddrinfo" and args[0] in ("127.0.0.1", None):
        return
    if event in ("socket.connect", "socket.getaddrinfo", "socket.sendto"):
        raise RuntimeError("this test opens no connection to another machine")


if __name__ == "__main__":
    sys.addaudithook(on_this_machine)
    print(json.dumps(main(json.loads(sys.argv[1])), default=str))
