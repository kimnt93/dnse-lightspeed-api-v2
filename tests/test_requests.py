"""Every request of both connectors: the recorded answer, a 404, a 429 and a used-up quota."""

from __future__ import annotations

import asyncio
import itertools
import re
import tomllib
import uuid
from collections.abc import Awaitable, Callable
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from vector_trading.connectors.errors import (
    ORDERS_REFUSED,
    AccountHalted,
    AuthFailed,
    ConnectorConfigError,
    ConnectorError,
    OrderRejected,
    RateLimited,
    UnknownOrderState,
    VenueUnavailable,
)
from vector_trading.connectors.models import Environment
from venue import CLASSES, CODE, FIELDS, LIVE, ORDER, SANDBOX, Venue, error, order, sign_in

from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import base, testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import ENDPOINTS, Endpoint, Side

ROOT = Path(__file__).resolve().parents[1]
BOTH = pytest.mark.parametrize("side", [Side.LIVE, Side.SANDBOX], ids=["live", "sandbox"])
#: A side's rows, as test cases.
ROWS = [
    pytest.param(side, row, id=f"{side.name.lower()}-{row.method}{row.path}")
    for side in (Side.LIVE, Side.SANDBOX)
    for row in ENDPOINTS
    if side in row.side
]
#: The reads that DNSE's sandbox does not serve.
NOT_ON_SANDBOX = {
    "/market/instruments",
    "/price/{symbol}/secdef",
    "/accounts/{accountNo}/executions/{orderId}",
}


async def _use(connector: Any, row: Endpoint) -> Any:
    """The call of the connector that sends the request ``row``."""
    calls: dict[tuple[str, str], Callable[[], Awaitable[Any]]] = {
        ("GET", "/accounts"): lambda: connector.auth(dict(FIELDS)),
        ("GET", "/market/instruments"): connector.instruments,
        ("GET", "/price/{symbol}/quotes/latest"): lambda: connector.quote("ACB"),
        ("GET", "/accounts/{accountNo}/orders"): connector.open_orders,
        ("GET", "/accounts/{accountNo}/orders/{orderId}"): lambda: connector.fills_since(None),
        ("GET", "/accounts/{accountNo}/executions/{orderId}"): lambda: connector.fills_since(None),
        ("POST", "/registration/send-email-otp"): lambda: connector.auth({"otp_type": "email_otp"}),
        ("POST", "/registration/trading-token"): lambda: connector.auth(dict(CODE)),
        ("POST", "/accounts/{accountNo}/orders"): lambda: connector.submit(ORDER),
        ("DELETE", "/accounts/{accountNo}/orders/{orderId}"): lambda: connector.cancel("open"),
    }
    return await calls.get((row.method, row.path), connector.account)()


async def _before(venue: Venue, row: Endpoint) -> Any:
    """A connector that is ready to send ``row``: signed in, or about to; an order for a cancel."""
    if row.path != "/accounts" and "registration" not in row.path:
        connector = await venue.signed_in()
        if row.method == "DELETE":
            await connector.submit(order("open"))
        return connector
    connector = venue.connector()
    await connector.connect()
    if row.path != "/accounts":
        await connector.auth(dict(FIELDS))
    return connector


async def _round(venue: Venue) -> None:
    """All that vth asks of an account, and on the sandbox an order and its cancel."""
    if venue.side is Side.SANDBOX:
        connector = venue.connector()
        await connector.connect()
        for inputs in (FIELDS, {"otp_type": "email_otp"}, CODE):
            await connector.auth(dict(inputs))
        await connector.submit(ORDER)
        await connector.cancel(ORDER.client_order_id)
    else:
        connector = await venue.signed_in()
    await connector.account()
    await connector.open_orders()
    await connector.fills_since(None)
    await connector.quote("ACB")
    await connector.doctor()
    try:
        await connector.instruments()
        await connector.constraints("ACB")
    except ConnectorConfigError:
        assert venue.side is Side.SANDBOX


# ---------------------------------------------------------------------------- the whole list


@BOTH
def test_a_full_round_sends_exactly_the_rows_of_its_side(side: Side) -> None:
    venue = Venue(side)
    venue.order()
    asyncio.run(_round(venue))
    assert venue.rows() == {row for row in ENDPOINTS if side in row.side}
    assert {r.url.host for r in venue.requests} == set(venue.cls.hosts[venue.environment])
    assert venue.requests[0].url.path == "/accounts"
    assert not any(testing.API_SECRET in f"{r.url}{r.headers}{r.content!r}" for r in venue.requests)


def test_the_live_side_sends_get_only_and_no_trading_token() -> None:
    venue = Venue(Side.LIVE)
    venue.order()
    asyncio.run(_round(venue))
    assert {r.method for r in venue.requests} == {"GET"}
    assert not any("registration" in r.url.path or r.content for r in venue.requests)
    assert not any("trading-token" in r.headers for r in venue.requests)
    assert {row.method for row in ENDPOINTS if Side.LIVE in row.side} == {"GET"}


def test_the_sandbox_sends_the_trading_token_with_the_order_and_the_cancel_only() -> None:
    venue = Venue(Side.SANDBOX)
    asyncio.run(_round(venue))
    writes = [r for r in venue.requests if r.method != "GET"]
    assert [(r.method, r.url.path) for r in writes] == [
        ("POST", "/registration/send-email-otp"),
        ("POST", "/registration/trading-token"),
        ("POST", "/accounts/0000000001/orders"),
        ("DELETE", "/accounts/0000000001/orders/1001"),
    ]
    assert [r for r in venue.requests if "trading-token" in r.headers] == writes[2:]
    assert [bool(r.content) for r in writes] == [False, True, True, False]
    assert {r.url.host for r in venue.requests} == {"sb-openapi.dnse.com.vn"}
    rows = [row for row in ENDPOINTS if row.method != "GET"]
    assert len(rows) == 4 and len(ENDPOINTS) == 15
    assert all(row.side is Side.SANDBOX for row in rows)


def test_a_check_sends_get_only_and_changes_no_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """An order and a cancel with a check before each, and without one: the same requests in the same
    order, byte by byte. The checks send the reads, and ``submit`` and ``cancel`` the one write each."""

    async def work(checks: bool) -> list[tuple[Any, ...]]:
        venue, numbers = Venue(Side.SANDBOX), itertools.count(1)
        monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=next(numbers), version=4))
        connector = await venue.signed_in()
        for name in ("c-1", "c-2"):
            if checks:
                before = len(venue.requests)
                assert await connector.check_order(order(name)) is None
                assert {r.method for r in venue.requests[before:]} == {"GET"}
            await connector.submit(order(name))
        if checks:
            await connector.check_cancel("c-1")
            assert venue.requests[-1].method == "GET"
        await connector.cancel("c-1")
        assert [(r.method, r.url.path) for r in venue.requests if r.method != "GET"][-3:] == [
            ("POST", "/accounts/0000000001/orders"),
            ("POST", "/accounts/0000000001/orders"),
            ("DELETE", "/accounts/0000000001/orders/1001"),
        ]
        assert venue.rows() <= set(ENDPOINTS)
        return [(r.method, str(r.url), r.headers.raw, r.content) for r in venue.requests]

    assert asyncio.run(work(True)) == asyncio.run(work(False))


@BOTH
def test_a_read_that_leaves_orders_out_sends_only_requests_of_a_full_read(
    side: Side, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The second read of the fills sends the first request of the first one, the order list, byte by
    byte, and nothing else. No request is new."""
    monkeypatch.setattr(base.settled, "KEPT", base.settled.Kept())
    monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=1, version=4))

    async def work() -> list[list[tuple[Any, ...]]]:
        connector = await venue.signed_in()
        for hours in (3, 2, 1):
            venue.mock.past_order(venue.mock.clock() - timedelta(hours=hours), 100)
        reads = []
        for _ in range(2):
            venue.requests.clear()
            assert len((await connector.fills_since(None)).fills) == 3
            assert venue.rows() <= {row for row in ENDPOINTS if side in row.side}
            reads.append([(r.method, str(r.url), r.headers.raw, r.content) for r in venue.requests])
        return reads

    venue = Venue(side, prices=True)  # vth keeps only what has a price
    first, second = asyncio.run(work())
    assert len(first) == (4 if side is Side.LIVE else 7)
    assert second == first[:1]
    assert "/orders?" in second[0][1]


@BOTH
def test_a_page_that_ends_early_sends_the_requests_of_a_whole_one(
    side: Side, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The three orders of the examples at 10:02:00, 10:03:10 and 10:05:00, with 1002 without its fills
    and with them: the same requests in the same order, byte by byte. No request is new."""

    async def work(late: bool) -> tuple[list[tuple[Any, ...]], list[int]]:
        venue, numbers = Venue(side), itertools.count(1)
        monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=next(numbers), version=4))
        connector = await venue.signed_in()
        _, two, _ = testing.the_three_orders(venue.mock)
        venue.mock.late = {two: 200} if late else {}
        venue.requests.clear()
        counts = []
        for seconds in (120, 70, 110):
            monkeypatch.setattr(base.settled, "KEPT", base.settled.Kept())
            venue.mock.clock.advance(timedelta(seconds=seconds))
            counts.append(len((await connector.fills_since(None)).fills))
        assert venue.rows() <= {row for row in ENDPOINTS if side in row.side}
        return [(r.method, str(r.url), r.headers.raw, r.content) for r in venue.requests], counts

    (early, some), (whole, every) = asyncio.run(work(True)), asyncio.run(work(False))
    assert (some, every) == ([1, 2, 2], [3, 3, 3])
    assert early == whole
    assert len(early) == 3 * (4 if side is Side.LIVE else 7)


def _refuses(side: Side, method: str, path: str, *, trading: bool) -> None:
    """The request is refused by the connector itself, and nothing leaves."""

    async def work() -> None:
        connector = await venue.signed_in()
        venue.requests.clear()
        with pytest.raises(AccountHalted) as refused:
            await connector._call(method, path, trading=trading)
        assert refused.value.details["reason"] == ORDERS_REFUSED

    venue = Venue(side)
    asyncio.run(work())
    assert venue.requests == []


@BOTH
@pytest.mark.parametrize("trading", [False, True], ids=["no-token", "token"])
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("PUT", "/accounts/0000000001/orders/1001"),
        ("POST", "/accounts"),
        ("DELETE", "/accounts/0000000001/orders"),
        ("DELETE", "/accounts/0000000001/orders/1001/"),
        ("GET", "/registration/send-email-otp"),
        ("GET", "/price/../accounts"),
        ("GET", "/price/../quotes/latest"),
        ("GET", "/accounts/"),
        ("GET", "https://example.com/accounts"),
        ("POST", "https://openapi.dnse.com.vn/accounts/0000000001/orders"),
    ],
)
def test_no_side_sends_another_request(side: Side, method: str, path: str, trading: bool) -> None:
    _refuses(side, method, path, trading=trading)


WRITES = [
    ("POST", "/registration/send-email-otp", False),
    ("POST", "/registration/trading-token", False),
    ("POST", "/accounts/0000000001/orders", True),
    ("DELETE", "/accounts/0000000001/orders/1001", True),
]


@pytest.mark.parametrize("trading", [False, True], ids=["no-token", "token"])
@pytest.mark.parametrize(("method", "path"), [write[:2] for write in WRITES])
def test_the_live_side_refuses_the_four_writes(method: str, path: str, trading: bool) -> None:
    _refuses(Side.LIVE, method, path, trading=trading)


@pytest.mark.parametrize(("method", "path", "trading"), [*WRITES, ("GET", "/accounts", False)])
def test_the_sandbox_adds_the_token_to_no_other_request(
    method: str, path: str, trading: bool
) -> None:
    """The token with another row, or an order without it, is refused."""
    _refuses(Side.SANDBOX, method, path, trading=not trading)


def test_the_manifest_the_code_and_the_readme_name_the_same_hosts_and_requests() -> None:
    manifest = tomllib.loads((ROOT / "pyproject.toml").read_text("utf-8"))
    in_code = {
        host
        for cls in CLASSES.values()
        for environment in cls.capabilities.environments
        for host in (*cls.hosts[environment], *cls.stream_hosts[environment])
    }
    assert set(manifest["tool"]["vth"]["hosts"]) == in_code and len(in_code) == 4
    assert {httpx.URL(c.base_urls[e]).host for c, e in _served()} <= in_code
    assert {c.version for c, _ in _served()} == {manifest["project"]["version"]}
    readme = (ROOT / "README.md").read_text("utf-8")
    rows = re.findall(r"^\| `(\w+) (/\S+)` \|.*\| (.+) \| (.+) \|$", readme, re.M)
    assert {
        (method, path, live == "yes", sandbox != "never") for method, path, live, sandbox in rows
    } == {(r.method, r.path, Side.LIVE in r.side, Side.SANDBOX in r.side) for r in ENDPOINTS}


def _served() -> list[tuple[Any, Environment]]:
    return [(LIVE, Environment.LIVE), (SANDBOX, Environment.SANDBOX)]


# ------------------------------------------------------------------------- the four answers


@pytest.mark.parametrize(("side", "row"), ROWS)
def test_the_recorded_answer_is_read(side: Side, row: Endpoint) -> None:
    async def work() -> Any:
        connector = await _before(venue, row)
        venue.requests.clear()
        if side is Side.SANDBOX and row.path == "/market/instruments":
            with pytest.raises(ConnectorConfigError, match="the sandbox has no market data"):
                await _use(connector, row)
            return None
        return await _use(connector, row)

    venue = Venue(side)
    number = venue.order(filled="{orderId}" in row.path)
    answer = asyncio.run(work())
    assert row in venue.rows()
    if row.method == "POST" and row.trading:
        assert (answer.client_order_id, answer.venue_order_id) == (ORDER.client_order_id, "1002")
    elif row.method != "GET":
        assert (answer is None) is ("send-email" not in row.path)
    elif row.path.endswith("/orders"):
        assert [state.venue_order_id for state in answer] == [number]
    elif "{orderId}" in row.path:
        assert [fill.fill_id for fill in answer.fills] == [f"{number}-100"]
    if row.path == "/price/{symbol}/quotes/latest":
        assert answer.bid > 0 and answer.ask > 0
    if side is Side.LIVE and row.path == "/market/instruments":
        assert "ACB" in [item.symbol for item in answer]


@pytest.mark.parametrize("kind", ["rate_limited", "quota_used_up"], ids=["429", "403-OA-401"])
@pytest.mark.parametrize(("side", "row"), ROWS)
def test_a_used_up_limit_is_a_rate_limit(side: Side, row: Endpoint, kind: str) -> None:
    async def work() -> None:
        connector = await _before(venue, row)
        signed_in, step = connector.authenticated, connector.next_step()
        venue.requests.clear()
        venue.answer = lambda r: error(kind) if row.matches(r.method, r.url.path) else None
        with pytest.raises(RateLimited):
            await _use(connector, row)
        # The sign-in stays where it was, and nothing is sent a second time.
        assert connector.authenticated is signed_in and connector.next_step() == step
        assert sum(row.matches(r.method, r.url.path) for r in venue.requests) == 1

    venue = Venue(side)
    venue.order()
    asyncio.run(work())


@pytest.mark.parametrize(("side", "row"), ROWS)
def test_a_404_is_said_and_is_no_empty_answer(side: Side, row: Endpoint) -> None:
    async def work() -> None:
        connector = await _before(venue, row)
        venue.answer = lambda r: error("not_found") if row.matches(r.method, r.url.path) else None
        if side is Side.SANDBOX and row.path in NOT_ON_SANDBOX - {"/market/instruments"}:
            answer = await _use(connector, row)
            if "executions" in row.path:  # the fill comes from the order's own detail
                assert [fill.qty for fill in answer.fills] == [Decimal("100")]
            else:  # buying power needs no price band
                assert answer.buying_power > 0
            return
        wrong: type[ConnectorError] = ConnectorConfigError
        if row.method != "GET":
            wrong = OrderRejected if row.method == "POST" else UnknownOrderState
            wrong = AuthFailed if "registration" in row.path else wrong
        with pytest.raises(wrong):
            await _use(connector, row)

    venue = Venue(side)
    venue.order()
    asyncio.run(work())


# ----------------------------------------------------------------------- what is missing


def test_the_sandbox_has_no_quote_and_is_not_asked() -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.requests.clear()
        assert await connector.quote("ACB") is None

    venue = Venue(Side.SANDBOX)
    asyncio.run(work())
    assert venue.requests == [] and not SANDBOX.capabilities.supports_quote


@BOTH
@pytest.mark.parametrize("name", ["positions", "deals"])
def test_holdings_are_read_under_either_name(side: Side, name: str) -> None:
    venue = Venue(side)
    rows = testing.fixture("positions")["response"]["body"]["positions"]
    shares = [row for row in rows if row.get("marketType") in (None, "STOCK")]
    held = [row["symbol"] for row in shares if row["status"] == "OPEN"]
    assert held and _holdings(venue, {name: shares}) == held


@BOTH
@pytest.mark.parametrize(
    "case", ["neither", "both", "no quantity", "quantity is a word", "price is a word"]
)
def test_holdings_that_cannot_be_read_are_an_error(side: Side, case: str) -> None:
    row = dict(testing.fixture("positions")["response"]["body"]["positions"][0])
    row["marketType"] = "STOCK"
    body: dict[str, Any] = {"positions": [row]}
    if case == "neither":
        body = {"total": 0}
    elif case == "both":
        body = {"positions": [row], "deals": [row]}
    elif case == "no quantity":
        del row["openQuantity"]
    else:
        row["openQuantity" if "quantity" in case else "costPrice"] = "many"
    with pytest.raises(VenueUnavailable, match="holdings"):
        _holdings(Venue(side), body)


def _holdings(venue: Venue, body: dict[str, Any]) -> list[str]:
    async def work() -> list[str]:
        connector = await venue.signed_in()
        venue.answer = lambda r: (
            httpx.Response(200, json=body) if r.url.path.endswith("/positions") else None
        )
        return [item.symbol for item in (await connector.account()).positions]

    return asyncio.run(work())


# ---------------------------------------------------------------------------- the sign-in


def test_the_sign_in_of_the_live_side_is_the_key_alone() -> None:
    async def work() -> None:
        connector = venue.connector()
        await connector.connect()
        assert connector.next_step().id == "credentials"
        await sign_in(connector)
        assert connector.export_session() is None and connector.session_expires_at is None
        stored = {"token": testing.TOKEN, "key": connector._key_mark()}
        assert connector.restore_session(stored, venue.mock.clock()) is False
        assert connector._session is None and connector.authenticated
        names = [check.name for check in await connector.doctor()]
        assert "otp_method" not in names and "trading_token" not in names

    venue = Venue(Side.LIVE)
    asyncio.run(work())
    assert {r.url.path for r in venue.requests} == {"/accounts"}


def test_the_sign_in_of_the_sandbox_is_the_key_and_the_code() -> None:
    """DNSE is asked to send a code only when the person leaves the code empty."""

    async def work() -> None:
        connector = venue.connector()
        await connector.connect()
        assert (await connector.auth(dict(FIELDS))).id == "otp" and not connector.authenticated
        assert [r.url.path for r in venue.requests] == ["/accounts"]
        assert (await connector.auth({"otp_type": "email_otp"})).id == "otp"
        assert venue.requests[-1].url.path == "/registration/send-email-otp"
        assert await connector.auth(dict(CODE)) is None and connector.authenticated
        assert connector.session_expires_at == venue.mock.clock() + timedelta(hours=8)
        checks = {check.name: check.ok for check in await connector.doctor()}
        assert checks["otp_method"] and checks["trading_token"]

    venue = Venue(Side.SANDBOX)
    asyncio.run(work())


@BOTH
def test_a_refused_key_signs_nobody_in(side: Side) -> None:
    async def work() -> None:
        connector = venue.connector()
        await connector.connect()
        with pytest.raises(AuthFailed):
            await connector.auth({**FIELDS, "api_secret": "another"})
        assert not connector.authenticated and connector.next_step().id == "credentials"

    venue = Venue(side)
    asyncio.run(work())
    assert [r.url.path for r in venue.requests] == ["/accounts"]
