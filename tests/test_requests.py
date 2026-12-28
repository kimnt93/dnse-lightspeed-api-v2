"""Every request of both connectors: the recorded answer, a 404, a 429 and a used-up quota."""

from __future__ import annotations

import asyncio
import re
import tomllib
from collections.abc import Awaitable, Callable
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
    RateLimited,
    VenueUnavailable,
)
from vector_trading.connectors.models import Environment
from venue import CLASSES, FIELDS, LIVE, SANDBOX, Venue, error, sign_in

from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing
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


async def _use(connector: Any, path: str) -> Any:
    """The call of the connector that sends the request ``path``."""
    calls: dict[str, Callable[[], Awaitable[Any]]] = {
        "/accounts": lambda: connector.auth(dict(FIELDS)),
        "/market/instruments": connector.instruments,
        "/price/{symbol}/quotes/latest": lambda: connector.quote("ACB"),
        "/accounts/{accountNo}/orders": connector.open_orders,
        "/accounts/{accountNo}/orders/{orderId}": lambda: connector.fills_since(None),
        "/accounts/{accountNo}/executions/{orderId}": lambda: connector.fills_since(None),
    }
    return await calls.get(path, connector.account)()


async def _before(venue: Venue, path: str) -> Any:
    """A connector that is ready to send ``path``: signed in, or about to."""
    if path != "/accounts":
        return await venue.signed_in()
    connector = venue.connector()
    await connector.connect()
    return connector


async def _round(venue: Venue) -> None:
    """All that vth asks of an account."""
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
    assert not any("trading-token" in r.headers for r in venue.requests)


@BOTH
def test_both_sides_send_get_only_and_start_with_the_accounts(side: Side) -> None:
    venue = Venue(side)
    venue.order()
    asyncio.run(_round(venue))
    assert {r.method for r in venue.requests} == {"GET"}
    assert venue.requests[0].url.path == "/accounts"
    assert not any("registration" in r.url.path for r in venue.requests)
    assert not any(r.content for r in venue.requests)
    assert {row.method for row in ENDPOINTS} == {"GET"} and len(ENDPOINTS) == 11
    assert not any("registration" in row.path for row in ENDPOINTS)


@BOTH
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/registration/send-email-otp"),
        ("POST", "/registration/trading-token"),
        ("POST", "/accounts/0000000001/orders"),
        ("DELETE", "/accounts/0000000001/orders/1001"),
        ("PUT", "/accounts/0000000001/orders/1001"),
        ("POST", "/accounts"),
        ("GET", "/registration/send-email-otp"),
        ("GET", "/price/../accounts"),
        ("GET", "/price/../quotes/latest"),
        ("GET", "/accounts/"),
        ("GET", "https://example.com/accounts"),
    ],
)
def test_no_side_sends_another_request(side: Side, method: str, path: str) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.requests.clear()
        with pytest.raises(AccountHalted) as refused:
            await connector._call(method, path)
        assert refused.value.details["reason"] == ORDERS_REFUSED

    venue = Venue(side)
    asyncio.run(work())
    assert venue.requests == []


@BOTH
@pytest.mark.parametrize(("method", "tail"), [("POST", "/orders"), ("DELETE", "/orders/1001")])
def test_no_side_sends_an_order_or_a_cancel(side: Side, method: str, tail: str) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.requests.clear()
        with pytest.raises(AccountHalted):
            await connector._call(method, "/accounts/0000000001" + tail, trading=True)

    venue = Venue(side)
    asyncio.run(work())
    assert venue.requests == []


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
        connector = await _before(venue, row.path)
        venue.requests.clear()
        if side is Side.SANDBOX and row.path == "/market/instruments":
            with pytest.raises(ConnectorConfigError, match="the sandbox has no market data"):
                await _use(connector, row.path)
            return None
        return await _use(connector, row.path)

    venue = Venue(side)
    order = venue.order(filled="executions" in row.path or "{orderId}" in row.path)
    answer = asyncio.run(work())
    assert row in venue.rows()
    if row.path.endswith("/orders"):
        assert [state.venue_order_id for state in answer] == [order]
    if "{orderId}" in row.path:
        assert [fill.fill_id for fill in answer.fills] == [f"{order}-100"]
    if row.path == "/price/{symbol}/quotes/latest":
        assert answer.bid > 0 and answer.ask > 0
    if side is Side.LIVE and row.path == "/market/instruments":
        assert "ACB" in [item.symbol for item in answer]


@pytest.mark.parametrize("kind", ["rate_limited", "quota_used_up"], ids=["429", "403-OA-401"])
@pytest.mark.parametrize(("side", "row"), ROWS)
def test_a_used_up_limit_is_a_rate_limit(side: Side, row: Endpoint, kind: str) -> None:
    async def work() -> None:
        connector = await _before(venue, row.path)
        signed_in, step = connector.authenticated, connector.next_step()
        venue.requests.clear()
        venue.answer = lambda r: error(kind) if row.matches(r.method, r.url.path) else None
        with pytest.raises(RateLimited):
            await _use(connector, row.path)
        # The sign-in stays where it was, and nothing is sent a second time.
        assert connector.authenticated is signed_in and connector.next_step() == step
        assert sum(row.matches(r.method, r.url.path) for r in venue.requests) == 1

    venue = Venue(side)
    venue.order()
    asyncio.run(work())


@pytest.mark.parametrize(("side", "row"), ROWS)
def test_a_404_is_said_and_is_no_empty_answer(side: Side, row: Endpoint) -> None:
    async def work() -> None:
        connector = await _before(venue, row.path)
        venue.answer = lambda r: error("not_found") if row.matches(r.method, r.url.path) else None
        if side is Side.SANDBOX and row.path in NOT_ON_SANDBOX - {"/market/instruments"}:
            answer = await _use(connector, row.path)
            if "executions" in row.path:  # the fill comes from the order's own detail
                assert [fill.qty for fill in answer.fills] == [Decimal("100")]
            else:  # buying power needs no price band
                assert answer.buying_power > 0
            return
        with pytest.raises(ConnectorConfigError):
            await _use(connector, row.path)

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


@BOTH
def test_the_sign_in_is_the_key_alone(side: Side) -> None:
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

    venue = Venue(side)
    asyncio.run(work())
    assert {r.url.path for r in venue.requests} == {"/accounts"}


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
