"""The connector: the core's static contract, sandbox only, read only, signed reads."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import re
from collections.abc import Callable
from decimal import Decimal
from urllib.parse import quote

import httpx
import pytest
from fake_venue import ACCOUNT_NO, NOW, Venue, config, credentials
from vector_trading.connectors.errors import AccountHalted, AuthRequired
from vector_trading.connectors.models import (
    AuthKind,
    Environment,
    OrderRequest,
    OrderStatus,
    OrderType,
    Side,
    TimeInForce,
)
from vector_trading.connectors.venues.dnse.wire import PRODUCTION_HOST
from vector_trading.extensions.testing import check_connector
from vth.community_kimnt93.dnse import SANDBOX_HOST, DnseSandboxReadOnly

Make = Callable[..., DnseSandboxReadOnly]


def run(coroutine):  # type: ignore[no-untyped-def]
    return asyncio.run(coroutine)


async def _ready(connector: DnseSandboxReadOnly) -> DnseSandboxReadOnly:
    await connector.connect()
    await connector.auth(credentials())
    return connector


def test_the_connector_meets_the_contract() -> None:
    check_connector(DnseSandboxReadOnly)


def test_it_serves_the_sandbox_only_and_declares_no_order_capability() -> None:
    assert DnseSandboxReadOnly.capabilities.environments == (Environment.SANDBOX,)
    assert DnseSandboxReadOnly.id.endswith("-sandbox")
    assert DnseSandboxReadOnly.hosts == {Environment.SANDBOX: (SANDBOX_HOST,)}
    assert DnseSandboxReadOnly.capabilities.supports_cancel is False
    assert [s.kind for s in DnseSandboxReadOnly.auth_steps] == [
        AuthKind.CREDENTIALS,
        AuthKind.COMPLETE,
    ]


def test_a_live_account_is_refused() -> None:
    with pytest.raises(AccountHalted, match="the account is LIVE"):
        DnseSandboxReadOnly(config(environment=Environment.LIVE))


@pytest.mark.parametrize(
    "base_url",
    [
        f"https://{PRODUCTION_HOST}",
        f"http://{SANDBOX_HOST}",
        f"https://{SANDBOX_HOST}:8443",
        "https://evil.example",
    ],
)
def test_a_base_url_off_the_sandbox_is_refused(base_url: str) -> None:
    with pytest.raises(AccountHalted) as raised:
        DnseSandboxReadOnly(config(base_url=base_url))
    assert raised.value.details["reason"] == "sandbox_read_only"


def test_the_sandbox_base_url_is_accepted() -> None:
    connector = DnseSandboxReadOnly(config(base_url=f"https://{SANDBOX_HOST}/"))
    assert connector.resolve_base_url(Environment.SANDBOX) == f"https://{SANDBOX_HOST}"


def test_credentials_sign_one_get_to_the_sandbox(make: Make, venue: Venue) -> None:
    connector = make()
    assert run(_ready(connector)).authenticated
    assert len(venue.requests) == 1
    request = venue.requests[0]
    assert (request.method, request.url.host, request.url.path) == ("GET", SANDBOX_HOST, "/accounts")
    headers = request.headers
    secret = credentials()["api_secret"]
    assert headers["x-api-key"] == credentials()["api_key"]
    assert secret not in str(headers) and secret not in str(request.url)
    date_value = headers["x-aux-date"]
    assert date_value == "Mon, 05 Jan 2026 03:00:00 GMT"
    match = re.fullmatch(
        r'Signature keyId="(?P<key>[^"]+)",algorithm="hmac-sha256",'
        r'headers="\(request-target\) x-aux-date",signature="(?P<sig>[^"]+)",'
        r'nonce="(?P<nonce>[0-9a-f]{32})"',
        headers["x-signature"],
    )
    assert match is not None
    message = f"(request-target): get /accounts\nx-aux-date: {date_value}\nnonce: {match['nonce']}"
    digest = hmac.new(secret.encode(), message.encode(), hashlib.sha256).digest()
    assert match["sig"] == quote(base64.b64encode(digest).decode(), safe="")


def test_no_otp_or_trading_token_is_ever_requested(make: Make, venue: Venue) -> None:
    connector = make()
    run(_ready(connector))
    assert run(connector.auth({})) is None
    paths = [r.url.path for r in venue.requests]
    assert not any(p.startswith("/registration") for p in paths)


def test_reads_need_the_key(make: Make) -> None:
    connector = make(fields={})

    async def go() -> None:
        await connector.connect()
        await connector.instruments()

    with pytest.raises(AuthRequired):
        run(go())


def test_the_account_is_read(make: Make, venue: Venue) -> None:
    snapshot = run(_go(make(), "account"))
    assert snapshot.currency == "VND"
    assert snapshot.cash == Decimal("1000000")
    assert snapshot.buying_power == Decimal("1000000")
    assert snapshot.equity == Decimal("1500000") + 200 * Decimal("26000")
    assert [(p.symbol, p.qty) for p in snapshot.positions] == [("HPG", Decimal("200"))]
    assert snapshot.at == NOW
    assert {r.method for r in venue.requests} == {"GET"}
    assert {r.url.host for r in venue.requests} == {SANDBOX_HOST}


def test_open_orders_and_fills_are_read(make: Make, venue: Venue) -> None:
    connector = make()
    orders = run(_go(connector, "open_orders"))
    assert [(o.venue_order_id, o.status) for o in orders] == [("11", OrderStatus.NEW)]
    page = run(connector.fills_since(None))
    assert [(f.fill_id, f.qty, f.price) for f in page.fills] == [
        ("12-100", Decimal("100"), Decimal("90000"))
    ]
    assert page.fills[0].fee == Decimal("9000.000")
    assert run(connector.fills_since(page.cursor)).fills == ()
    assert f"/accounts/{ACCOUNT_NO}/executions/12" in [r.url.path for r in venue.requests]
    assert {r.method for r in venue.requests} == {"GET"}


def test_the_quote_is_scaled_to_vnd(make: Make) -> None:
    connector = make()

    async def go():  # type: ignore[no-untyped-def]
        await connector.connect()
        await connector.auth(credentials())
        return await connector.quote("HPG")

    touch = run(go())
    assert (touch.bid, touch.ask) == (Decimal("25900.0"), Decimal("26000.0"))


async def _go(connector: DnseSandboxReadOnly, method: str):  # type: ignore[no-untyped-def]
    await _ready(connector)
    return await getattr(connector, method)()


ORDER = OrderRequest(
    client_order_id="test-1",
    symbol="HPG",
    side=Side.BUY,
    type=OrderType.LIMIT,
    qty=Decimal("100"),
    limit_price=Decimal("25000"),
    tif=TimeInForce.DAY,
)


def test_submit_is_refused_and_sends_nothing(make: Make, venue: Venue) -> None:
    connector = make()
    run(_ready(connector))
    sent = len(venue.requests)
    with pytest.raises(AccountHalted, match="sends no order") as raised:
        run(connector.submit(ORDER))
    assert raised.value.details["reason"] == "sandbox_read_only"
    assert len(venue.requests) == sent


def test_cancel_is_refused_and_sends_nothing(make: Make, venue: Venue) -> None:
    connector = make()
    run(_ready(connector))
    sent = len(venue.requests)
    with pytest.raises(AccountHalted, match="cancels no order"):
        run(connector.cancel("test-1"))
    assert len(venue.requests) == sent


def test_a_client_given_for_another_host_sends_nothing() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    client = httpx.AsyncClient(
        base_url=f"https://{PRODUCTION_HOST}", transport=httpx.MockTransport(handler)
    )
    connector = DnseSandboxReadOnly(config(), http=client, clock=lambda: NOW)

    async def go() -> None:
        await connector.connect()
        await connector.auth(credentials())

    with pytest.raises(AccountHalted, match="names host"):
        run(go())
    assert seen == []


def test_doctor_names_the_host_and_the_mode(make: Make) -> None:
    connector = make()

    async def go():  # type: ignore[no-untyped-def]
        await connector.connect()
        return await connector.doctor()

    checks = {c.name: c for c in run(go())}
    assert checks["host"].ok and SANDBOX_HOST in checks["host"].detail
    assert checks["read_only"].ok
    assert checks["credentials"].ok
