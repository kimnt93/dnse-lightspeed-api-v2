"""`dnse-lightspeed-api-v2` places, cancels and enables nothing: zero requests leave.

Each call goes through the core's connector service, on an account that every other check accepts: it is
signed in, `live_enabled` is true, it has a cap, and the package counts as proved. The plugin's own refusal
is taken out first, so what refuses here is the core. `test_the_refusal_is_really_out` shows that the class
would send an order in that state if nothing else stopped it.

Each case also runs after an order went out on `dnse-lightspeed-api-v2-sandbox` through the same service:
nothing of it, such as its trading token, helps the live connector.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from vector_trading.connectors.credentials import AccountDocument, MemoryStore
from vector_trading.connectors.errors import ORDERS_REFUSED, ConnectorError
from vector_trading.connectors.models import (
    ConnectorConfig,
    Environment,
    OrderRequest,
    OrderType,
    Side,
    TimeInForce,
)
from vector_trading.connectors.service import ConnectorService

from vth.community_kimnt93.dnse_lightspeed_api_v2 import (
    DnseLightspeedApiV2,
    DnseLightspeedApiV2Sandbox,
)
from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing, wire
from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse.base import DnseBase

TARGET = "dnse-lightspeed-api-v2:main"
SANDBOX = "dnse-lightspeed-api-v2-sandbox:main"
ORDER = OrderRequest(
    "live-1", "ACB", Side.BUY, OrderType.LIMIT, Decimal("100"), Decimal("1000000"), TimeInForce.DAY
)
CAP = Decimal("1000000000")
CALLS = ("submit", "cancel", "enable")


@pytest.fixture
def without_its_own_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The live class with everything it adds against an order taken out, and `supports_orders` true."""
    for name, member in vars(DnseBase).items():
        if callable(member) and not name.startswith("__"):
            monkeypatch.setattr(DnseLightspeedApiV2, name, member, raising=False)
    monkeypatch.setattr(
        DnseLightspeedApiV2,
        "capabilities",
        replace(DnseLightspeedApiV2.capabilities, supports_orders=True, supports_cancel=True),
    )


class Tape:
    """The recording transport in front of DNSE's stand-in."""

    def __init__(self) -> None:
        self.mock = testing.DnseMock()
        self.requests: list[httpx.Request] = []
        self.transport = httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.mock.handler(request)


def _service(home: Path, tape: Tape) -> ConnectorService:
    now = tape.mock.clock()
    store = MemoryStore()
    store.save(
        AccountDocument(
            connector="dnse-lightspeed-api-v2",
            account="main",
            environment=Environment.LIVE,
            created_at=now,
            updated_at=now,
            authenticated_at=now,
            session={"expires_at": None, "method": "credentials", "step_id": "credentials"},
            fields={"api_key": testing.API_KEY, "api_secret": testing.API_SECRET},
            live_enabled=True,
            max_order_value=CAP,
            max_orders_per_day=10,
            max_notional_per_day=CAP,
            caps_currency="VND",
        )
    )
    return ConnectorService(
        home,
        store=store,
        clock=tape.mock.clock,
        connectors={cls.id: cls for cls in (DnseLightspeedApiV2, DnseLightspeedApiV2Sandbox)},
        demo_transport=tape.transport,
        order_proof=lambda _connector_id, _cls: None,
    )


async def _make(service: ConnectorService, call: str) -> Any:
    if call == "submit":
        return await service.submit(TARGET, ORDER, dry_run=False)
    if call == "cancel":
        return await service.cancel(TARGET, ORDER.client_order_id)
    return service.enable_live(TARGET, max_order_value=str(CAP), caps_currency="VND")


async def _order_on_the_sandbox(service: ConnectorService, tape: Tape) -> None:
    """One order on the sandbox id, through the same service; the tape then starts again."""
    service.add_account(
        SANDBOX,
        fields={"api_key": testing.API_KEY, "api_secret": testing.API_SECRET},
        max_order_value=CAP,
        caps_currency="VND",
    )
    await service.auth(SANDBOX, {})
    code = {"otp_type": "email_otp", "passcode": testing.OTP_CODE}
    assert (await service.auth(SANDBOX, code))["authenticated"]
    assert (await service.submit(SANDBOX, ORDER, dry_run=False))["ack"]["venue_order_id"]
    sent = [r for r in tape.requests if r.method == "POST" and r.url.path.endswith("/orders")]
    assert [r.url.host for r in sent] == ["sb-openapi.dnse.com.vn"]
    assert {r.url.host for r in tape.requests} == {"sb-openapi.dnse.com.vn"}
    tape.requests.clear()


@pytest.mark.parametrize("before", ["nothing", "sandbox-order"])
@pytest.mark.parametrize("demo_only", ["", "1"], ids=["demo-only-off", "demo-only-on"])
@pytest.mark.parametrize("call", CALLS)
@pytest.mark.parametrize("own_refusal", [False, True], ids=["core-alone", "as-shipped"])
def test_the_live_connector_refuses_with_zero_requests(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    call: str,
    demo_only: str,
    own_refusal: bool,
    before: str,
) -> None:
    if not own_refusal:
        request.getfixturevalue("without_its_own_refusal")
    if demo_only:
        monkeypatch.setenv("VT_DEMO_ONLY", demo_only)
    else:
        monkeypatch.delenv("VT_DEMO_ONLY", raising=False)
    tape = Tape()

    async def work() -> ConnectorError:
        async with _service(tmp_path, tape) as service:
            assert service.demo_only is bool(demo_only)
            if before == "sandbox-order":
                await _order_on_the_sandbox(service, tape)
            with pytest.raises(ConnectorError) as refused:
                await _make(service, call)
            return refused.value

    error = asyncio.run(work())
    assert error.code == "CONNECTOR_HALTED"
    assert error.details["reason"] == ORDERS_REFUSED
    assert tape.requests == []


def _connector(tape: Tape) -> Any:
    config = ConnectorConfig(
        connector_id=DnseLightspeedApiV2.id,
        account="main",
        environment=Environment.LIVE,
        fields={"api_key": testing.API_KEY, "api_secret": testing.API_SECRET},
    )
    http = httpx.AsyncClient(
        base_url=DnseLightspeedApiV2.base_urls[Environment.LIVE], transport=tape.transport
    )
    return DnseLightspeedApiV2(config, http=http, clock=tape.mock.clock)


@pytest.mark.parametrize("signed_in", [False, True], ids=["not-signed-in", "signed-in"])
def test_both_checks_refuse_as_submit_and_cancel_do_with_zero_requests(signed_in: bool) -> None:
    """vth asks a connector that has both methods, so the live one has them, and neither allows
    anything: the code, the words and the details are those of ``submit`` and ``cancel``."""
    tape = Tape()

    async def refusal(call: Any) -> tuple[str, str, Any]:
        with pytest.raises(ConnectorError) as refused:
            await call
        return refused.value.code, str(refused.value), refused.value.details

    async def work() -> None:
        connector = _connector(tape)
        await connector.connect()
        if signed_in:
            await connector.auth({"api_key": testing.API_KEY, "api_secret": testing.API_SECRET})
            assert connector.authenticated
        tape.requests.clear()
        said = [
            await refusal(call)
            for call in (
                connector.check_order(ORDER),
                connector.submit(ORDER),
                connector.check_cancel(ORDER.client_order_id),
                connector.cancel(ORDER.client_order_id),
            )
        ]
        assert said == [said[0]] * 4
        code, _, details = said[0]
        assert (code, details["reason"]) == ("CONNECTOR_HALTED", ORDERS_REFUSED)

    asyncio.run(work())
    assert tape.requests == []


def test_the_refusal_is_really_out(without_its_own_refusal: None) -> None:
    """The control of the test above: outside the service, the same class sends the order."""
    tape = Tape()

    async def work() -> None:
        connector = _connector(tape)
        await connector.connect()
        expires = tape.mock.clock() + timedelta(hours=8)
        connector._session = wire.TradingSession(testing.TOKEN, expires)
        connector._mark_authenticated()
        await connector.submit(ORDER)

    asyncio.run(work())
    assert [r.method for r in tape.requests].count("POST") == 1
