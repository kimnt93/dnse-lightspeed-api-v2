"""DNSE's stand-in for the tests: the recorded answers of ``_dnse/testing.py`` behind a tape."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from vector_trading.connectors.credentials import AccountDocument, MemoryStore
from vector_trading.connectors.models import (
    ConnectorConfig,
    Environment,
    OrderRequest,
    OrderType,
    TimeInForce,
)
from vector_trading.connectors.models import Side as Way
from vector_trading.connectors.service import ConnectorService

from vth.community_kimnt93.dnse_lightspeed_api_v2 import (
    DnseLightspeedApiV2,
    DnseLightspeedApiV2Sandbox,
)
from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import ENDPOINTS, Endpoint, Side

LIVE, SANDBOX = DnseLightspeedApiV2, DnseLightspeedApiV2Sandbox
CLASSES = {Side.LIVE: LIVE, Side.SANDBOX: SANDBOX}
FIELDS = {"api_key": testing.API_KEY, "api_secret": testing.API_SECRET}
CODE = {"otp_type": "email_otp", "passcode": testing.OTP_CODE}
#: BUY 100 ACB at 25,000 VND, for the day.
ORDER = OrderRequest(
    "c-1", "ACB", Way.BUY, OrderType.LIMIT, Decimal("100"), Decimal("25000"), TimeInForce.DAY
)

Answer = Callable[[httpx.Request], "httpx.Response | None"]


def error(name: str) -> httpx.Response:
    """One recorded error answer."""
    entry = testing.fixture("errors")[name]
    return httpx.Response(entry["status"], json=entry["body"], headers=entry.get("headers"))


class Venue:
    """One side of DNSE. The sandbox answers as DNSE's sandbox did: no market data, no executions, and an
    order without the price and the fee of its fill.

    A test that needs that price or that fee says so with ``prices=True``: the orders, the holdings and the
    cash then have the form of DNSE's document. The live side always has it.
    """

    def __init__(self, side: Side, *, prices: bool = False) -> None:
        self.side, self.cls = side, CLASSES[side]
        self.environment = Environment.LIVE if side is Side.LIVE else Environment.SANDBOX
        self.mock = testing.DnseMock(as_seen=side is Side.SANDBOX and not prices)
        self.requests: list[httpx.Request] = []
        #: Answers instead of the stand-in when it returns a response.
        self.answer: Answer = lambda _request: None
        self.transport = httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        said = self.answer(request)
        if said is None and self.side is Side.SANDBOX and _is_not_there(request.url.path):
            said = self.mock._error("not_found")
        return said or self.mock.handler(request)

    def order(self, *, filled: bool = True, quantity: int = 100) -> str:
        """An order that is in DNSE's book already; its id."""
        body = {
            "symbol": "ACB", "side": "NB", "orderType": "LO", "price": 23000,
            "quantity": quantity, "loanPackageId": 1,
        }  # fmt: skip
        venue_order_id = str(self.mock._create_order(body).json()["id"])
        if filled:
            self.mock.fill(venue_order_id)
        return venue_order_id

    def connector(self, **options: str) -> Any:
        """A connector of this side that is not signed in."""
        config = ConnectorConfig(
            connector_id=self.cls.id, account="main", environment=self.environment, fields=FIELDS,
            options=options,
        )  # fmt: skip
        http = httpx.AsyncClient(
            base_url=self.cls.base_urls[self.environment], transport=self.transport
        )
        return self.cls(config, http=http, clock=self.mock.clock)

    async def signed_in(self, **options: str) -> Any:
        """A connector of this side after its whole sign-in."""
        connector = self.connector(**options)
        await connector.connect()
        await sign_in(connector)
        return connector

    def writes(self, method: str) -> list[httpx.Request]:
        """The order requests (``POST``) or the cancel requests (``DELETE``) so far."""
        return [r for r in self.requests if r.method == method and "/orders" in r.url.path]

    def rows(self) -> set[Endpoint]:
        """The rows of the table that the requests so far belong to; every request has one."""
        found = set()
        for request in self.requests:
            (row,) = (r for r in ENDPOINTS if r.matches(request.method, request.url.path))
            found.add(row)
        return found


def _is_not_there(path: str) -> bool:
    """What DNSE's sandbox answers with 404, in either form of the stand-in."""
    return path.startswith(("/market/", "/price/")) or "/executions/" in path


async def sign_in(connector: Any) -> None:
    """The key, and on the sandbox the one-time code."""
    if await connector.auth(dict(FIELDS)) is not None:
        assert await connector.auth(dict(CODE)) is None
    assert connector.authenticated


class Accounts:
    """vth's connector service on a scratch home: one account of each connector and DNSE's stand-ins.

    ``process()`` gives the service of a new process: the files and the stored accounts stay. The live
    account is one that every other check accepts: signed in, enabled, with a cap. ``prices`` is that of
    ``Venue``, for the sandbox account.
    """

    sandbox = f"{SANDBOX.id}:main"
    live = f"{LIVE.id}:main"
    cap = Decimal("1000000000000")

    def __init__(self, home: Path, *, prices: bool = False) -> None:
        self.home, self.store = home, MemoryStore()
        self.venues = {side: Venue(side, prices=prices) for side in (Side.SANDBOX, Side.LIVE)}
        self.venue, self.live_venue = self.venues[Side.SANDBOX], self.venues[Side.LIVE]
        self.clock = self.live_venue.mock.clock = self.venue.mock.clock
        for side, session in ((Side.SANDBOX, {}), (Side.LIVE, {"expires_at": None})):
            self.store.save(self._account(side, session))

    def _account(self, side: Side, session: dict[str, Any]) -> AccountDocument:
        now = self.clock()
        return AccountDocument(
            connector=CLASSES[side].id,
            account="main",
            environment=self.venues[side].environment,
            created_at=now,
            updated_at=now,
            authenticated_at=now if session else None,
            session=session,
            fields=dict(FIELDS),
            live_enabled=side is Side.LIVE,
            max_order_value=self.cap,
            caps_currency="VND",
        )

    def signed_in_with_part_one(self) -> None:
        """The sandbox account as version 2.0.0 stored it: signed in with the key, no token."""
        session = {"expires_at": None, "method": "credentials", "step_id": "credentials"}
        self.store.save(self._account(Side.SANDBOX, session))

    def _handle(self, request: httpx.Request) -> httpx.Response:
        (side,) = (s for s, c in CLASSES.items() if httpx.URL(_base(c)).host == request.url.host)
        return self.venues[side]._handle(request)

    def process(self) -> ConnectorService:
        return ConnectorService(
            self.home,
            store=self.store,
            clock=self.clock,
            connectors={cls.id: cls for cls in CLASSES.values()},
            demo_transport=httpx.MockTransport(self._handle),
            order_proof=lambda _connector_id, _cls: None,
        )

    async def sign_in(self, service: ConnectorService) -> None:
        """The sandbox account, from the first step on."""
        answer = await service.auth(self.sandbox, dict(FIELDS))
        assert answer["step"]["id"] == "otp"
        assert (await service.auth(self.sandbox, dict(CODE)))["authenticated"]


def _base(cls: Any) -> str:
    (url,) = cls.base_urls.values()
    return str(url)


def order(client_order_id: str, **changes: Any) -> OrderRequest:
    """``ORDER`` under another id, with ``changes``."""
    return replace(ORDER, client_order_id=client_order_id, **changes)
