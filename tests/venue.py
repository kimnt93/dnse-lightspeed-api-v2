"""DNSE's stand-in for the tests: the recorded answers of ``_dnse/testing.py`` behind a tape."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx
from vector_trading.connectors.models import ConnectorConfig, Environment

from vth.community_kimnt93.dnse_lightspeed_api_v2 import (
    DnseLightspeedApiV2,
    DnseLightspeedApiV2Sandbox,
)
from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import ENDPOINTS, Endpoint, Side

LIVE, SANDBOX = DnseLightspeedApiV2, DnseLightspeedApiV2Sandbox
CLASSES = {Side.LIVE: LIVE, Side.SANDBOX: SANDBOX}
FIELDS = {"api_key": testing.API_KEY, "api_secret": testing.API_SECRET}

Answer = Callable[[httpx.Request], "httpx.Response | None"]


def error(name: str) -> httpx.Response:
    """One recorded error answer."""
    entry = testing.fixture("errors")[name]
    return httpx.Response(entry["status"], json=entry["body"], headers=entry.get("headers"))


class Venue:
    """One side of DNSE. The sandbox answers as DNSE's sandbox did: no market data, no executions."""

    def __init__(self, side: Side) -> None:
        self.side, self.cls = side, CLASSES[side]
        self.environment = Environment.LIVE if side is Side.LIVE else Environment.SANDBOX
        self.mock = testing.DnseMock(as_seen=side is Side.SANDBOX)
        self.requests: list[httpx.Request] = []
        #: Answers instead of the stand-in when it returns a response.
        self.answer: Answer = lambda _request: None
        self.transport = httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.answer(request) or self.mock.handler(request)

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

    def rows(self) -> set[Endpoint]:
        """The rows of the table that the requests so far belong to; every request has one."""
        found = set()
        for request in self.requests:
            (row,) = (r for r in ENDPOINTS if r.matches(request.method, request.url.path))
            found.add(row)
        return found


async def sign_in(connector: Any) -> None:
    assert await connector.auth(dict(FIELDS)) is None and connector.authenticated
