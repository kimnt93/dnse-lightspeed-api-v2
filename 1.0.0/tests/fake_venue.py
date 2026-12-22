"""A recording venue for the tests: an ``httpx`` mock transport with fake sandbox answers.

Every value here is made up: the sub-account, the symbols, the amounts. No test opens a socket.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime

import httpx
import pytest
from vector_trading.connectors.contract import ConnectorContract
from vector_trading.connectors.models import ConnectorConfig, Environment
from vth.community_kimnt93.dnse import DnseSandboxReadOnly

MARKER = ConnectorContract.secret_marker
NOW = datetime(2026, 1, 5, 3, 0, tzinfo=UTC)
ACCOUNT_NO = "SANDBOX-0001"

ANSWERS: dict[str, object] = {
    "/accounts": {"accounts": [{"id": ACCOUNT_NO}]},
    f"/accounts/{ACCOUNT_NO}/balances": {
        "stock": {"availableCash": 1000000, "totalCash": 1500000, "totalDebt": 0}
    },
    f"/accounts/{ACCOUNT_NO}/positions": {
        "positions": [
            {
                "symbol": "HPG",
                "side": "NB",
                "marketType": "STOCK",
                "status": "OPEN",
                "openQuantity": 200,
                "costPrice": 25000,
                "marketPrice": 26000,
            },
            {"symbol": "VNM", "status": "CLOSED", "openQuantity": 0},
        ]
    },
    f"/accounts/{ACCOUNT_NO}/orders": {
        "totalPages": 1,
        "orders": [
            {
                "id": "11",
                "symbol": "HPG",
                "side": "NB",
                "orderType": "LO",
                "orderStatus": "New",
                "price": 25500,
                "quantity": 100,
                "fillQuantity": 0,
                "averagePrice": 0,
                "createdDate": "2026-01-05T02:10:00Z",
            },
            {
                "id": "12",
                "symbol": "FPT",
                "side": "NS",
                "orderType": "LO",
                "orderStatus": "Filled",
                "price": 90000,
                "quantity": 100,
                "fillQuantity": 100,
                "averagePrice": 90000,
                "createdDate": "2026-01-05T02:20:00Z",
            },
        ],
    },
    f"/accounts/{ACCOUNT_NO}/executions/12": {
        "id": "12",
        "symbol": "FPT",
        "side": "NS",
        "feeRate": "0.001",
        "reports": [
            {
                "lastQuantity": 100,
                "fillQuantity": 100,
                "lastPrice": 90000,
                "createdDate": "2026-01-05T02:21:00Z",
            }
        ],
    },
    "/price/HPG/quotes/latest": {
        "quotes": [
            {
                "symbol": "HPG",
                "boardId": "G1",
                "bid": [{"price": "25.9", "quantity": 1000}],
                "offer": [{"price": "26.0", "quantity": 500}],
            }
        ]
    },
}


class Venue:
    """The fake sandbox: answers ``ANSWERS`` by path and records every request it receives."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        answer = ANSWERS.get(request.url.path)
        if answer is None:
            return httpx.Response(404, json={"code": "NOT_FOUND", "message": "no such path"})
        return httpx.Response(200, content=json.dumps(answer).encode())

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)


def credentials() -> dict[str, str]:
    return {"api_key": f"key-{MARKER}", "api_secret": f"secret-{MARKER}"}


def config(**changes: object) -> ConnectorConfig:
    values: dict[str, object] = {
        "connector_id": DnseSandboxReadOnly.id,
        "account": "main",
        "environment": Environment.SANDBOX,
        "fields": credentials(),
    }
    values.update(changes)
    return ConnectorConfig(**values)  # type: ignore[arg-type]


@pytest.fixture
def venue() -> Venue:
    return Venue()


@pytest.fixture
def make(venue: Venue) -> Callable[..., DnseSandboxReadOnly]:
    """A connector whose guarded client sends to the fake venue."""

    def build(**changes: object) -> DnseSandboxReadOnly:
        return DnseSandboxReadOnly(
            config(**changes), clock=lambda: NOW, transport=venue.transport()
        )

    return build
