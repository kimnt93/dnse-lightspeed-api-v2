"""The guard: only GET requests to the DNSE sandbox host leave the connector; nothing else."""

from __future__ import annotations

import asyncio

import httpx
import pytest
from vector_trading.connectors.errors import AccountHalted
from vector_trading.connectors.venues.dnse.wire import PRODUCTION_HOST
from vth.community_kimnt93.dnse.guard import (
    SANDBOX_HOST,
    GuardTransport,
    require_read,
    require_sandbox_url,
    url_problem,
)

#: A user name in a URL (written apart so that no line reads as a URL to another host).
USER = "someone"


def test_the_sandbox_host_is_the_core_dnse_sandbox_host() -> None:
    from vector_trading.connectors.demo_guard import DEMO_ENDPOINTS
    from vector_trading.connectors.venues.dnse.wire import SANDBOX_HOST as CORE_SANDBOX

    assert SANDBOX_HOST == CORE_SANDBOX == DEMO_ENDPOINTS["dnse-sandbox"]
    assert SANDBOX_HOST != PRODUCTION_HOST


@pytest.mark.parametrize(
    "url",
    [
        f"https://{SANDBOX_HOST}",
        f"https://{SANDBOX_HOST}/accounts",
        f"https://{SANDBOX_HOST}:443/accounts?x=1",
        f"https://{SANDBOX_HOST.upper()}/accounts",
    ],
)
def test_the_sandbox_url_is_allowed(url: str) -> None:
    assert url_problem(url) is None
    require_sandbox_url(url)


@pytest.mark.parametrize(
    ("url", "why"),
    [
        (f"https://{PRODUCTION_HOST}/accounts", f"names host '{PRODUCTION_HOST}'"),
        (f"http://{SANDBOX_HOST}/accounts", "not https"),
        (f"https://{SANDBOX_HOST}:8443/accounts", "port 8443"),
        (f"https://{SANDBOX_HOST}./accounts", "names host"),
        (f"https://{SANDBOX_HOST}@evil.example/accounts", "user information"),
        (f"https://{USER}@{SANDBOX_HOST}/accounts", "user information"),
        (f"https://{SANDBOX_HOST}.evil.example/accounts", "names host"),
        ("https://evil.example/accounts", "names host"),
        ("", "no URL"),
    ],
)
def test_any_other_url_is_refused(url: str, why: str) -> None:
    problem = url_problem(url)
    assert problem is not None and why in problem
    with pytest.raises(AccountHalted) as raised:
        require_sandbox_url(url)
    assert raised.value.code == "CONNECTOR_HALTED"
    assert raised.value.details == {"reason": "sandbox_read_only", "guard": "sandbox_read_only"}


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE", "post"])
def test_only_reads_are_allowed(method: str) -> None:
    require_read("GET")
    require_read("get")
    with pytest.raises(AccountHalted, match="not a read"):
        require_read(method)


def _send(request: httpx.Request) -> tuple[list[httpx.Request], BaseException | None]:
    seen: list[httpx.Request] = []

    def handler(sent: httpx.Request) -> httpx.Response:
        seen.append(sent)
        return httpx.Response(200, json={})

    async def run() -> None:
        async with httpx.AsyncClient(transport=GuardTransport(httpx.MockTransport(handler))) as c:
            await c.send(request)

    try:
        asyncio.run(run())
    except AccountHalted as error:
        return seen, error
    return seen, None


def test_the_transport_sends_a_sandbox_get() -> None:
    seen, error = _send(httpx.Request("GET", f"https://{SANDBOX_HOST}/accounts"))
    assert error is None
    assert [r.url.host for r in seen] == [SANDBOX_HOST]


@pytest.mark.parametrize(
    ("method", "url"),
    [
        ("POST", f"https://{SANDBOX_HOST}/accounts/SANDBOX-0001/orders"),
        ("DELETE", f"https://{SANDBOX_HOST}/accounts/SANDBOX-0001/orders/1"),
        ("POST", f"https://{SANDBOX_HOST}/registration/trading-token"),
        ("GET", f"https://{PRODUCTION_HOST}/accounts"),
        ("GET", f"http://{SANDBOX_HOST}/accounts"),
    ],
)
def test_the_transport_sends_nothing_else(method: str, url: str) -> None:
    seen, error = _send(httpx.Request(method, url))
    assert isinstance(error, AccountHalted)
    assert seen == []
