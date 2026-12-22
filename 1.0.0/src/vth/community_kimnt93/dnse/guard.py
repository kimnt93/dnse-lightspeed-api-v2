"""The sandbox and read-only guard: every request goes to the DNSE sandbox as a GET, or none.

The connector reaches one host, the DNSE OpenAPI sandbox (UAT), ``SANDBOX_HOST``. The host is a
constant: no account field, option, base URL or environment variable can change it. Each
request is checked before it is sent, twice: by the connector, on the request it built, and by
``GuardTransport``, the transport of the HTTP client the connector opens. A request that is not
``GET`` over ``https`` to ``SANDBOX_HOST`` on port 443 raises ``refusal`` and nothing is sent.

It follows the demo-only guard of the core (``vector_trading.connectors.demo_guard``): the same
URL rules (scheme, user information, port, exact host, a trailing dot is another host), read by
both ``httpx`` and ``urllib`` so that the two parsers cannot disagree.
"""

from __future__ import annotations

from types import TracebackType
from typing import Final
from urllib.parse import urlsplit

import httpx
from vector_trading.connectors.errors import AccountHalted

__all__ = [
    "READ_METHODS",
    "SANDBOX_HOST",
    "SANDBOX_URL",
    "GuardTransport",
    "refusal",
    "require_read",
    "require_request",
    "require_sandbox_url",
    "url_problem",
]

#: The one host this connector may reach: the DNSE OpenAPI sandbox (UAT). Fixed in code.
SANDBOX_HOST: Final = "openapi-uat.dnse.com.vn"
SANDBOX_URL: Final = f"https://{SANDBOX_HOST}"
#: The only HTTP methods it sends: reads. Orders, cancels and OTP requests are POST or DELETE.
READ_METHODS: Final = frozenset({"GET"})
_HTTPS_PORT: Final = 443


def refusal(why: str) -> AccountHalted:
    """The guard's refusal: ``CONNECTOR_HALTED``, reason ``sandbox_read_only``, nothing sent."""
    error = AccountHalted(
        f"this connector is sandbox only and read only: {why}. It sends GET requests to "
        f"{SANDBOX_URL} and nothing else. Nothing was sent.",
        reason="sandbox_read_only",
    )
    error.details["guard"] = "sandbox_read_only"
    return error


def url_problem(url: object) -> str | None:
    """Why ``url`` is not on the DNSE sandbox, or ``None``.

    The URL must be ``https``, carry no user information, use port 443 (written or not) and name
    exactly ``SANDBOX_HOST``; only the letter case of the host may differ.
    """
    text = str(url) if url is not None else ""
    if not text:
        return "the request has no URL"
    try:
        parsed = url if isinstance(url, httpx.URL) else httpx.URL(text)
        split = urlsplit(text)
        split_port = split.port
    except (ValueError, TypeError, httpx.InvalidURL):
        return "its URL cannot be read"
    if parsed.scheme != "https" or split.scheme.lower() != "https":
        return f"its URL is not https (scheme '{parsed.scheme}')"
    if parsed.userinfo or split.username is not None or split.password is not None:
        return "its URL carries user information"
    if parsed.port not in (None, _HTTPS_PORT) or split_port not in (None, _HTTPS_PORT):
        return f"its URL uses port {parsed.port if parsed.port is not None else split_port}"
    host = parsed.raw_host.decode("ascii", "replace").lower()
    if host != SANDBOX_HOST or (split.hostname or "") != SANDBOX_HOST:
        return f"its URL names host '{host}', not {SANDBOX_HOST}"
    return None


def require_sandbox_url(url: object) -> None:
    """Raise ``refusal`` unless ``url`` is on the DNSE sandbox."""
    problem = url_problem(url)
    if problem is not None:
        raise refusal(problem)


def require_read(method: str) -> None:
    """Raise ``refusal`` unless ``method`` is a read."""
    if str(method).upper() not in READ_METHODS:
        raise refusal(f"{str(method).upper()} is not a read; this connector sends no order")


def require_request(request: httpx.Request) -> None:
    """Raise ``refusal`` unless ``request`` is a GET to the DNSE sandbox."""
    require_read(request.method)
    require_sandbox_url(request.url)


class GuardTransport(httpx.AsyncBaseTransport):
    """An ``httpx`` transport that sends only GET requests to the DNSE sandbox.

    Every request, a redirect included (each is a new request), is checked before it reaches
    ``inner``; any other request raises ``refusal`` and nothing is sent.
    """

    def __init__(self, inner: httpx.AsyncBaseTransport | None = None) -> None:
        self._inner = inner if inner is not None else httpx.AsyncHTTPTransport(retries=2)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        require_request(request)
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def __aenter__(self) -> GuardTransport:
        await self._inner.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc: BaseException | None = None,
        tb: TracebackType | None = None,
    ) -> None:
        await self._inner.__aexit__(exc_type, exc, tb)
