"""What both connectors share: the requests each may send.

A connector names its rows of :data:`ENDPOINTS` with ``side``. ``_call``, the only place that sends,
looks the request up there first: a method or an address that has no row is refused and nothing
leaves. The trading token goes with the two rows that need it and with no other.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Flag, auto
from typing import TYPE_CHECKING, Any, ClassVar, Final

from vector_trading.connectors.errors import ORDERS_REFUSED, AccountHalted

from ._dnse.base import DnseBase
from ._dnse.wire import Context

if TYPE_CHECKING:
    from collections.abc import Mapping

__all__ = ["ENDPOINTS", "DnseReads", "Endpoint", "Side"]


class Side(Flag):
    """Which connector may send a request."""

    SANDBOX = auto()
    LIVE = auto()
    BOTH = SANDBOX | LIVE


#: What may stand for a name in a path. A symbol is percent-encoded and is never ``.`` or ``..``.
_PARTS: Final = {
    "accountNo": r"[0-9A-Za-z_-]+",
    "orderId": r"[0-9A-Za-z_-]+",
    "symbol": r"(?!\.\.?/)[0-9A-Za-z%~_.-]+",
}


@dataclass(frozen=True)
class Endpoint:
    """One row of the endpoint table of the README."""

    method: str
    path: str
    side: Side
    #: Whether the request carries the trading token. It is sent with it or not at all.
    trading: bool = False

    def matches(self, method: str, path: str) -> bool:
        """Whether a request is one of this row."""
        pattern = "".join(
            _PARTS[part[1:-1]] if part.startswith("{") else re.escape(part)
            for part in re.split(r"(\{\w+\})", self.path)
        )
        return method == self.method and re.fullmatch(pattern, path) is not None


#: Every request of the two connectors. The live one sends ``GET`` only. The four writes are the two
#: sign-in calls, one order and one cancel, on the sandbox alone.
#: The sandbox answers 404 to the rows of market data and to
#: ``executions``; it still asks, so that the day DNSE serves them they are read.
ENDPOINTS: Final[tuple[Endpoint, ...]] = (
    Endpoint("GET", "/accounts", Side.BOTH),
    Endpoint("GET", "/accounts/{accountNo}/balances", Side.BOTH),
    Endpoint("GET", "/accounts/{accountNo}/positions", Side.BOTH),
    Endpoint("GET", "/accounts/{accountNo}/ppse", Side.BOTH),
    Endpoint("GET", "/accounts/{accountNo}/loan-packages", Side.BOTH),
    Endpoint("GET", "/accounts/{accountNo}/orders", Side.BOTH),
    Endpoint("GET", "/accounts/{accountNo}/orders/{orderId}", Side.SANDBOX),
    Endpoint("GET", "/accounts/{accountNo}/executions/{orderId}", Side.BOTH),
    Endpoint("GET", "/market/instruments", Side.BOTH),
    Endpoint("GET", "/price/{symbol}/secdef", Side.BOTH),
    Endpoint("GET", "/price/{symbol}/quotes/latest", Side.LIVE),
    Endpoint("POST", "/registration/send-email-otp", Side.SANDBOX),
    Endpoint("POST", "/registration/trading-token", Side.SANDBOX),
    Endpoint("POST", "/accounts/{accountNo}/orders", Side.SANDBOX, trading=True),
    Endpoint("DELETE", "/accounts/{accountNo}/orders/{orderId}", Side.SANDBOX, trading=True),
)


class DnseReads(DnseBase):
    """The shared DNSE flow, held to the rows of one side."""

    side: ClassVar[Side]

    async def _call(
        self,
        method: str,
        path: str,
        *,
        context: Context = Context.SIGNED_READ,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
        trading: bool = False,
        missing_on_sandbox: bool = False,
    ) -> Any:
        """One signed request of this connector's rows; any other is refused before it is made."""
        if not any(
            self.side in row.side and row.trading is trading and row.matches(method, path)
            for row in ENDPOINTS
        ):
            raise AccountHalted(
                f"connector '{self.id}' does not send this request. Nothing was sent.",
                reason=ORDERS_REFUSED,
            )
        return await super()._call(
            method,
            path,
            context=context,
            params=params,
            body=body,
            trading=trading,
            missing_on_sandbox=missing_on_sandbox,
        )
