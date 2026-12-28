"""What both connectors share: the requests each may send, and no order.

A connector names its rows of :data:`ENDPOINTS` with ``side``. ``_call``, the only place that sends,
looks the request up there first: a method or an address that has no row is refused and nothing
leaves.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from enum import Flag, auto
from typing import TYPE_CHECKING, Any, ClassVar, Final, NoReturn

from vector_trading.connectors.errors import ORDERS_REFUSED, AccountHalted

from ._dnse.base import DnseBase
from ._dnse.wire import Context

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vector_trading.connectors.models import Check, OrderAck, OrderRequest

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

    def matches(self, method: str, path: str) -> bool:
        """Whether a request is one of this row."""
        pattern = "".join(
            _PARTS[part[1:-1]] if part.startswith("{") else re.escape(part)
            for part in re.split(r"(\{\w+\})", self.path)
        )
        return method == self.method and re.fullmatch(pattern, path) is not None


#: Every request of the two connectors, all ``GET``.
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
)


class DnseReads(DnseBase):
    """The shared DNSE flow without its orders, held to the rows of one side."""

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
        if trading or not any(
            self.side in row.side and row.matches(method, path) for row in ENDPOINTS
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
            missing_on_sandbox=missing_on_sandbox,
        )

    def _refuse_orders(self) -> NoReturn:
        raise AccountHalted(
            f"connector '{self.id}' reads the account only. Nothing was sent. Use DNSE's own "
            "app to place or cancel an order.",
            reason=ORDERS_REFUSED,
        )

    def require_order_session(self) -> None:
        """No session is one for orders."""
        self._refuse_orders()

    async def submit(self, order: OrderRequest) -> OrderAck:
        """Refused; nothing is sent."""
        self._refuse_orders()

    async def cancel(self, client_order_id: str) -> None:
        """Refused; nothing is sent."""
        self._refuse_orders()

    async def doctor(self) -> list[Check]:
        """The checks of the shared flow; ``permissions`` speaks of reading."""
        return [
            replace(
                check,
                detail="a DNSE sub-account is available to read" if check.ok else check.detail,
                fix="Open a sub-account at DNSE.",
            )
            if check.name == "permissions"
            else check
            for check in await super().doctor()
        ]
