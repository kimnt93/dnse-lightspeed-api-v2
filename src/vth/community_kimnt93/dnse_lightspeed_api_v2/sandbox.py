"""``dnse-lightspeed-api-v2-sandbox``: an account on DNSE's sandbox, with test money.

The only connector of this package that places and cancels an order. The sign-in, the order and the
cancel are those of ``_dnse/``: the key, then the one-time code, for which DNSE gives a trading
token of 8 hours.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from vector_trading.connectors.models import (
    AuthStep,
    Capabilities,
    Environment,
    FieldSpec,
    OrderType,
    TimeInForce,
)

from ._dnse.base import COMPLETE_STEP, CREDENTIALS_STEP, OTP_STEP
from ._dnse.wire import SANDBOX_HOST
from .reads import Side
from .stream import DnseStream

if TYPE_CHECKING:
    from datetime import datetime

    from vector_trading.connectors.models import Quote

__all__ = ["DnseLightspeedApiV2Sandbox"]


class DnseLightspeedApiV2Sandbox(DnseStream):
    """The sandbox account: key and one-time code, reads and events, LIMIT orders for the day."""

    side = Side.SANDBOX

    id: ClassVar[str] = "dnse-lightspeed-api-v2-sandbox"
    name: ClassVar[str] = "DNSE Lightspeed API v2 (sandbox)"
    version: ClassVar[str] = "2.1.2"
    description: ClassVar[str] = (
        "An account on DNSE's sandbox: cash, holdings, orders, fills and account events. "
        "Places and cancels limit orders for the day. Test money only."
    )
    fields: ClassVar[tuple[FieldSpec, ...]] = CREDENTIALS_STEP.fields
    auth_steps: ClassVar[tuple[AuthStep, ...]] = (CREDENTIALS_STEP, OTP_STEP, COMPLETE_STEP)
    capabilities: ClassVar[Capabilities] = Capabilities(
        markets=("hose", "hnx", "upcom"),
        order_types=(OrderType.LIMIT,),
        tifs=(TimeInForce.DAY,),
        environments=(Environment.SANDBOX,),
        supports_orders=True,
        supports_cancel=True,
        supports_partial_fill=True,
        supports_stream=True,
        supports_quote=False,
        instrument_source="venue",
        notes="Shares only, LIMIT orders for the day in lots of 100. An order there fills by itself. "
        "The sandbox has no market data: no list of instruments, no price band and no quote.",
    )
    base_urls: ClassVar[dict[Environment, str]] = {Environment.SANDBOX: f"https://{SANDBOX_HOST}"}
    stream_hosts: ClassVar[dict[Environment, tuple[str, ...]]] = {
        Environment.SANDBOX: ("ws-sb-openapi.dnse.com.vn",)
    }

    async def quote(self, symbol: str, *, at: datetime | None = None) -> Quote | None:
        """``None``: the sandbox has no quote, and it is not asked for one."""
        return None
