"""``dnse-lightspeed-api-v2-sandbox``: an account on DNSE's sandbox, with test money.

It signs in with the key alone, like the live connector: only an order needs DNSE's trading token.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from vector_trading.connectors.models import (
    Capabilities,
    Environment,
    FieldSpec,
    OrderType,
    TimeInForce,
)

from ._dnse.base import CREDENTIALS_STEP
from ._dnse.wire import SANDBOX_HOST
from .key import KeySignIn
from .reads import Side
from .stream import DnseStream

if TYPE_CHECKING:
    from datetime import datetime

    from vector_trading.connectors.models import Quote

__all__ = ["DnseLightspeedApiV2Sandbox"]


class DnseLightspeedApiV2Sandbox(KeySignIn, DnseStream):
    """The sandbox account: key and secret, reads and events, no order in this version."""

    side = Side.SANDBOX

    id: ClassVar[str] = "dnse-lightspeed-api-v2-sandbox"
    name: ClassVar[str] = "DNSE Lightspeed API v2 (sandbox)"
    version: ClassVar[str] = "2.0.0"
    description: ClassVar[str] = (
        "Reads an account on DNSE's sandbox: cash, holdings, orders, fills and account events. "
        "Test money only."
    )
    fields: ClassVar[tuple[FieldSpec, ...]] = CREDENTIALS_STEP.fields
    capabilities: ClassVar[Capabilities] = Capabilities(
        markets=("hose", "hnx", "upcom"),
        order_types=(OrderType.LIMIT,),
        tifs=(TimeInForce.DAY,),
        environments=(Environment.SANDBOX,),
        supports_orders=False,
        supports_cancel=False,
        supports_partial_fill=True,
        supports_stream=True,
        supports_quote=False,
        instrument_source="venue",
        notes="Shares only. The sandbox has no market data: no list of instruments, no price band "
        "and no quote. This version places and cancels no order.",
    )
    base_urls: ClassVar[dict[Environment, str]] = {Environment.SANDBOX: f"https://{SANDBOX_HOST}"}
    stream_hosts: ClassVar[dict[Environment, tuple[str, ...]]] = {
        Environment.SANDBOX: ("ws-sb-openapi.dnse.com.vn",)
    }

    async def quote(self, symbol: str, *, at: datetime | None = None) -> Quote | None:
        """``None``: the sandbox has no quote, and it is not asked for one."""
        return None
