"""``dnse-lightspeed-api-v2``: a real DNSE account, read only for good.

The key and its secret are the whole sign-in. A one-time code and a trading token serve orders at
DNSE, so this connector never asks for either, and it sends ``GET`` only.
"""

from __future__ import annotations

from typing import ClassVar

from vector_trading.connectors.models import (
    Capabilities,
    Environment,
    FieldSpec,
    OrderType,
    TimeInForce,
)

from ._dnse.base import CREDENTIALS_STEP
from ._dnse.wire import PRODUCTION_HOST
from .key import KeySignIn
from .reads import Side
from .stream import DnseStream

__all__ = ["DnseLightspeedApiV2"]


class DnseLightspeedApiV2(KeySignIn, DnseStream):
    """The live account: key and secret, no one-time code, no trading token, no order."""

    side = Side.LIVE

    id: ClassVar[str] = "dnse-lightspeed-api-v2"
    name: ClassVar[str] = "DNSE Lightspeed API v2"
    version: ClassVar[str] = "2.1.3"
    description: ClassVar[str] = (
        "Reads a real DNSE account: cash, holdings, orders, fills, quotes and account events. "
        "It never places or cancels an order."
    )
    fields: ClassVar[tuple[FieldSpec, ...]] = CREDENTIALS_STEP.fields
    capabilities: ClassVar[Capabilities] = Capabilities(
        markets=("hose", "hnx", "upcom"),
        order_types=(OrderType.LIMIT,),
        tifs=(TimeInForce.DAY,),
        environments=(Environment.LIVE,),
        supports_orders=False,
        supports_cancel=False,
        supports_partial_fill=True,
        supports_stream=True,
        supports_quote=True,
        instrument_source="venue",
        notes="Shares only. Reads the account and the market data of HOSE, HNX and UPCoM on the "
        "round-lot board, and places no order.",
    )
    base_urls: ClassVar[dict[Environment, str]] = {Environment.LIVE: f"https://{PRODUCTION_HOST}"}
    stream_hosts: ClassVar[dict[Environment, tuple[str, ...]]] = {
        Environment.LIVE: ("ws-openapi.dnse.com.vn",)
    }
