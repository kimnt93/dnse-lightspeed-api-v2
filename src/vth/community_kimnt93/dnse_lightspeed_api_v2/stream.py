"""The words of DNSE's event stream; vth's core opens the connection and holds it.

JSON over ``wss://<host>/v1/stream``. An order message carries the running total of an order and no
id of a fill, so it is never read as one: it only says that the orders changed, and the core then
reads them.
"""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final

from vector_trading.connectors.errors import ConnectorConfigError
from vector_trading.connectors.models import (
    AccountChanged,
    OrdersChanged,
    Quote,
    QuoteChanged,
    RulesChanged,
    StreamAnswer,
    StreamFault,
    TradingRules,
)

from ._dnse import wire
from .reads import DnseReads, Side

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vector_trading.connectors.models import StreamEvent

__all__ = ["CHANNELS_MAX", "DnseStream"]

_PATH: Final = "/v1/stream?encoding=json"
_ACCOUNT_CHANNELS: Final = ("order.STOCK.json", "position.STOCK.json")
#: ``G1`` is the round-lot board.
_MARKET_CHANNELS: Final = ("top_price.G1.json", "security_definition.G1.json")
#: Channels of one connection. DNSE's guide says 200, its sign-in answer 100: the lower one counts.
CHANNELS_MAX: Final = 100
#: Answers that ask for nothing. After ``connection_expired`` DNSE closes; the core connects again.
_NOTICES: Final = frozenset({"welcome", "subscribed", "unsubscribed", "pong", "connection_expired"})
#: ``T`` of a message with data, as DNSE's SDK reads it: d and e before o (order) and p (position).
_ORDER: Final = frozenset({"do", "eo"})
_POSITION: Final = frozenset({"dp", "ep"})
_QUOTE: Final = "q"
_DEFINITION: Final = "sd"


class DnseStream(DnseReads):
    """``StreamsEvents`` for DNSE: both sides follow the account, the live one symbols too."""

    _last_nonce: int = 0

    def stream_url(self) -> str:
        """DNSE's stream of this side, JSON encoded."""
        return f"wss://{self.stream_hosts[self.environment][0]}{_PATH}"

    def stream_hello(self, now: datetime) -> list[str]:
        """The sign-in: the key and a signature over key, second and nonce; never the secret."""
        key, secret = self._credentials()
        # DNSE wants the microsecond as nonce, and never the same one twice.
        self._last_nonce = max(int(now.timestamp() * 1_000_000), self._last_nonce + 1)
        stamp, nonce = int(now.timestamp()), str(self._last_nonce)
        signed = hmac.new(secret.encode(), f"{key}:{stamp}:{nonce}".encode(), hashlib.sha256)
        return [
            json.dumps(
                {
                    "action": "auth",
                    "api_key": key,
                    "signature": signed.hexdigest(),
                    "timestamp": stamp,
                    "nonce": nonce,
                }
            )
        ]

    def stream_subscribe(self, symbols: Sequence[str]) -> list[str]:
        """Orders and positions of the account; on the live side also the touch and the price band
        of ``symbols``. The sandbox has no market data, so it does not ask for symbols."""
        channels: list[dict[str, Any]] = [
            {"name": name, "symbols": []} for name in _ACCOUNT_CHANNELS
        ]
        wanted = sorted(set(symbols)) if self.side is Side.LIVE else []
        most = (CHANNELS_MAX - len(_ACCOUNT_CHANNELS)) // len(_MARKET_CHANNELS)
        if len(wanted) > most:
            raise ConnectorConfigError(
                f"DNSE's stream follows at most {most} symbols on one connection, and "
                f"{len(wanted)} were asked for. Ask for fewer.",
                field="symbols",
            )
        if wanted:
            channels += [{"name": name, "symbols": wanted} for name in _MARKET_CHANNELS]
        return [json.dumps({"action": "subscribe", "channels": channels})]

    def stream_read(self, message: str | bytes) -> StreamAnswer:
        """What one message means; a ``ValueError`` for one that is none of DNSE's."""
        body = wire.loads(message)
        if not isinstance(body, dict):
            raise ValueError("a stream message is not an object.")
        if "action" in body:
            return _control(body)
        return StreamAnswer(events=self._events(body))

    def _events(self, body: dict[str, Any]) -> tuple[StreamEvent, ...]:
        kind = body.get("T")
        if kind in _ORDER:
            return (OrdersChanged(),)
        if kind in _POSITION:
            return (AccountChanged(),)
        if kind == _QUOTE:
            if not body.get("bid") or not body.get("offer"):
                return ()  # one side of the book is empty: there is no touch to show
            return (QuoteChanged(self._stream_quote(body)),)
        if kind == _DEFINITION:
            return (RulesChanged(_rules(body)),)
        raise ValueError("a stream message of an unknown kind.")

    def _stream_quote(self, body: dict[str, Any]) -> Quote:
        symbol = str(body.get("symbol"))
        row = {**body, "bid": _levels(body["bid"]), "offer": _levels(body["offer"])}
        at = _time(body.get("time")) or self.now()
        found = wire.parse_quote(symbol, {"quotes": [row]}, at=at)
        if found is None:
            raise ValueError("a quote message cannot be read.")
        return found


def _control(body: dict[str, Any]) -> StreamAnswer:
    action = body["action"]
    if action == "auth_success":
        return StreamAnswer(signed_in=True)
    if action == "ping":
        stamp = {"timestamp": body["timestamp"]} if type(body.get("timestamp")) is int else {}
        return StreamAnswer(reply=(json.dumps({"action": "pong", **stamp}),))
    if action in _NOTICES:
        return StreamAnswer()
    if action == "auth_error" or (action == "error" and body.get("code") == "AUTH_FAILED"):
        return StreamAnswer(fault=StreamFault.SIGN_IN_REFUSED)
    if action == "error":
        return StreamAnswer(fault=StreamFault.VENUE_ERROR)
    raise ValueError("a stream message of an unknown action.")


def _rules(body: dict[str, Any]) -> TradingRules:
    symbol = str(body.get("symbol"))
    band = wire.Band.from_secdef(symbol, body)
    if band is None:
        raise ValueError("a security definition without a price band.")
    return TradingRules(symbol, floor=band.floor, ceiling=band.ceiling, halted=band.halted)


def _levels(side: Any) -> Any:
    """The price levels with ``quantity``: DNSE's guide names it so and its SDK ``qtty``."""
    if not isinstance(side, list):
        return side
    return [
        {**row, "quantity": row["qtty"]}
        if isinstance(row, dict) and "quantity" not in row and "qtty" in row
        else row
        for row in side
    ]


def _time(value: Any) -> datetime | None:
    """``{"Seconds", "Nanos"}`` as UTC. A text is read where the REST answer's is."""
    if not isinstance(value, dict) or type(value.get("Seconds")) is not int:
        return None
    nanos = value.get("Nanos")
    try:
        at = datetime.fromtimestamp(value["Seconds"], UTC)
    except (OverflowError, OSError, ValueError):
        return None
    return (
        at.replace(microsecond=nanos // 1000) if type(nanos) is int and 0 <= nanos < 10**9 else at
    )
