"""The words of DNSE's event stream, and what vth's core makes of them.

The data messages have the fields of DNSE's guide with made-up numbers; the letter in ``T`` is the one DNSE's
SDK reads. ``GUIDE_*`` are the messages of the connection itself.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from vector_trading.connectors import stream
from vector_trading.connectors.credentials import MemoryStore
from vector_trading.connectors.errors import ConnectorConfigError
from vector_trading.connectors.models import (
    AccountChanged,
    OrdersChanged,
    QuoteChanged,
    RulesChanged,
    StreamAnswer,
    StreamFault,
)
from vector_trading.connectors.service import AccountRef, ConnectorService
from vector_trading.connectors.stream import WatchState, WatchUpdate
from venue import FIELDS, Venue

from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import Side

NOW = datetime(2026, 3, 24, 3, 0, 0, 123456, tzinfo=UTC)
SIDES = pytest.mark.parametrize("side", [Side.LIVE, Side.SANDBOX], ids=["live", "sandbox"])

GUIDE_WELCOME = {"action": "welcome", "session_id": "session-1"}
GUIDE_SIGNED_IN = {"action": "auth_success", "rate_limit": {"subscriptions_max": 100}}
GUIDE_REFUSED = {"action": "error", "code": "AUTH_FAILED", "message": "Authentication failed"}
GUIDE_PING = {"action": "ping", "timestamp": 1774321200123}

POSITION = {
    "T": "ep",
    "position": {
        "id": 100001, "accountNo": "0000000001", "symbol": "ACB", "marketType": "STOCK",
        "status": "OPEN", "openQuantity": 1100, "costPrice": 28000, "marketPrice": 25200,
    },
}  # fmt: skip
QUOTE = {
    "T": "q", "marketId": "STO", "boardId": "G1", "isin": "VN000000PLACEHOLDER", "symbol": "ACB",
    "bid": [{"price": 24.5, "qtty": 30250}, {"price": 24.55, "qtty": 60590}],
    "offer": [{"price": 24.6, "qtty": 10450}, {"price": 24.65, "qtty": 8450}],
    "time": {"Seconds": 1774321200, "Nanos": 5000000},
}  # fmt: skip
DEFINITION = {
    "T": "sd", "marketId": "STO", "boardId": "G1", "symbol": "ACB", "basicPrice": 24.5,
    "ceilingPrice": 26.2, "floorPrice": 22.8, "securityStatus": "NO_HALT",
    "symbolTradingSanctionStatusCode": "NRM",
}  # fmt: skip


def order(total: int) -> dict[str, Any]:
    """An order message: ``fillQuantity`` is all that the order has filled so far."""
    return {
        "T": "eo",
        "order": {
            "id": 1001, "side": "NB", "accountNo": "0000000001", "symbol": "ACB",
            "orderType": "LO", "price": 23000, "averagePrice": 23000, "quantity": 300,
            "fillQuantity": total, "leaveQuantity": 300 - total, "marketType": "STOCK",
            "orderCategory": "NORMAL",
            "orderStatus": "Filled" if total == 300 else "PartiallyFilled",
        },
    }  # fmt: skip


def read(side: Side, message: Any) -> StreamAnswer:
    text = message if isinstance(message, (str, bytes)) else json.dumps(message)
    answer = Venue(side).connector().stream_read(text)
    assert isinstance(answer, StreamAnswer)
    return answer


# -------------------------------------------------------------------------------- the words


@SIDES
def test_the_sign_in_of_a_fixed_date(side: Side) -> None:
    connector = Venue(side).connector()
    first, second = (json.loads(connector.stream_hello(NOW)[0]) for _ in range(2))
    nonce = "1774321200123456"
    signed = f"{testing.API_KEY}:1774321200:{nonce}".encode()
    assert first == {
        "action": "auth",
        "api_key": testing.API_KEY,
        "timestamp": 1774321200,
        "nonce": nonce,
        "signature": hmac.new(testing.API_SECRET.encode(), signed, hashlib.sha256).hexdigest(),
    }
    assert second["nonce"] == "1774321200123457" and second["signature"] != first["signature"]
    assert testing.API_SECRET not in json.dumps([first, second])


def test_the_addresses() -> None:
    urls = [Venue(side).connector().stream_url() for side in (Side.LIVE, Side.SANDBOX)]
    assert urls == [
        "wss://ws-openapi.dnse.com.vn/v1/stream?encoding=json",
        "wss://ws-sb-openapi.dnse.com.vn/v1/stream?encoding=json",
    ]


def test_the_channels_of_each_side() -> None:
    def channels(side: Side, *symbols: str) -> dict[str, list[str]]:
        (text,) = Venue(side).connector().stream_subscribe(symbols)
        body = json.loads(text)
        assert body["action"] == "subscribe"
        return {channel["name"]: channel["symbols"] for channel in body["channels"]}

    account: dict[str, list[str]] = {"order.STOCK.json": [], "position.STOCK.json": []}
    assert channels(Side.SANDBOX, "ACB") == account
    assert channels(Side.LIVE) == account  # without a symbol there is no market data to ask for
    assert channels(Side.LIVE, "HPG", "ACB", "ACB") == {
        **account,
        "top_price.G1.json": ["ACB", "HPG"],
        "security_definition.G1.json": ["ACB", "HPG"],
    }


def test_a_connection_never_asks_for_more_than_100_channels() -> None:
    connector = Venue(Side.LIVE).connector()
    (text,) = connector.stream_subscribe([f"S{n:02}" for n in range(49)])
    channels = json.loads(text)["channels"]
    assert sum(max(len(channel["symbols"]), 1) for channel in channels) == 100
    with pytest.raises(ConnectorConfigError, match="at most 49 symbols"):
        connector.stream_subscribe([f"S{n:02}" for n in range(50)])


@SIDES
def test_the_messages_of_the_connection(side: Side) -> None:
    assert read(side, GUIDE_WELCOME) == StreamAnswer()
    assert read(side, GUIDE_SIGNED_IN) == StreamAnswer(signed_in=True)
    assert read(side, {"action": "subscribed", "channels": []}) == StreamAnswer()
    assert read(side, GUIDE_REFUSED) == StreamAnswer(fault=StreamFault.SIGN_IN_REFUSED)
    late = {"action": "error", "code": "MAX_CONNECTIONS_EXCEEDED"}
    assert read(side, late) == StreamAnswer(fault=StreamFault.VENUE_ERROR)
    (pong,) = read(side, GUIDE_PING).reply
    assert json.loads(pong) == {"action": "pong", "timestamp": 1774321200123}


@SIDES
def test_an_order_and_a_position_only_say_that_something_changed(side: Side) -> None:
    assert read(side, order(100)) == StreamAnswer(events=(OrdersChanged(),))
    assert read(side, POSITION) == StreamAnswer(events=(AccountChanged(),))


@pytest.mark.parametrize("name", ["qtty", "quantity"])
def test_a_quote(name: str) -> None:
    sides = {
        side: [{"price": level["price"], name: level["qtty"]} for level in QUOTE[side]]  # type: ignore[attr-defined]
        for side in ("bid", "offer")
    }
    (event,) = read(Side.LIVE, {**QUOTE, **sides}).events
    assert isinstance(event, QuoteChanged)
    quote = event.quote
    assert (quote.symbol, quote.bid, quote.ask) == ("ACB", Decimal("24550"), Decimal("24600"))
    assert (quote.bid_size, quote.ask_size) == (Decimal("60590"), Decimal("10450"))
    assert quote.at == datetime(2026, 3, 24, 3, 0, 0, 5000, tzinfo=UTC)


def test_a_quote_with_an_empty_side_shows_no_price() -> None:
    assert read(Side.LIVE, {**QUOTE, "offer": []}) == StreamAnswer()


def test_a_price_band_and_a_halt() -> None:
    for status, halted in (("NO_HALT", False), ("HALT", True)):
        (event,) = read(Side.LIVE, {**DEFINITION, "securityStatus": status}).events
        assert isinstance(event, RulesChanged)
        rules = event.rules
        assert (rules.symbol, rules.halted) == ("ACB", halted)
        assert (rules.floor, rules.ceiling) == (Decimal("22800"), Decimal("26200"))


@pytest.mark.parametrize(
    "message",
    [
        "",
        "\x00",
        b"\xff\xfe",
        "[]",
        "7",
        {},
        {"T": "zz"},
        {"T": ["q"]},
        {"action": "dance"},
        {"action": ["ping"]},
        {**QUOTE, "bid": [{"price": "x", "qtty": 1}]},
        {**QUOTE, "boardId": "G4"},
        {name: value for name, value in DEFINITION.items() if name != "floorPrice"},
    ],
    ids=str,
)
def test_an_unknown_message_is_an_error(message: Any) -> None:
    with pytest.raises((ValueError, TypeError)):
        read(Side.LIVE, message)


# --------------------------------------------------------------------- through vth's core


class Line:
    """A connection to a DNSE that says what the test says."""

    def __init__(self, *messages: Any) -> None:
        self.sent: list[dict[str, Any]] = []
        self.closed = False
        self._messages: asyncio.Queue[str] = asyncio.Queue()
        for message in messages:
            self.say(message)

    def say(self, message: Any) -> None:
        self._messages.put_nowait(message if isinstance(message, str) else json.dumps(message))

    async def send(self, message: str) -> None:
        self.sent.append(json.loads(message))

    async def recv(self) -> str:
        return await self._messages.get()

    async def close(self) -> None:
        self.closed = True


class Watching:
    """An account of ``venue``, signed in and watched through the connector service."""

    def __init__(self, home: Path, venue: Venue, line: Line) -> None:
        self.venue, self.line = venue, line
        self.updates: list[WatchUpdate] = []
        self.addresses: list[str] = []
        self.target = f"{venue.cls.id}:main"
        self.service = ConnectorService(
            home,
            store=MemoryStore(),
            clock=venue.mock.clock,
            connectors={venue.cls.id: venue.cls},
            demo_transport=venue.transport,
            order_proof=lambda _connector_id, _cls: None,
        )

    async def __aenter__(self) -> Watching:
        await self.service.__aenter__()
        self.service.add_account(self.target, environment=self.venue.environment.value)
        answer = await self.service.auth(self.target, dict(FIELDS))
        assert answer["step"] is None
        self.venue.requests.clear()
        ref = AccountRef.parse(self.target)
        self.task = asyncio.create_task(
            stream.watch(
                self.service, ref, self.updates.append, ("ACB",),
                open_socket=self._open, sleep=self._sleep,
            )
        )  # fmt: skip
        return self

    async def _open(self, url: str) -> Line:
        self.addresses.append(url)
        return self.line

    async def _sleep(self, seconds: float) -> None:
        """The second in which the core gathers events is short; every other wait has no end."""
        await asyncio.sleep(0.01 if seconds <= 1.0 else 3600)

    async def until(self, done: Any) -> None:
        async def wait() -> None:
            while not done():
                if self.task.done():
                    self.task.result()
                await asyncio.sleep(0.005)

        await asyncio.wait_for(wait(), 10)

    async def __aexit__(self, *_exc: object) -> None:
        await self.service.aclose()
        await asyncio.wait_for(self.task, 10)

    def reads(self) -> int:
        """How often the order book was read."""
        return sum(r.url.path.endswith("/orders") for r in self.venue.requests)

    def fills(self) -> list[dict[str, Any]]:
        return [fill for update in self.updates for fill in update.fills or []]


def test_three_order_messages_cause_reads_and_book_no_fill(tmp_path: Path) -> None:
    """The totals 100, 200, 300 are one order that grew; DNSE lists no execution of it."""

    async def work() -> None:
        async with Watching(tmp_path, venue, Line(GUIDE_WELCOME, GUIDE_SIGNED_IN)) as watching:
            await watching.until(lambda: any(u.orders is not None for u in watching.updates))
            for total in (100, 200, 300):
                before = watching.reads()
                watching.line.say(order(total))
                await watching.until(lambda before=before: watching.reads() > before)
            seen = len(watching.updates)
            await asyncio.sleep(0.05)
            assert seen <= len(watching.updates)
            assert watching.fills() == []
            page = await watching.service.fills(watching.target, None)
            assert page["fills"] == []
            assert {r.method for r in venue.requests} == {"GET"}

    venue = Venue(Side.LIVE)
    venue.order(filled=False, quantity=300)
    asyncio.run(work())


def test_a_connection_from_the_sign_in_to_a_quote(tmp_path: Path) -> None:
    async def work() -> None:
        line = Line(GUIDE_WELCOME, GUIDE_SIGNED_IN)
        async with Watching(tmp_path, venue, line) as watching:
            await watching.until(lambda: any(u.account for u in watching.updates))
            for message in (GUIDE_PING, {"T": "zz"}, QUOTE, DEFINITION):
                line.say(message)
            await watching.until(lambda: any(u.rules for u in watching.updates))
            reads = len(venue.requests)
            line.say(POSITION)
            await watching.until(lambda: len(venue.requests) > reads)
        assert watching.addresses == ["wss://ws-openapi.dnse.com.vn/v1/stream?encoding=json"]
        assert [m["action"] for m in line.sent] == ["auth", "subscribe", "pong"]
        assert [u.quote.bid for u in watching.updates if u.quote] == [Decimal("24550")]
        assert watching.updates[-1].skipped == 1  # the message nobody knows
        assert line.closed

    venue = Venue(Side.LIVE)
    asyncio.run(work())


def test_a_refused_sign_in_waits_for_the_person(tmp_path: Path) -> None:
    async def work() -> None:
        async with Watching(tmp_path, venue, Line(GUIDE_WELCOME, GUIDE_REFUSED)) as watching:
            await watching.until(
                lambda: any(u.state is WatchState.SIGNED_OUT for u in watching.updates)
            )
            await asyncio.sleep(0.05)
            assert len(watching.addresses) == 1  # it does not try again by itself
            assert [m["action"] for m in watching.line.sent] == ["auth"]
        assert WatchState.LIVE not in {u.state for u in watching.updates}

    venue = Venue(Side.LIVE)
    asyncio.run(work())
