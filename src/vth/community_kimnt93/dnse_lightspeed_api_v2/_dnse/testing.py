# ruff: noqa: S101, S105  # a pytest module shipped inside the package: asserts and placeholders
# a test module shipped inside the package: asserts and placeholders
"""A stateful DNSE OpenAPI stand-in over ``httpx.MockTransport``, and the contract case.

``DnseMock`` answers from ``fixtures/`` (documented response shapes with placeholder values),
verifies every request's ``X-API-Key``, ``X-Aux-Date`` and ``X-Signature`` exactly as the pinned
vendor SDK builds them, requires ``trading-token`` on order writes and keeps just enough order and
execution state to behave like the venue. It never opens a socket.

The recorded 200/400/500 shapes come from the pinned ``dnse-openapi-2026-09-15.yaml`` examples;
identities, account numbers and the trading token were replaced with obvious placeholders. The files
``fixtures/seen_*.json`` have the shapes in which DNSE's sandbox answers, with made-up values
(NOTES.md, "What the sandbox answers"); ``DnseMock(as_seen=True)`` answers in them.
"""

from __future__ import annotations

import asyncio
import hmac
import json
import random
import re
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import format_datetime, parsedate_to_datetime
from functools import lru_cache
from pathlib import Path
from typing import Any, ClassVar, cast
from urllib.parse import parse_qsl

import httpx
import pytest

from vector_trading.connectors.base import Connector  # type: ignore[import-untyped, unused-ignore]
from vector_trading.connectors.contract import (  # type: ignore[import-untyped, unused-ignore]
    ConnectorContract,
    ContractTransport,
)
from vector_trading.connectors.models import (  # type: ignore[import-untyped, unused-ignore]
    ConnectorConfig,
    Environment,
    Instrument,
    OrderRequest,
    OrderStatus,
    OrderType,
    Side,
    TimeInForce,
)

from . import base as _connector
from . import settled
from .base import API_VERSION, CHALLENGE_TTL, DnseBase
from .base import DnseBase as DnseSandbox  # the package's own suite names its class
from .wire import SANDBOX_HOST, sign

__all__ = [
    "ACCOUNT_NO",
    "API_KEY",
    "API_SECRET",
    "CASH_FIELDS",
    "MARKER",
    "OTP_CODE",
    "TOKEN",
    "BrokenLine",
    "BalancesLine",
    "CashCase",
    "ContractCase",
    "DnseMock",
    "LateFills",
    "MockClock",
    "NoAnswerCase",
    "Recorded",
    "WantedPage",
    "an_order_without_market_data",
    "fixture",
    "nothing_is_passed",
    "the_account_command_names_a_missing_field",
    "the_sandbox_answers_in_its_real_shape",
    "the_sandbox_through_the_service",
    "the_three_orders",
    "through_the_service_without_an_answer",
]

FIXTURES = Path(__file__).parent / "fixtures"
MARKER = ConnectorContract.secret_marker
API_KEY = f"key-{MARKER}"
API_SECRET = f"secret-{MARKER}"
ACCOUNT_NO = "0000000001"
TOKEN = "TOKEN-PLACEHOLDER-NOT-A-SECRET"
OTP_CODE = "123456"

_SIGNATURE = re.compile(
    r'^Signature keyId="(?P<key>[^"]+)",algorithm="(?P<algorithm>[^"]+)"'
    r',headers="(?P<headers>[^"]+)",signature="(?P<signature>[^"]+)"'
    r',nonce="(?P<nonce>[^"]+)"$'
)

#: Every word the mock may put in ``orderStatus`` and what the connector must make of it.
#: ``PendingReplace``/``PendingCancel`` stay UNKNOWN: the order may still trade.
VENUE_STATUSES: dict[str, OrderStatus] = {
    "Pending": OrderStatus.PENDING,
    "PendingNew": OrderStatus.PENDING,
    "New": OrderStatus.NEW,
    "PartiallyFilled": OrderStatus.PARTIALLY_FILLED,
    "Filled": OrderStatus.FILLED,
    "Canceled": OrderStatus.CANCELED,
    "Cancelled": OrderStatus.CANCELED,
    "Rejected": OrderStatus.REJECTED,
    "Expired": OrderStatus.EXPIRED,
    "DoneForDay": OrderStatus.EXPIRED,
    "PendingReplace": OrderStatus.UNKNOWN,
    "PendingCancel": OrderStatus.UNKNOWN,
    "A_WORD_DNSE_NEVER_SENDS": OrderStatus.UNKNOWN,
}


def fixture(name: str) -> dict[str, Any]:
    """Load ``fixtures/<name>.json`` (a sanitized request/response pair)."""
    return cast("dict[str, Any]", json.loads(_text(name)))


@lru_cache
def _text(name: str) -> str:
    return (FIXTURES / f"{name}.json").read_text("utf-8")


def _iso(moment: datetime) -> str:
    return moment.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _in_utc(value: Any) -> datetime | None:
    """The time in UTC; ``None`` for what is no time, or one that UTC has no date for."""
    at = _moment(value)
    try:
        return None if at is None else at.astimezone(UTC)
    except OverflowError:
        return None


def _seen_time(value: Any, decimals: int) -> Any:
    """A time as the sandbox writes it, with 3 or 9 decimals; what is no time stays as it is."""
    at = _in_utc(value)
    if at is None:
        return value
    fraction = f"{at.microsecond:06d}000"[:decimals]
    return f"{at:%Y-%m-%dT%H:%M:%S}.{fraction}Z"


def _seen_fields(row: dict[str, Any], like: dict[str, Any], decimals: int) -> dict[str, Any]:
    """The fields of the recorded order ``like``, with the values of ``row``."""
    shown = {name: row[name] for name in like if name in row}
    for name in ("createdDate", "modifiedDate"):
        if name in shown:
            shown[name] = _seen_time(shown[name], decimals)
    return shown


def _seen_order(row: dict[str, Any]) -> dict[str, Any]:
    """A row of the sandbox's order list, which is its order detail too: 16 fields, without the price
    and the fee of a fill. ``transDate`` is the UTC day on which DNSE took the order."""
    shown = _seen_fields(row, fixture("seen_order_detail")["response"]["body"], 3)
    created = _in_utc(row.get("createdDate"))
    if created is not None:
        shown["transDate"] = f"{created:%Y-%m-%d}T00:00:00.000Z"
    return shown


def _seen_holding(like: dict[str, Any], order: dict[str, Any]) -> dict[str, Any]:
    """The holding that the fill of ``order`` made, at the price of the fill."""
    price, shares = order["averagePrice"] or order["price"], order["fillQuantity"]
    return {
        **like,
        "id": order["id"],
        "symbol": order["symbol"],
        **dict.fromkeys(("accumulateQuantity", "tradeQuantity", "openQuantity"), shares),
        **dict.fromkeys(("costPrice", "averageCostPrice", "marketPrice", "breakEvenPrice"), price),
        "unrealizedProfit": 0,
    }


def _signature_fields(header: str | None) -> dict[str, str] | None:
    """Split an ``X-Signature`` header into the fields the vendor SDK writes."""
    match = _SIGNATURE.fullmatch(header or "")
    return None if match is None else match.groupdict()


@dataclass(frozen=True)
class Recorded:
    """One request the mock saw; secrets are the fixed test placeholders."""

    method: str
    path: str
    query: str
    body: str
    key: str | None
    date: str | None
    signature: str | None
    version: str | None
    trading_token: str | None

    @property
    def params(self) -> dict[str, str]:
        return dict(parse_qsl(self.query, keep_blank_values=True))

    @property
    def payload(self) -> dict[str, Any]:
        if not self.body:
            return {}
        parsed = json.loads(self.body)
        return cast("dict[str, Any]", parsed) if isinstance(parsed, dict) else {}

    @property
    def header_fields(self) -> dict[str, str]:
        return _signature_fields(self.signature) or {}


class MockClock:
    """The connector's clock; ``expire_challenge`` moves it, nothing else does."""

    def __init__(self) -> None:
        self._now = datetime(2026, 3, 24, 3, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self._now

    def advance(self, delta: timedelta) -> None:
        self._now += delta


class DnseMock:
    """The DNSE sandbox venue behind ``httpx.MockTransport(mock.handler)``.

    It has two forms. ``as_seen=False`` answers like the pinned document: a fill has a price and a fee.
    ``as_seen=True`` answers like DNSE's sandbox, in the fields of ``fixtures/seen_*.json``: no
    executions and no market data (404), an order without the price and the fee of its fill, the holdings
    its own fills made, listed under ``deals``. The orders of every day are listed in both. The answer to
    a cancel, the list of accounts and the buying power are the document's in both.

    ``_orders`` holds the whole rows in either form; the form decides what an answer shows of them.
    """

    def __init__(
        self,
        clock: MockClock | None = None,
        *,
        registered_otp: tuple[str, ...] = ("email_otp",),
        as_seen: bool = False,
    ) -> None:
        self.as_seen = as_seen
        self.clock = clock or MockClock()
        self.writes = 0
        self.hosts: list[str] = []
        self.headers: list[dict[str, str]] = []
        self.requests: list[Recorded] = []
        self.venue_statuses: dict[str, OrderStatus] = dict(VENUE_STATUSES)
        self.emails_sent = 0
        self.tokens_minted = 0
        self._registered_otp = frozenset(registered_otp)
        self._injected: str | None = None
        self._next_code_error: tuple[int, str, str] | None = None
        self._limited: tuple[str, str] | None = None
        self._orders: dict[str, dict[str, Any]] = {}
        self._executions: dict[str, list[dict[str, Any]]] = {}
        self._next_order = 1001
        self._sequence = 0
        self._connector: DnseBase | None = None
        #: What the order list says about its length, on every page; ``None``: what its form says.
        self.counts: tuple[str, ...] | None = None
        #: Shares of an order that its executions and its detail do not show yet, by its number.
        self.late: dict[str, int] = {}
        #: What the order list and the order detail say of an order in place of its row, by number.
        self.in_list: dict[str, dict[str, Any]] = {}
        self.in_detail: dict[str, dict[str, Any]] = {}
        #: How far the clock of DNSE's answers is ahead of this one; ``None``: they have no ``Date``.
        self.ahead: timedelta | None = timedelta(0)
        #: What happens at DNSE right after its next answer with the order list; once.
        self.meanwhile: Callable[[], None] | None = None

    # ------------------------------------------------------------------ ContractTransport surface

    def inject(self, kind: str) -> None:
        """Fail the next matching operation: rate_limited, unavailable, rejected or halted."""
        if kind not in {"rate_limited", "unavailable", "rejected", "halted"}:
            raise ValueError(f"unknown failure kind '{kind}'.")
        self._injected = kind

    def reject_next_order_with_code(
        self, code: str, *, status: int = 400, message: str = "boom"
    ) -> None:
        """Answer the next order POST with a chosen ``code`` (token-scrubbing regression)."""
        self._next_code_error = (status, code, message)

    def limit_next(self, method: str, kind: str) -> None:
        """Refuse the next ``method`` request for a limit of DNSE: ``rate_limited`` (HTTP 429) or
        ``quota_used_up`` (HTTP 403, ``OA-401``). Nothing else about it is looked at or kept."""
        if kind not in {"rate_limited", "quota_used_up"}:
            raise ValueError(f"unknown limit '{kind}'.")
        self._limited = (method, kind)

    def expire_challenge(self) -> None:
        """Move the shared clock past the window of the pending OTP challenge."""
        self.clock.advance(CHALLENGE_TTL + timedelta(seconds=1))

    def force_venue_status(self, client_order_id: str, raw: str) -> None:
        """Set the venue's own status word of the order submitted as ``client_order_id``."""
        order = self._orders.get(self._venue_id(client_order_id))
        if order is None:
            raise KeyError(client_order_id)
        order["orderStatus"] = raw
        order["modifiedDate"] = self._stamp()

    def fill_one(self, client_order_ids: Sequence[str]) -> str:
        """Fill exactly one open order among ``client_order_ids``; return its client order id."""
        for client_order_id in client_order_ids:
            venue_order_id = self._venue_id(client_order_id)
            order = self._orders.get(venue_order_id)
            if order is None or str(order["orderStatus"]) in {
                "Filled",
                "Canceled",
                "Cancelled",
                "Rejected",
                "Expired",
                "DoneForDay",
            }:
                continue
            self.fill(venue_order_id)
            return client_order_id
        raise KeyError(next(iter(client_order_ids), "no open order"))

    # ------------------------------------------------------------------ test hooks

    def attach(self, connector: DnseBase) -> None:
        """Let ``force_venue_status`` resolve client ids to venue ids."""
        self._connector = connector

    def fill(self, venue_order_id: str) -> None:
        """Fill one order completely and append its execution report."""
        order = self._orders[str(venue_order_id)]
        quantity = int(order["quantity"])
        price = int(order["price"])
        self._sequence += 1
        at = self._stamp(self._sequence)
        order.update(
            orderStatus="Filled",
            fillQuantity=quantity,
            averagePrice=price,
            leaveQuantity=0,
            canceledQuantity=0,
            modifiedDate=at,
        )
        report = dict(fixture("execution")["response"]["body"]["reports"][0])
        report.update(
            lastQuantity=quantity,
            fillQuantity=quantity,
            lastPrice=price,
            averagePrice=price,
            createdDate=at,
            modifiedDate=at,
        )
        self._executions.setdefault(str(venue_order_id), []).append(report)

    def past_order(self, at: datetime, *parts: int, **fields: Any) -> str:
        """An order whose last change was at ``at``, which may be days ago; its number.

        It is BUY ACB at 25,000 and filled in ``parts``, a second apart and the last one at ``at``.
        ``fields`` replace those of its row: a cancelled one names its ``quantity`` and its state.
        """
        number, done = self._next_order, sum(parts)
        self._next_order += 1
        reports = self._executions[str(number)] = []
        for index, part in enumerate(parts, 1):
            stamp = _iso(at - timedelta(seconds=len(parts) - index))
            report = dict(fixture("execution")["response"]["body"]["reports"][0])
            report.update(
                lastQuantity=part, fillQuantity=sum(parts[:index]), lastPrice=25000,
                averagePrice=25000, createdDate=stamp, modifiedDate=stamp,
            )  # fmt: skip
            reports.append(report)
        row = dict(fixture("order")["detail"])
        row.update(
            id=number, side="NB", symbol="ACB", price=25000, quantity=done, fillQuantity=done,
            averagePrice=25000 if done else 0, orderStatus="Filled", leaveQuantity=0,
            transDate=at.date().isoformat(), createdDate=_iso(at - timedelta(minutes=1)),
            modifiedDate=_iso(at),
        )  # fmt: skip
        self._orders[str(number)] = {**row, **fields}
        return str(number)

    def order(self, venue_order_id: str) -> dict[str, Any]:
        """The current venue row of one order (a copy)."""
        return dict(self._orders[str(venue_order_id)])

    # ------------------------------------------------------------------ routing

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        query = request.url.query.decode()
        body = request.content.decode("utf-8") if request.content else ""
        self.hosts.append(request.url.host)
        self.headers.append({name.lower(): value for name, value in request.headers.items()})
        self.requests.append(
            Recorded(
                method=request.method,
                path=path,
                query=query,
                body=body,
                key=request.headers.get("x-api-key"),
                date=request.headers.get("x-aux-date"),
                signature=request.headers.get("x-signature"),
                version=request.headers.get("version"),
                trading_token=request.headers.get("trading-token"),
            )
        )
        denial = self._authorize(request)
        if denial is not None:
            return denial
        if self._limited is not None and self._limited[0] == request.method:
            (_, limit), self._limited = self._limited, None
            return self._error(limit)
        if self._injected in {"rate_limited", "unavailable"}:
            kind, self._injected = self._injected, None
            return self._error(kind)

        if self.as_seen and (path.startswith(("/market/", "/price/")) or "/executions/" in path):
            return self._seen("not_found")
        if request.method == "GET":
            if path == "/accounts":
                return self._reply(200, fixture("accounts")["response"]["body"])
            if path == "/market/instruments":
                return self._instruments_reply(dict(parse_qsl(query, keep_blank_values=True)))
            parts = [part for part in path.split("/") if part]
            if len(parts) == 3 and parts[0] == "accounts":
                section = parts[2]
                if section == "balances":
                    return self._recorded("balances")
                if section == "positions":
                    return self._positions_reply()
                if section == "loan-packages":
                    return self._recorded("loan_packages")
                if section == "ppse":
                    return self._ppse_reply(dict(parse_qsl(query, keep_blank_values=True)))
                if section == "orders":
                    return self._order_book_reply(dict(parse_qsl(query, keep_blank_values=True)))
            if len(parts) == 4 and parts[0] == "accounts":
                if parts[2] == "orders":
                    return self._order_detail_reply(parts[3])
                if parts[2] == "executions":
                    return self._executions_reply(parts[3])
            if len(parts) == 3 and parts[0] == "price" and parts[2] == "secdef":
                return self._secdef_reply(parts[1])
            if len(parts) == 4 and parts[0] == "price" and parts[2:] == ["quotes", "latest"]:
                return self._quotes_latest_reply(parts[1])

        if request.method == "POST":
            if path == "/registration/send-email-otp":
                self.emails_sent += 1
                return self._reply(200)
            if path == "/registration/trading-token":
                return self._token_reply(cast("dict[str, Any]", json.loads(body)) if body else {})
            parts = [part for part in path.split("/") if part]
            if len(parts) == 3 and parts[0] == "accounts" and parts[2] == "orders":
                payload = cast("dict[str, Any]", json.loads(body)) if body else {}
                return self._create_order(payload)

        if request.method == "DELETE":
            parts = [part for part in path.split("/") if part]
            if len(parts) == 4 and parts[0] == "accounts" and parts[2] == "orders":
                return self._cancel_order(parts[3])

        return self._error("not_found")

    def _authorize(self, request: httpx.Request) -> httpx.Response | None:
        if request.headers.get("x-api-key") != API_KEY:
            return self._error("unauthorized")
        if request.headers.get("version") != API_VERSION:
            return self._error("unauthorized")
        date = request.headers.get("x-aux-date")
        fields = _signature_fields(request.headers.get("x-signature"))
        if date is None or fields is None:
            return self._error("unauthorized")
        try:
            sent = parsedate_to_datetime(date)
        except (TypeError, ValueError):
            return self._error("unauthorized")
        if sent.tzinfo is None or abs((sent - self.clock()).total_seconds()) > 300:
            return self._error("unauthorized")
        if (
            fields["key"] != API_KEY
            or fields["algorithm"] != "hmac-sha256"
            or fields["headers"] != "(request-target) x-aux-date"
        ):
            return self._error("unauthorized")
        expected = sign(API_SECRET, request.method, request.url.path, date, fields["nonce"])
        if not hmac.compare_digest(fields["signature"], expected):
            return self._error("unauthorized")
        trading = (request.method == "POST" and request.url.path.endswith("/orders")) or (
            request.method == "DELETE" and "/orders/" in request.url.path
        )
        if trading and request.headers.get("trading-token") != TOKEN:
            return self._error("unauthorized")
        return None

    # ------------------------------------------------------------------ replies

    def _reply(
        self,
        status: int,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        merged = dict(headers or {})
        if self.ahead is not None:
            merged = {"Date": format_datetime(self.clock() + self.ahead, usegmt=True), **merged}
        if body is None:
            return httpx.Response(status, headers=merged)
        return httpx.Response(status, json=body, headers=merged)

    def _error(self, name: str) -> httpx.Response:
        entry = fixture("errors")[name]
        return self._reply(
            int(entry["status"]), entry["body"], cast("dict[str, str]", entry.get("headers"))
        )

    def _seen(self, name: str) -> httpx.Response:
        """One recorded answer of the sandbox."""
        recorded = fixture(f"seen_{name}")["response"]
        return self._reply(recorded["status"], recorded["body"])

    def _recorded(self, name: str) -> httpx.Response:
        """The recorded answer ``name`` in the form of this stand-in."""
        if self.as_seen:
            return self._seen(name)
        return self._reply(200, fixture(name)["response"]["body"])

    def shown(self, row: dict[str, Any]) -> dict[str, Any]:
        """``row`` as the order list and the order detail show it."""
        return _seen_order(row) if self.as_seen else row

    def order_event(self, venue_order_id: str) -> dict[str, Any]:
        """The message of the sandbox's event stream about one order: it has a price and a fee."""
        row, message = self.order(venue_order_id), fixture("seen_order_event")["message"]
        rate = message["order"]["feeRate"]
        return {**message, "order": _seen_fields({**row, "feeRate": rate}, message["order"], 9)}

    def _stamp(self, offset_us: int = 0) -> str:
        return _iso(self.clock() + timedelta(microseconds=offset_us))

    def _venue_id(self, client_order_id: str) -> str:
        if self._connector is not None:
            mapping = getattr(self._connector, "_venue_ids", {})
            if client_order_id in mapping:
                return cast("str", mapping[client_order_id])
        raise KeyError(client_order_id)

    # ------------------------------------------------------------------ market data

    def _instruments_reply(self, params: dict[str, str]) -> httpx.Response:
        rows = list(fixture("instruments")["response"]["body"]["data"])
        symbols = params.get("symbol")
        if symbols:
            wanted = {item for item in symbols.split(",") if item}
            rows = [row for row in rows if row["symbol"] in wanted]
        for name, key in (("marketId", "marketId"), ("securityGroupId", "securityGroupId")):
            if params.get(name):
                rows = [row for row in rows if row.get(key) == params[name]]
        limit = int(params.get("limit", "500"))
        page = int(params.get("page", "1"))
        start = max(page - 1, 0) * limit
        return self._reply(
            200,
            {
                "data": rows[start : start + limit],
                "total": len(rows),
                "page": page,
                "pageSize": limit,
            },
        )

    def _secdef_reply(self, symbol: str) -> httpx.Response:
        recorded = fixture("secdef")
        if symbol in recorded["symbols"]:
            rows = [dict(recorded["symbols"][symbol])]
        elif symbol == "ACB":
            rows = [dict(row) for row in recorded["response"]["body"]]
        else:
            rows = []
        if rows and self._injected == "halted":
            self._injected = None
            rows[0]["securityStatus"] = "HALT"
        return self._reply(200, rows)

    def _quotes_latest_reply(self, symbol: str) -> httpx.Response:
        body = fixture("quotes_latest")["response"]["body"]
        rows = body.get("quotes")
        if not isinstance(rows, list) or not rows or rows[0].get("symbol") != symbol:
            return self._error("not_found")
        return self._reply(200, body)

    # ------------------------------------------------------------------ account

    def _positions_reply(self) -> httpx.Response:
        if self.as_seen:
            body = fixture("seen_holdings")["response"]["body"]
            deals = [
                _seen_holding(body["deals"][0], order)
                for order in self._orders.values()
                if order["fillQuantity"]
            ]
            return self._reply(200, {**body, "deals": deals, "total": len(deals)})
        body = dict(fixture("positions")["response"]["body"])
        body["positions"] = [
            row for row in body["positions"] if row.get("marketType") in (None, "STOCK")
        ]
        return self._reply(200, body)

    def _ppse_reply(self, params: dict[str, str]) -> httpx.Response:
        if not {"symbol", "price", "loanPackageId"} <= set(params):
            return self._error("rejected")
        body = dict(fixture("ppse")["response"]["body"])
        body["price"] = int(params["price"])
        return self._reply(200, body)

    # ------------------------------------------------------------------ auth

    def _token_reply(self, payload: dict[str, Any]) -> httpx.Response:
        if payload.get("otpType") not in self._registered_otp:
            return self._error("otp_not_registered")
        if payload.get("passcode") != OTP_CODE:
            return self._seen("wrong_code") if self.as_seen else self._error("bad_passcode")
        self.tokens_minted += 1
        return self._reply(200, {"tradingToken": TOKEN})

    # ------------------------------------------------------------------ orders

    def _created_body(self, order: dict[str, Any]) -> dict[str, Any]:
        if self.as_seen:
            answer = fixture("seen_order_answer")["response"]["body"]
            return {**_seen_fields(order, answer, 9), "id": str(order["id"])}
        body = dict(fixture("order")["response"]["body"])
        body.update(
            id=str(order["id"]),
            symbol=order["symbol"],
            side=order["side"],
            price=order["price"],
            quantity=order["quantity"],
            loanPackageId=order["loanPackageId"],
            orderStatus=order["orderStatus"],
            transDate=order["transDate"],
            createdDate=order["createdDate"],
            modifiedDate=order["modifiedDate"],
        )
        return body

    def _create_order(self, payload: dict[str, Any]) -> httpx.Response:
        if self._next_code_error is not None:
            status, code, message = self._next_code_error
            self._next_code_error = None
            return self._reply(status, {"status": status, "code": code, "message": message})
        if self._injected == "rejected":
            self._injected = None
            return self._error("rejected")
        try:
            quantity = int(payload["quantity"])
            price = int(payload["price"])
            loan_package = int(payload["loanPackageId"])
        except (KeyError, TypeError, ValueError):
            return self._error("rejected")
        if (
            not isinstance(payload.get("symbol"), str)
            or payload.get("side") not in {"NB", "NS"}
            or payload.get("orderType") != "LO"
            or quantity <= 0
            or quantity % 100 != 0
            or price <= 0
            or loan_package <= 0
        ):
            return self._error("rejected")
        at = self._stamp()
        row = dict(fixture("order")["detail"])
        row.update(
            id=self._next_order,
            side=payload["side"],
            symbol=payload["symbol"],
            price=price,
            quantity=quantity,
            loanPackageId=loan_package,
            orderStatus="Pending" if self.as_seen else "PendingNew",
            priceSecure=price,
            leaveQuantity=quantity,
            fillQuantity=0,
            canceledQuantity=0,
            transDate=self.clock().date().isoformat(),
            createdDate=at,
            modifiedDate=at,
        )
        self._next_order += 1
        self._orders[str(row["id"])] = row
        self.writes += 1
        return self._reply(200, self._created_body(row))

    def _order_book_reply(self, params: dict[str, str]) -> httpx.Response:
        size, page = int(params.get("pageSize", "100")), int(params.get("pageIndex", "0"))
        rows = [
            {**row, **self.in_list.get(number, {})}
            for number, row in self._orders.items()
            if row.get("marketType") == "STOCK" and row.get("orderCategory") == "NORMAL"
        ]
        rows.sort(key=lambda row: int(row["id"]))
        counts = {"totalPages": max(1, -(-len(rows) // size)), "totalRecords": len(rows)}
        said = self.counts
        if said is None:
            said = () if self.as_seen else ("totalPages", "totalRecords")
        answer = self._reply(
            200,
            {
                "orders": [self.shown(row) for row in rows[page * size : (page + 1) * size]],
                **({} if self.as_seen else {"pageIndex": page, "pageSize": size}),
                **{name: counts[name] for name in said},
            },
        )
        happens, self.meanwhile = self.meanwhile, None
        if happens is not None:
            happens()
        return answer

    def _order_detail_reply(self, order_id: str) -> httpx.Response:
        row = self._orders.get(order_id)
        if row is None:
            return self._error("not_found")
        late = self.late.get(order_id, 0)
        if late:  # it is behind the list: fewer shares, and not yet cancelled or expired
            status = "Filled" if row["orderStatus"] == "Filled" else "PartiallyFilled"
            row = {**row, "fillQuantity": row["fillQuantity"] - late, "orderStatus": status}
        return self._reply(200, self.shown({**row, **self.in_detail.get(order_id, {})}))

    def _cancel_order(self, order_id: str) -> httpx.Response:
        row = self._orders.get(order_id)
        if row is None:
            return self._error("not_found")
        row.update(
            orderStatus="Canceled",
            canceledQuantity=row["quantity"],
            leaveQuantity=0,
            modifiedDate=self._stamp(),
        )
        self.writes += 1
        return self._reply(200, row)

    def _executions_reply(self, order_id: str) -> httpx.Response:
        row = self._orders.get(order_id)
        if row is None:
            return self._error("not_found")
        late = self.late.get(order_id, 0)
        body = dict(fixture("execution")["response"]["body"])
        body.update(
            id=int(row["id"]),
            symbol=row["symbol"],
            side=row["side"],
            price=row["price"],
            quantity=row["quantity"],
            createdDate=row["createdDate"],
            reports=[
                report
                for report in self._executions.get(order_id, [])
                if not late or report["fillQuantity"] <= row["fillQuantity"] - late
            ],
        )
        return self._reply(200, body)


# ------------------------------------------------------------------ fills that come later than an order

_FINAL_WORDS = ("Filled", "Canceled", "Cancelled", "Rejected", "Expired", "DoneForDay")
_TWO_MINUTES = timedelta(minutes=2)


def the_three_orders(mock: DnseMock) -> tuple[str, str, str]:
    """The orders of the examples, at 10:00:00 of the clock: 1001 (100 shares) filled at 10:00:05, 1002
    (200) at 10:01:10, whose fills add up to 0 yet, and 1003 (100) at 10:01:30."""
    start, numbers = mock.clock(), []
    for sent, filled, shares in ((0, 5, 100), (60, 70, 200), (80, 90, 100)):
        created = _iso(start + timedelta(seconds=sent))
        at = start + timedelta(seconds=filled)
        numbers.append(mock.past_order(at, shares, createdDate=created))
    mock.late = {numbers[1]: 200}
    return numbers[0], numbers[1], numbers[2]


@dataclass(frozen=True)
class WantedPage:
    """What one read of the fills must give; orders are DNSE's numbers and fills their ids."""

    fills: list[str]
    cursor: str | None
    #: The orders that the page names, and those of them that it does not wait for.
    named: list[str]
    passed: list[str]
    clock: str
    #: Every fill that DNSE has by now, also one that no answer shows yet: its key and its order. None
    #: when the page has a fill with a time in the future, which later fills are always before.
    there: list[tuple[tuple[str, str], str]]


class LateFills:
    """Drawn orders at ``mock`` whose fills come later than their state or earlier than the order list
    says, for the rules DNO-R14 to DNO-R19. ``listed`` says whether DNSE lists the executions.

    ``wanted`` says a second time, apart from the connector's code, what a read must give.
    """

    def __init__(self, mock: DnseMock, rng: random.Random, *, listed: bool) -> None:
        self.mock, self.rng, self.listed = mock, rng, listed
        #: What an answer gets wrong about an order, and until when: a field of the stand-in.
        self._wrong: list[tuple[datetime, dict[str, Any], str, Any]] = []
        self._rows: list[dict[str, Any]] = []

    def _pick(self, *values: Any) -> Any:
        return values[int(self.rng.random() * len(values))]

    def begin(self, ahead: Any = "drawn") -> None:
        """An empty book, and another difference of the two clocks."""
        mock = self.mock
        for kept in (
            mock._orders,
            mock._executions,
            mock.late,
            mock.in_list,
            mock.in_detail,
        ):
            kept.clear()
        self._wrong.clear()
        mock.meanwhile = None
        if ahead == "drawn":
            ahead = self._pick(0, 0, 0, 240, -240, 299, 400, None)
        mock.ahead = None if ahead is None else timedelta(seconds=ahead)
        mock.clock.advance(timedelta(days=1, seconds=self._pick(0, 0, 0.4)))

    @property
    def _dnse(self) -> datetime:
        """The time at DNSE, whether its answers have one or not."""
        return self.mock.clock() + (self.mock.ahead or timedelta(0))

    def order(self) -> str:
        """An order that changed at most 10 minutes ago, or in the future; some of its answers are
        late by up to 15 minutes."""
        mock, pick = self.mock, self._pick
        parts = [100 * pick(1, 2, 3) for _ in range(pick(1, 1, 2, 3))]
        state = pick(
            *["Filled"] * 5,
            *_FINAL_WORDS[1:],
            "New",
            "PartiallyFilled",
            "PendingCancel",
        )
        rest = 0 if state == "Filled" else 100 * pick(0, 1, 2)
        at = self._dnse - timedelta(seconds=pick(0, 0, 1, 30, 60, 118, 119, 120, 121, 300, 600))
        if self.rng.random() < 0.05:
            at = self._dnse + timedelta(seconds=pick(1, 1, 3600))
        created = at - timedelta(seconds=len(parts) - 1 + pick(0, 5, 45, 200))
        number = mock.past_order(
            at,
            *parts,
            orderStatus=state,
            quantity=sum(parts) + rest,
            createdDate=_iso(created),
        )
        drawn, row = self.rng.random(), mock._orders[number]
        first = parts[0]
        behind = {"orderStatus": "PartiallyFilled", "fillQuantity": first, "modifiedDate": row["createdDate"]}  # fmt: skip
        if drawn < 0.35:
            self._late(mock.late, number, pick(100, sum(parts)))
        elif drawn < 0.42 and state == "Filled":
            self._late(mock.in_list, number, {"fillQuantity": pick(0, first)})
        elif drawn < 0.49:  # the list says that it is open: with a part of its fills, or with all
            self._late(
                mock.in_list,
                number,
                pick(behind, {**behind, "fillQuantity": sum(parts)}),
            )
        elif drawn < 0.54 and state != "Filled":
            self._late(mock.in_detail, number, {"fillQuantity": sum(parts) - pick(50, 100)})
        elif drawn < 0.58:
            self._late(
                mock.in_list,
                number,
                {pick("createdDate", "modifiedDate"): pick(None, "x")},
            )
            if self.rng.random() < 0.5:
                self._late(mock.late, number, sum(parts))
        return number

    def _late(self, wrong: dict[str, Any], number: str, what: Any) -> None:
        until = self.mock.clock() + timedelta(seconds=self._pick(1, 30, 60, 119, 120, 300, 900))
        self._wrong.append((until, wrong, number, what))
        self.pass_(0)

    def pass_(self, seconds: float) -> None:
        """Time goes by: what is late comes."""
        self.mock.clock.advance(timedelta(seconds=seconds))
        for until, wrong, number, what in self._wrong:
            wrong.pop(number, None)
            if self.mock.clock() < until:
                wrong[number] = what

    def between(self) -> None:
        """After the next answer with the list, two open orders get 100 shares and may finish: first one
        of which the list has no fill, then one that filled in part."""
        mock, now = self.mock, self._dnse
        numbers = [
            mock.past_order(now - timedelta(seconds=5), *parts, orderStatus="New", quantity=300)
            for parts in ((), (100,))
        ]

        def happens() -> None:
            for number in numbers:
                mock.clock.advance(timedelta(seconds=self._pick(0, 0.3, 1, 3)))
                row, stamp = mock._orders[number], _iso(self._dnse)
                done = row["fillQuantity"] + 100
                report = dict(fixture("execution")["response"]["body"]["reports"][0])
                report.update(
                    lastQuantity=100, fillQuantity=done, lastPrice=25000, createdDate=stamp,
                    modifiedDate=stamp,
                )  # fmt: skip
                mock._executions[number].append(report)
                row.update(
                    fillQuantity=done, averagePrice=25000, modifiedDate=stamp,
                    orderStatus=self._pick("Canceled", "Canceled", "Expired", "PartiallyFilled"),
                )  # fmt: skip

        mock.meanwhile = happens

    def look(self) -> None:
        """Keep the order list as the next read gets it."""
        self._rows = [
            self.mock.shown({**row, **self.mock.in_list.get(number, {})})
            for number, row in self.mock._orders.items()
        ]

    def _there(self, clock: bool) -> list[tuple[tuple[str, str], str]]:
        """Without the orders that no read waits for by the rules: an open one of which an answer is
        behind and, while the clock is not known, one that the list calls open."""
        found = []
        still_open = {str(r["id"]) for r in self._rows if r["orderStatus"] not in _FINAL_WORDS}
        for number, row in self.mock._orders.items():
            if self.listed and not clock and number in still_open:
                continue
            final = row["orderStatus"] in _FINAL_WORDS and row["fillQuantity"] > 0
            if self.listed:
                fills = [
                    (r["modifiedDate"], r["fillQuantity"]) for r in self.mock._executions[number]
                ]
            else:
                stamp = _iso(cast("datetime", _moment(self.mock.shown(row)["modifiedDate"])))
                fills = [(stamp, row["fillQuantity"])] if final else []
            open_and_late = not final and number in self.mock.late
            found += [((at, f"{number}-{t}"), number) for at, t in fills if not open_and_late]
        return found

    def wanted(self, cursor: str | None, size: int) -> WantedPage:
        """The page of the read since ``look``, from DNSE's answers at this moment."""
        mock, now = self.mock, self.mock.clock()
        at: datetime | None = None
        if mock.ahead is not None:  # DNSE's ``Date`` has whole seconds
            at = (now + mock.ahead).replace(microsecond=0)
            at = at if abs(at - now) <= timedelta(minutes=5) else None

        def new(time: datetime | None) -> bool:
            return at is not None and time is not None and -1 <= (at - time).total_seconds() < 120

        after = cast("tuple[str, str]", tuple(cursor.split("|")[1:])) if cursor else ("", "")
        ends: list[datetime] = []
        fills: list[tuple[str, str]] = []
        named: list[str] = []
        passed: list[str] = []
        for row in self._rows:
            number, state, done = (
                str(row["id"]),
                row["orderStatus"],
                row["fillQuantity"],
            )
            changed, created = _moment(row["modifiedDate"]), _moment(row["createdDate"])
            final, short = state in _FINAL_WORDS, False
            target = row["quantity"] if state == "Filled" else done
            if not done and state != "Filled":
                continue
            old = _moment(after[0])
            if final and old and changed and old - changed >= _TWO_MINUTES:
                continue
            if self.listed:
                reports = mock._executions_reply(number).json()["reports"]
                shown = [(r["modifiedDate"], r["fillQuantity"], r["lastQuantity"]) for r in reports]
                if final:
                    short = sum(last for *_, last in shown) != target
                else:
                    held = [one for one in shown if one[1] > done and new(_moment(one[0]))]
                    shown = [one for one in shown if one not in held]
                    ends += [cast("datetime", _moment(one[0])) for one in held]
            else:
                said = mock._order_detail_reply(number).json()
                finished, total = (
                    said["orderStatus"] in _FINAL_WORDS,
                    said["fillQuantity"],
                )
                short = finished if not final else not finished or total != target
                stamp = _iso(cast("datetime", _moment(said["modifiedDate"])))
                shown = [] if short or not final else [(stamp, total, total)]
                changed = changed if final else _moment(said["modifiedDate"])
            fills += [(stamp, f"{number}-{total}") for stamp, total, _ in shown]
            if short:
                named.append(number)
                if new(changed) and created is not None:
                    ends.append(created)
                else:
                    passed.append(number)
        end = _iso(min(ends)) if ends else "9"
        page = sorted(one for one in fills if one > after and one[0] < end)[:size]
        return WantedPage(
            fills=[name for _, name in page],
            cursor="|".join(("dnse1", *page[-1])) if page else cursor,
            named=named,
            passed=passed,
            clock="unknown" if at is None else "known",
            there=self._there(at is not None)
            if not page or page[-1][0] <= _iso(self._dnse)
            else [],
        )


def _moment(value: Any) -> datetime | None:
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def nothing_is_passed(before: str | None, page: WantedPage) -> None:
    """Every fill that DNSE has between two cursors is in the page, or its order is named and not waited
    for."""
    first = tuple(before.split("|")[1:]) if before else ("", "")
    last = tuple(page.cursor.split("|")[1:]) if page.cursor else ("", "")
    for key, number in page.there:
        if first < key <= last and key[1] not in page.fills:
            assert number in page.passed, (key, page)


class ContractCase(ConnectorContract):  # type: ignore[misc, unused-ignore]
    """The core contract suite over ``DnseSandbox`` and ``DnseMock``, in the form of DNSE's document: the
    suite reads the list of shares, which DNSE's sandbox does not have."""

    connector_class: type[Any] = DnseSandbox
    _contract_mock: DnseMock

    def credentials(self) -> dict[str, str]:
        return {"api_key": API_KEY, "api_secret": API_SECRET}

    def bad_credentials(self) -> dict[str, str]:
        return {"api_key": API_KEY, "api_secret": f"wrong-{MARKER}"}

    def answers(self) -> dict[str, dict[str, str]]:
        return {"otp": {"otp_type": "email_otp", "passcode": OTP_CODE}}

    def foreign_cursor(self) -> str:
        return "dnse1|2026-03-24T00:00:00Z|not-a-fill"

    @pytest.fixture
    def clock(self) -> MockClock:
        return MockClock()

    @pytest.fixture
    def mock(self, clock: MockClock) -> DnseMock:
        return DnseMock(clock)

    @pytest.fixture
    def config(self) -> ConnectorConfig:
        # Two fills per page: three fills need two pages and a resume returns the third.
        return ConnectorConfig(
            connector_id="dnse-sandbox",
            account="main",
            environment=Environment.SANDBOX,
            fields=self.credentials(),
            options={"fills_page_size": "2"},
        )

    @pytest.fixture
    def connector(
        self, config: ConnectorConfig, mock: DnseMock, clock: MockClock
    ) -> Iterator[DnseSandbox]:
        self._contract_mock = mock
        http = httpx.AsyncClient(
            base_url=f"https://{SANDBOX_HOST}",
            transport=httpx.MockTransport(mock.handler),
        )
        connector = DnseSandbox(config, http=http, clock=clock)
        mock.attach(connector)
        yield connector
        asyncio.run(http.aclose())

    @pytest.fixture
    def transport(self, mock: DnseMock) -> ContractTransport:
        return cast("ContractTransport", mock)

    async def _fill_orders(self, connector: Connector, instrument: Instrument, count: int) -> None:
        """DNSE offers LIMIT only here; submit a limit and fill it at the venue."""
        for index in range(count):
            order = self.sample_order(instrument, f"fill-{index}")
            ack = await connector.submit(order)
            assert ack.venue_order_id is not None
            self._contract_mock.fill(ack.venue_order_id)

    def make_connector(self, config: ConnectorConfig) -> Connector:
        clock = MockClock()
        mock = DnseMock(clock)
        http = httpx.AsyncClient(
            base_url=self.connector_class.base_urls[config.environment],
            transport=httpx.MockTransport(mock.handler),
        )
        connector = self.connector_class(config, http=http, clock=clock)
        mock.attach(connector)
        return cast("Connector", connector)


# ------------------------------------------------------------------ DNSE cannot be reached

_NUMBER = r"/accounts/[^/]+"
#: The two requests whose outcome nobody knows when no answer comes, by what is on the wire.
SENT: tuple[tuple[str, str], ...] = (
    ("POST", rf"{_NUMBER}/orders"),
    ("DELETE", rf"{_NUMBER}/orders/[^/]+"),
)
#: Every other request of the shared flow: the sign-in and the reads.
UNSENT: tuple[tuple[str, str], ...] = (
    ("GET", "/accounts"),
    ("POST", "/registration/send-email-otp"),
    ("POST", "/registration/trading-token"),
    ("GET", rf"{_NUMBER}/balances"),
    ("GET", rf"{_NUMBER}/positions"),
    ("GET", rf"{_NUMBER}/ppse"),
    ("GET", rf"{_NUMBER}/loan-packages"),
    ("GET", rf"{_NUMBER}/orders"),
    ("GET", rf"{_NUMBER}/orders/[^/]+"),
    ("GET", rf"{_NUMBER}/executions/[^/]+"),
    ("GET", "/market/instruments"),
    ("GET", r"/price/[^/]+/secdef"),
    ("GET", r"/price/[^/]+/quotes/latest"),
)
TIME_LIMITS = (httpx.ConnectTimeout, httpx.ReadTimeout, httpx.WriteTimeout, httpx.PoolTimeout)
NO_NETWORK = (httpx.ConnectError, httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError)
NO_ANSWER: tuple[type[httpx.TransportError], ...] = (*TIME_LIMITS, *NO_NETWORK)

#: BUY 100 ACB, inside the recorded price band.
_ORDER = OrderRequest(
    "new", "ACB", Side.BUY, OrderType.LIMIT, Decimal(100), Decimal(1_000_000), TimeInForce.DAY
)
_RECONCILE = "with open_orders and fills_since before using a new id."


def words(
    method: str, path: str, error: type[httpx.TransportError], account: str
) -> tuple[bool, str]:
    """Whether the request is an order or a cancel, and all that the user is told about it."""
    late = issubclass(error, httpx.TimeoutException)
    if any(method == verb and re.fullmatch(pattern, path) for verb, pattern in SENT):
        if late:
            return True, (
                f"DNSE timed out for account '{account}'; the outcome is unknown. "
                f"Reconcile at DNSE {_RECONCILE}"
            )
        return True, (
            f"DNSE could not be reached for account '{account}'; the outcome is unknown. "
            f"Check the network, then reconcile at DNSE {_RECONCILE}"
        )
    if late:
        return False, (
            f"DNSE could not be reached for account '{account}': no answer came in time. "
            "Nothing was ordered or cancelled by this request. Try again."
        )
    return False, (
        f"DNSE could not be reached for account '{account}'. "
        "Nothing was ordered or cancelled by this request. Check the network, then try again."
    )


class BrokenLine:
    """The stand-in ``mock`` behind a line that breaks at one request, which never arrives."""

    def __init__(self, mock: DnseMock) -> None:
        self.mock = mock
        self.tape: list[tuple[str, str]] = []
        self._at: int | None = None
        self._error: type[httpx.TransportError] = httpx.ConnectError

    def restart(
        self, at: int | None = None, error: type[httpx.TransportError] | None = None
    ) -> None:
        """Count from here; the request ``at`` (0 is the next one) ends with ``error``."""
        self.tape.clear()
        self._at, self._error = at, error or self._error

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.tape.append((request.method, request.url.path))
        if len(self.tape) - 1 == self._at:
            raise self._error("no answer", request=request)
        return self.mock.handler(request)

    def sent(self) -> int:
        """How many orders and cancels went out since the last ``restart``."""
        return sum(words(*request, httpx.ConnectError, "")[0] for request in self.tape)


async def _ended(call: Awaitable[Any]) -> tuple[str, Any]:
    """``ok`` and the result, or the error with its code; one without a code gives its class."""
    try:
        return "ok", await call
    except Exception as error:
        return getattr(error, "code", type(error).__name__), error


def _said_right(
    line: BrokenLine, ended: tuple[str, Any], error: type[httpx.TransportError], account: str
) -> bool:
    """Check the answer to the request that got none; whether it was an order or a cancel."""
    code, result = ended
    sent, text = words(*line.tape[-1], error, account)
    assert (code, str(result)) == ("VENUE_UNAVAILABLE", text), line.tape
    assert result.details["retry_after"] == 1.0
    return sent


@dataclass(frozen=True)
class _Call:
    """One call of the connector: the sign-in steps before it, and the call."""

    steps: int
    make: Callable[[Any], Awaitable[Any]]


_CODE = {"otp_type": "email_otp", "passcode": OTP_CODE}
_CALLS: dict[str, _Call] = {
    "sign-in, the key": _Call(0, lambda c: c.auth({"api_key": API_KEY, "api_secret": API_SECRET})),
    "sign-in, the email": _Call(1, lambda c: c.auth({"otp_type": "email_otp"})),
    "sign-in, the code": _Call(1, lambda c: c.auth(dict(_CODE))),
    "instruments": _Call(2, lambda c: c.instruments()),
    "instrument": _Call(2, lambda c: c.instrument("ACB")),
    "constraints": _Call(2, lambda c: c.constraints("ACB")),
    "quote": _Call(2, lambda c: c.quote("ACB")),
    "market_gap": _Call(2, lambda c: c.market_gap("ACB")),
    "account": _Call(2, lambda c: c.account()),
    "open_orders": _Call(2, lambda c: c.open_orders()),
    "fills_since": _Call(2, lambda c: c.fills_since(None)),
    "find_order": _Call(2, lambda c: c.find_order(_ORDER, c.now())),
    "submit": _Call(2, lambda c: c.submit(_ORDER)),
    "cancel": _Call(2, lambda c: c.cancel("open")),
}


class NoAnswerCase:
    """DNSE cannot be reached: only an order or a cancel that was sent has an unknown outcome.

    Each request of each call fails once with each error. A subclass names the connector; it may
    leave out of ``requests`` what its connector never sends.
    """

    connector_class: ClassVar[type[Any]]
    environment: ClassVar[Environment] = Environment.SANDBOX
    requests: ClassVar[tuple[tuple[str, str], ...]] = (*UNSENT, *SENT)

    @property
    def _account(self) -> str:
        return f"{self.connector_class.id}:main"

    def _connector(self, line: BrokenLine) -> Any:
        config = ConnectorConfig(
            connector_id=self.connector_class.id,
            account="main",
            environment=self.environment,
            fields={"api_key": API_KEY, "api_secret": API_SECRET},
        )
        http = httpx.AsyncClient(
            base_url=self.connector_class.base_urls[self.environment],
            transport=httpx.MockTransport(line.handler),
        )
        return self.connector_class(config, http=http, clock=line.mock.clock)

    async def _before(self, steps: int, *, as_seen: bool, later: bool) -> tuple[Any, BrokenLine]:
        """A connector after ``steps`` of the sign-in, at a DNSE with an open and a filled order.
        With ``later`` it is one of a new process, which has the stored session only."""
        line = BrokenLine(DnseMock(as_seen=as_seen))
        body = {"symbol": "ACB", "side": "NB", "orderType": "LO", "price": 1_000_000}
        for _ in range(2):
            line.mock._create_order({**body, "quantity": 100, "loanPackageId": 1})
        line.mock.fill("1002")
        connector = self._connector(line)
        await connector.connect()
        for inputs in ({"api_key": API_KEY, "api_secret": API_SECRET}, dict(_CODE))[:steps]:
            await connector.auth(inputs)
        stored = connector.export_session() if later else None
        if stored is not None:
            connector = self._connector(line)
            await connector.connect()
            assert connector.restore_session(*stored)
        connector.remember_orders({"open": ("1001", _ORDER)})
        return connector, line

    @pytest.mark.parametrize("error", NO_ANSWER, ids=lambda error: error.__name__)
    def test_only_a_sent_order_or_cancel_has_an_unknown_outcome(
        self, error: type[httpx.TransportError]
    ) -> None:
        """After any other request the same call works, and orders or cancels once."""
        failed: set[tuple[str, str]] = set()

        async def one(call: _Call, how: dict[str, bool]) -> None:
            connector, line = await self._before(call.steps, **how)
            line.restart()
            good, _ = await _ended(call.make(connector))
            requests, sent = list(line.tape), line.sent()
            for at, request in enumerate(requests):
                connector, line = await self._before(call.steps, **how)
                line.restart(at, error)
                ended = await _ended(call.make(connector))
                assert line.tape == requests[: at + 1]  # nothing is sent again and nothing after it
                failed.add(request)
                if _said_right(line, ended, error, self._account):
                    continue
                line.restart()
                assert ((await _ended(call.make(connector)))[0], line.sent()) == (good, sent)

        async def work() -> None:
            for as_seen in (False, True) if self.environment is Environment.SANDBOX else (False,):
                for later in (False, True):
                    for call in _CALLS.values():
                        await one(call, {"as_seen": as_seen, "later": later})

        asyncio.run(work())
        for method, pattern in self.requests:
            assert any(m == method and re.fullmatch(pattern, p) for m, p in failed), pattern

    @pytest.mark.parametrize("error", NO_ANSWER, ids=lambda error: error.__name__)
    def test_the_doctor_speaks_of_no_unknown_outcome(
        self, error: type[httpx.TransportError]
    ) -> None:
        async def work() -> str:
            connector, line = await self._before(2, as_seen=False, later=False)
            line.restart(0, error)
            checks = await connector.doctor()
            assert line.tape == [("GET", "/accounts")]
            return " ".join(f"{check.detail} {check.fix}" for check in checks)

        said = asyncio.run(work())
        assert "GET /accounts failed: VENUE_UNAVAILABLE" in said
        assert not re.search("unknown|reconcile|new id", said, re.IGNORECASE)


async def through_the_service_without_an_answer(
    new_home: Callable[[], tuple[BrokenLine, Any]],
    add: Callable[[Any], None],
    steps: Sequence[dict[str, str] | None],
    enable: Callable[[Any], None],
    target: str,
    order: OrderRequest,
    error: type[httpx.TransportError],
) -> None:
    """The same through the service that every vth command uses: a sign-in, a plan, an order and a
    cancel, each request of each failing once, in a new home. ``steps`` are the inputs of the
    sign-in. An id that the core reserved for an order stays used, whatever the text says, and no
    order goes out twice."""
    name = order.client_order_id

    async def sign_in(service: Any, first: int = 0) -> None:
        for inputs in steps[first:]:
            await service.auth(target, inputs)

    async def ready(service: Any) -> None:
        await sign_in(service)
        enable(service)

    async def nothing(_service: Any) -> None:
        return None

    async def with_an_order(service: Any) -> None:
        await ready(service)
        await service.submit(target, order, dry_run=False)

    calls: dict[str, tuple[Callable[[Any], Awaitable[None]], Callable[[Any], Awaitable[Any]]]] = {
        "sign-in": (nothing, sign_in),
        "plan": (ready, lambda service: service.submit(target, order, dry_run=True)),
        "order": (ready, lambda service: service.submit(target, order, dry_run=False)),
        "cancel": (with_an_order, lambda service: service.cancel(target, name)),
    }
    for what, (before, call) in calls.items():
        at, count, sent = 0, 1, 0
        while at < count:
            line, process = new_home()
            async with process as service:
                add(service)
                await before(service)
                if at == 0:  # how many requests the call makes, in a home of its own
                    counted, other = new_home()
                    async with other as whole:
                        add(whole)
                        await before(whole)
                        counted.restart()
                        assert (await _ended(call(whole)))[0] == "ok", what
                    count, sent = len(counted.tape), counted.sent()
                    assert (count > 0, sent) == (True, int(what in ("order", "cancel"))), what
                line.restart(at, error)
                unknown = _said_right(line, await _ended(call(service)), error, target)
                assert unknown is (at == count - 1 and sent == 1), (what, at)
                reserved = name in service.send_journal(target).read()
                assert not (reserved and what in ("sign-in", "plan"))
                line.restart()
                again = "ORDER_UNKNOWN" if what == "order" and reserved else "ok"
                # A step of the sign-in is one request; only the step that failed is repeated.
                repeat = sign_in(service, at) if what == "sign-in" else call(service)
                assert (await _ended(repeat))[0] == again, (what, at)
                assert line.sent() == (0 if again != "ok" else sent), (what, at)
            at += 1


# ------------------------------------------------------------------ the shape of the sandbox's answers

#: The fields that DNSE's sandbox sent on 28 December 2026 (NOTES.md, "What the sandbox answers"), written
#: here a second time, apart from ``fixtures/seen_*.json``.
_ORDER_ROW = frozenset(
    "id accountNo symbol side orderType orderStatus price quantity fillQuantity leaveQuantity "
    "canceledQuantity loanPackageId marketType transDate createdDate modifiedDate".split()
)
_ORDER_ANSWER = frozenset(
    "id accountNo symbol side orderType orderStatus price quantity loanPackageId marketType "
    "orderCategory transDate createdDate modifiedDate".split()
)
_HOLDING = frozenset(
    "id accountNo symbol side status loanPackageId accumulateQuantity tradeQuantity closedQuantity "
    "openQuantity costPrice marketPrice breakEvenPrice createdDate modifiedDate averageCostPrice "
    "averageClosePrice realizedProfit unrealizedProfit investorId".split()
)
_MILLISECONDS = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z")
_NANOSECONDS = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{9}Z")


def _is_a_seen_row(row: dict[str, Any]) -> None:
    """One order of the list, or the order detail."""
    assert set(row) == _ORDER_ROW, row
    assert type(row["id"]) is int, row
    assert _MILLISECONDS.fullmatch(row["createdDate"]), row
    assert row["transDate"] == f"{row['createdDate'][:10]}T00:00:00.000Z", row


def _is_a_seen_answer(body: Any, what: str) -> None:
    """``body`` has exactly the fields of the table for ``what``."""
    if what == "orders":
        assert set(body) == {"orders"}, body
        for row in body["orders"]:
            _is_a_seen_row(row)
    elif what == "order_detail":
        _is_a_seen_row(body)
    elif what == "order_answer":
        assert set(body) == _ORDER_ANSWER, body
        assert (type(body["id"]), body["orderStatus"]) == (str, "Pending"), body
        assert _NANOSECONDS.fullmatch(body["createdDate"]), body
        assert body["transDate"] == body["createdDate"][:10], body
    elif what == "holdings":
        assert set(body) == {"deals", "pageIndex", "pageNumber", "pageSize", "total"}, body
        for row in body["deals"]:
            assert set(row) == _HOLDING, row
            assert row["side"] == "BUY", row
    elif what == "loan_packages":
        assert set(body) == {"loanPackages"} and body["loanPackages"], body
    elif what == "balances":
        assert set(body) == {"stock", "derivative"}, body
    else:
        assert (what, body["code"]) == ("wrong_code", "INVALID_OTP_PASSCODE"), body


def _is_a_seen_event(message: Any) -> None:
    """An order event of the stream, which has the price and the fee."""
    assert message["T"] == "eo" and {"averagePrice", "feeRate"} <= set(message["order"]), message
    assert _NANOSECONDS.fullmatch(message["order"]["createdDate"]), message


class SeenTape:
    """The stand-in ``mock`` with every request and its answer on ``tape``."""

    def __init__(self, mock: DnseMock) -> None:
        self.mock = mock
        self.tape: list[tuple[str, str, int, Any]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        said = self.mock.handler(request)
        body = said.json() if said.content else None
        self.tape.append((request.method, request.url.path, said.status_code, body))
        return said

    def said(self, method: str, pattern: str) -> list[tuple[int, Any]]:
        """The answers to one kind of request, with their status."""
        return [
            (status, body)
            for verb, path, status, body in self.tape
            if verb == method and re.fullmatch(pattern, path)
        ]


def a_new_process() -> None:
    """From now on it is as in a new process of vth: no order is in memory."""
    settled.KEPT = settled.Kept()


def _signed(method: str, path: str) -> httpx.Request:
    """A signed request of the fixed clock's time, for what no connector asks the sandbox."""
    date, nonce = format_datetime(MockClock()(), usegmt=True), "0" * 32
    signature = sign(API_SECRET, method, path, date, nonce)
    fields = (
        ("keyId", API_KEY),
        ("algorithm", "hmac-sha256"),
        ("headers", "(request-target) x-aux-date"),
        ("signature", signature),
        ("nonce", nonce),
    )
    headers = {
        "X-API-Key": API_KEY,
        "X-Aux-Date": date,
        "X-Signature": "Signature " + ",".join(f'{name}="{value}"' for name, value in fields),
        "version": API_VERSION,
    }
    return httpx.Request(method, f"https://{SANDBOX_HOST}{path}", headers=headers)


async def the_sandbox_answers_in_its_real_shape(
    connector_class: type[Any], mock: DnseMock, order: OrderRequest
) -> None:
    """Each answer of the table, at the stand-in and in the recorded files, has exactly the fields that
    were seen; and ``connector_class`` reads each of them.

    The order is sent at 18:30 UTC, when the day in Vietnam is the next one. ``mock`` is the stand-in of
    the plugin's own tests.
    """
    files = ("orders", "order_detail", "order_answer", "holdings", "loan_packages", "balances")
    for name in files:
        assert fixture(f"seen_{name}")["response"]["status"] == 200
        _is_a_seen_answer(fixture(f"seen_{name}")["response"]["body"], name)
    for path in (
        "/market/instruments",
        "/price/ACB/secdef",
        f"/accounts/{ACCOUNT_NO}/executions/1",
    ):
        assert mock.handler(_signed("GET", path)).status_code == 404, path

    mock.clock.advance(timedelta(hours=15, minutes=30))
    days_ago = mock.past_order(mock.clock() - timedelta(days=3), 100)
    line = SeenTape(mock)
    config = ConnectorConfig(
        connector_id=connector_class.id,
        account="main",
        environment=Environment.SANDBOX,
        fields={"api_key": API_KEY, "api_secret": API_SECRET},
    )
    async with httpx.AsyncClient(
        base_url=connector_class.base_urls[Environment.SANDBOX],
        transport=httpx.MockTransport(line.handler),
    ) as http:
        connector = connector_class(config, http=http, clock=mock.clock)
        await connector.connect()
        await connector.auth({"api_key": API_KEY, "api_secret": API_SECRET})
        code, _ = await _ended(connector.auth({**_CODE, "passcode": "000000"}))
        assert (code, connector.authenticated) == ("CONNECTOR_AUTH_FAILED", False)
        await connector.auth(dict(_CODE))
        code, refused = await _ended(connector.instruments())
        assert (code, str(refused)) == (
            "CONNECTOR_CONFIG",
            f"account '{connector_class.id}:main' has no list of instruments: the sandbox has no "
            "market data. A LIMIT order still works for any stock with tick 100 VND and lot 100.",
        )
        ack = await connector.submit(order)
        number = str(ack.venue_order_id)
        assert ack.status is OrderStatus.PENDING
        (still_open,) = await connector.open_orders()
        assert (still_open.venue_order_id, still_open.status) == (number, OrderStatus.PENDING)
        mock.clock.advance(timedelta(seconds=10))
        mock.fill(number)
        page = await connector.fills_since(None)
        assert [(fill.fill_id, fill.price, fill.fee) for fill in page.fills] == [
            (f"{one}-{shares}", None, None)
            for one, shares in ((days_ago, 100), (number, order.qty))
        ]
        account = await connector.account()
        assert account.cash == Decimal(90_000_000)  # of ``stock``, not of ``derivative``
        assert [held.symbol for held in account.positions] == [order.symbol] * len(
            account.positions
        )
        assert sum(held.qty for held in account.positions) == 100 + order.qty

    wrong, right = line.said("POST", "/registration/trading-token")
    assert (wrong[0], right[0]) == (400, 200)
    _is_a_seen_answer(wrong[1], "wrong_code")
    ((status, answer),) = line.said("POST", rf"{_NUMBER}/orders")
    assert status == 200
    _is_a_seen_answer(answer, "order_answer")
    assert (answer["id"], answer["transDate"]) == (number, "2026-03-24")
    for name, path in (
        ("orders", "orders"),
        ("holdings", "positions"),
        ("balances", "balances"),
        ("loan_packages", "loan-packages"),
        ("order_detail", "orders/[^/]+"),
    ):
        answers = line.said("GET", rf"{_NUMBER}/{path}")
        assert answers, name
        for status, body in answers:
            assert status == 200, name
            _is_a_seen_answer(body, name)
    executions = line.said("GET", rf"{_NUMBER}/executions/[^/]+")
    assert executions and {status for status, _ in executions} == {404}
    rows = {row["id"]: row for row in line.said("GET", rf"{_NUMBER}/orders")[-1][1]["orders"]}
    details = [body for _, body in line.said("GET", rf"{_NUMBER}/orders/[^/]+")]
    assert {row["transDate"][:10] for row in rows.values()} == {"2026-03-21", "2026-03-24"}
    assert details and all(rows[detail["id"]] == detail for detail in details)

    _is_a_seen_event(fixture("seen_order_event")["message"])
    event = mock.order_event(number)
    _is_a_seen_event(event)
    assert event["order"]["createdDate"][:23] == answer["createdDate"][:23]


# ------------------------------------------------------------- an order for a stock without market data

#: A stock profile as the core shipped it, with other steps than those of the exchanges.
_OTHER_STEPS = """market_id: {name}
currency: VND
timezone: Asia/Ho_Chi_Minh
trading_sessions: ["09:00-11:30", "13:00-14:45"]
weekmask: "1111100"
trading_days_per_year: 250
allow_short: false
max_leverage: 1.0
lot_size: 1
min_notional: 0
tick_size: 10.0
taker_fee_bps: 15.0
maker_fee_bps: 15.0
"""


async def an_order_without_market_data(
    connector_class: type[Any],
    monkeypatch: pytest.MonkeyPatch,
    folder: Path,
    *,
    shipped: bool,
    cases: int = 300,
) -> None:
    """DNO-R20: without market data the tick is 100 VND and the lot 100, whatever profiles the core ships.

    ``folder`` stands in for the core's own profile folder: empty, or with ``shipped`` with three stock
    profiles of tick 10 and lot 1.
    """
    if shipped:
        for name in ("vn_stock_hose", "vn_stock_hnx", "vn_stock_upcom"):
            (folder / f"{name}.yaml").write_text(_OTHER_STEPS.format(name=name), "utf-8")
    monkeypatch.setattr("vector_trading.services.profiles.BUILTIN_DIR", folder)
    for kept in vars(_connector).values():
        if hasattr(kept, "cache_clear"):  # nothing that an earlier test read counts
            kept.cache_clear()

    line = SeenTape(DnseMock(as_seen=True))
    config = ConnectorConfig(
        connector_id=connector_class.id,
        account="main",
        environment=Environment.SANDBOX,
        fields={"api_key": API_KEY, "api_secret": API_SECRET},
    )

    def order(name: str, qty: int, price: int) -> OrderRequest:
        return OrderRequest(
            name, "ACB", Side.BUY, OrderType.LIMIT, Decimal(qty), Decimal(price), TimeInForce.DAY
        )

    def sent() -> list[dict[str, Any]]:
        return [body for _, body in line.said("POST", rf"{_NUMBER}/orders")]

    async with httpx.AsyncClient(
        base_url=connector_class.base_urls[Environment.SANDBOX],
        transport=httpx.MockTransport(line.handler),
    ) as http:
        connector = connector_class(config, http=http, clock=line.mock.clock)
        await connector.connect()
        await connector.auth({"api_key": API_KEY, "api_secret": API_SECRET})
        await connector.auth(dict(_CODE))

        await connector.submit(order("sent", 100, 25_000))
        assert [(row["symbol"], row["quantity"], row["price"]) for row in sent()] == [
            ("ACB", 100, 25_000)
        ]
        assert {status for status, _ in line.said("GET", "/market/instruments")} == {404}

        for name, qty, price, problem in (
            ("part of a lot", 150, 25_000, ("qty", "qty 150 is not a multiple of step_size 100.")),
            (
                "between two ticks",
                100,
                25_050,
                ("limit_price", "limit_price 25050 is not a multiple of tick_size 100."),
            ),
        ):
            for ask in (connector.check_order, connector.submit):
                code, refused = await _ended(ask(order(name, qty, price)))
                assert code == "ORDER_CONSTRAINT", (name, code)
                said = [(row["field"], row["message"]) for row in refused.problems]
                assert said == [problem], name
        assert len(sent()) == 1

        rng = random.Random(5536)  # noqa: S311 - drawn cases, no secret
        for number in range(cases):
            qty = rng.choice((1, 10, 50, 100)) * rng.randint(1, 60)
            price = rng.choice((1, 10, 50, 100)) * rng.randint(100, 900)
            code, _ = await _ended(connector.check_order(order(f"case{number}", qty, price)))
            fits = qty % 100 == 0 and price % 100 == 0
            assert (code == "ok") is fits, (qty, price, code)
            assert fits or code == "ORDER_CONSTRAINT", (qty, price, code)
        assert len(sent()) == 1


async def the_sandbox_through_the_service(
    process: Callable[[], Any],
    add: Callable[[Any], None],
    steps: Sequence[dict[str, str] | None],
    enable: Callable[[Any], None],
    target: str,
    order: OrderRequest,
    tape: SeenTape,
) -> None:
    """A user's day at the sandbox through the service that every vth command uses, on answers in the
    real shape: a wrong code and a right one, the account, an order, a fill without a price, a cancel, and
    a list that has orders of two days. ``process`` gives the service of a new vth process on one home.
    """
    a_new_process()
    mock, name = tape.mock, order.client_order_id
    yesterday = mock.past_order(mock.clock() - timedelta(days=1), 100)

    async def shown(service: Any, cursor: str | None = None) -> tuple[list[Any], str | None, int]:
        """The fills of one read, its cursor and how often DNSE was asked about one order."""
        tape.tape.clear()
        page = await service.fills(target, cursor)
        rows = [
            [row["fill_id"], row["client_order_id"], Decimal(row["qty"]), row["price"], row["fee"]]
            for row in page["fills"]
        ]
        return rows, page["cursor"], len(tape.said("GET", rf"{_NUMBER}/orders/[^/]+"))

    async with process() as service:
        add(service)
        for inputs in steps[:-1]:
            await service.auth(target, inputs)
        code, said = await _ended(service.auth(target, {**_CODE, "passcode": "000000"}))
        assert (code, "one-time code" in str(said)) == ("CONNECTOR_AUTH_FAILED", True), said
        enable(service)
        refused, _ = await _ended(service.submit(target, order, dry_run=False))
        assert (refused, tape.said("POST", rf"{_NUMBER}/orders")) == ("CONNECTOR_AUTH_REQUIRED", [])
        assert (await service.auth(target, steps[-1]))["authenticated"]

        snapshot = await service.account_snapshot(target)
        assert Decimal(snapshot["cash"]) == Decimal(90_000_000)
        assert [Decimal(held["qty"]) for held in snapshot["positions"]] == [Decimal(100)]

        assert await service.open_orders(target) == []
        first = (await service.submit(target, order, dry_run=False))["ack"]
        assert first["status"] == "PENDING"
        number = first["venue_order_id"]
        (row,) = await service.open_orders(target)
        assert (row["client_order_id"], row["venue_order_id"]) == (name, number)
        old = [f"{yesterday}-100", f"dnse-{yesterday}", Decimal(100), None, None]
        rows, _, asked = await shown(service)
        assert (rows, asked) == ([old], 1)

        mock.clock.advance(timedelta(minutes=5))
        mock.fill(number)
        mine = [f"{number}-{order.qty}", name, order.qty, None, None]
        rows, cursor, asked = await shown(service)
        assert (rows, asked) == ([old, mine], 1)
        mock.clock.advance(timedelta(minutes=5))
        for asked in (1, 0):  # it is settled now, also without a price
            assert await shown(service) == (rows, cursor, asked)
        assert (await shown(service, cursor))[:2] == ([], cursor)
        assert service.fill_journal(target).read() == ([], 0)  # vth keeps the fills with a price
        code, _ = await _ended(service.cancel(target, name))
        assert (code, tape.said("DELETE", ".*")) == ("ORDER_UNKNOWN", [])

        other = replace(order, client_order_id=f"{name}-2")
        await service.submit(target, other, dry_run=False)
        assert [r["client_order_id"] for r in await service.open_orders(target)] == [f"{name}-2"]
        await service.cancel(target, f"{name}-2")
        assert len(tape.said("DELETE", rf"{_NUMBER}/orders/[^/]+")) == 1
        assert await service.open_orders(target) == []
        listed = tape.said("GET", rf"{_NUMBER}/orders")[-1][1]["orders"]
        assert [row["transDate"][:10] for row in listed] == ["2026-03-23"] + ["2026-03-24"] * 2
    async with process() as service:
        a_new_process()
        for asked in (2, 0):
            assert await shown(service) == (rows, cursor, asked)
        assert service.fill_journal(target).read() == ([], 0)


async def filled_orders_without_a_price_are_asked_once(
    process: Callable[[], Any],
    add: Callable[[Any], None],
    steps: Sequence[dict[str, str] | None],
    target: str,
    tape: SeenTape,
    home: Path,
) -> None:
    """DNO-R21 through the service that every vth command uses, on answers in the real shape: 24 filled
    orders of three days without a price, read without a cursor by the new connectors of one process. At
    most 50 requests, then at most 2, and the same 24 fills, whose price and fee are unknown. A new process
    asks for each order once. No file in ``home`` changes."""
    a_new_process()
    now = tape.mock.clock()
    numbers = [
        tape.mock.past_order(now - timedelta(days=2 - day, minutes=10 * (8 - index)), 100)
        for day in range(3)
        for index in range(8)
    ]

    def files() -> dict[str, bytes]:
        return {str(one): one.read_bytes() for one in sorted(home.rglob("*")) if one.is_file()}

    async def read() -> tuple[int, list[dict[str, Any]]]:
        async with process() as service:
            tape.tape.clear()
            page = await service.fills(target, None)
            assert {verb for verb, *_ in tape.tape} == {"GET"}
            assert "incomplete" not in page
            return len(tape.tape), page["fills"]

    async with process() as service:
        add(service)
        for inputs in steps:
            await service.auth(target, inputs)
    before = files()
    count, fills = await read()
    assert 24 < count <= 50
    assert [fill["fill_id"] for fill in fills] == [f"{number}-100" for number in numbers]
    assert {(fill["price"], fill["fee"], fill["source"]) for fill in fills} == {
        (None, None, "order")
    }
    for _ in range(2):
        again, same = await read()
        assert (again <= 2, same) == (True, fills), again
    a_new_process()
    assert await read() == (count, fills)
    assert files() == before


# ------------------------------------------------------------------ a cash figure DNSE does not send

CASH_FIELDS = ("availableCash", "totalCash", "totalDebt")
_MISSING, _NO_NUMBER = "is missing", "is not a number"
#: What DNSE could send in place of an amount, as the text of its JSON (``None``: the field is not
#: there), and what the user is told about it.
WRONG_AMOUNTS: dict[str | None, str] = {
    None: _MISSING,
    "null": _MISSING,
    **dict.fromkeys(('""', '" "', '"abc"', '"1,000"', '"12 VND"'), _NO_NUMBER),
    **dict.fromkeys(("true", "false", "[]", "{}", "[5]", '{"value": 5}'), _NO_NUMBER),
    **dict.fromkeys(("NaN", "Infinity", "-Infinity"), _NO_NUMBER),
    **dict.fromkeys(('"NaN"', '"-nan"', '"sNaN"', '"Infinity"', '"-inf"'), _NO_NUMBER),
}
#: Amounts as DNSE could write them. A number in a text was read before, and it still is.
AMOUNTS = {
    "0": Decimal(0),
    "0.0": Decimal(0),
    '"0"': Decimal(0),
    "1": Decimal(1),
    "0.1": Decimal("0.1"),
    "9007199254740993": Decimal(9007199254740993),
    "1.5e6": Decimal(1_500_000),
    '"316341327"': Decimal(316341327),
}
#: Amounts below zero, which are shown as they were sent.
NEGATIVE_AMOUNTS = {
    "-1": Decimal(-1),
    "-0.5": Decimal("-0.5"),
    '"-1"': Decimal(-1),
    "-9007199254740993": Decimal(-9007199254740993),
}


def _balances(changed: Mapping[str, str | None] | None = None, *, derivative: bool = False) -> str:
    """The saved balances as JSON text, with the ``stock`` fields in ``changed`` as given there.

    ``derivative`` adds the second part that the sandbox sends beside ``stock``. Its amounts are made
    up, and all three are there: none of them may stand in for one that ``stock`` lacks.
    """
    stock = {k: json.dumps(v) for k, v in fixture("balances")["response"]["body"]["stock"].items()}
    for name, text in (changed or {}).items():
        if text is None:
            del stock[name]
        else:
            stock[name] = text
    parts = {"stock": stock}
    if derivative:
        parts["derivative"] = {name: "777" for name in CASH_FIELDS}
    fields = (
        f"{json.dumps(part)}: {{{', '.join(f'{json.dumps(k)}: {v}' for k, v in row.items())}}}"
        for part, row in parts.items()
    )
    return f"{{{', '.join(fields)}}}"


class BalancesLine:
    """The stand-in ``mock``, which answers a read of the balances with ``body``."""

    def __init__(self, mock: DnseMock) -> None:
        self.mock = mock
        self.body = _balances()
        self.tape: list[tuple[str, str, str]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.tape.append((request.method, request.url.path, request.url.query.decode()))
        answer = self.mock.handler(request)
        if not request.url.path.endswith("/balances") or not answer.is_success:
            return answer
        return httpx.Response(200, content=self.body.encode(), headers=answer.headers)


def _unreadable(account: str, problem: str) -> tuple[str, str]:
    return "VENUE_UNAVAILABLE", (
        f"DNSE's cash and debt of account '{account}' cannot be read: {problem}. "
        "Nothing is shown rather than a wrong amount. Retry later."
    )


class CashCase:
    """A cash figure that DNSE does not send is an error that names it, and never zero.

    A subclass names the connector.
    """

    connector_class: ClassVar[type[Any]]
    environment: ClassVar[Environment] = Environment.SANDBOX

    @property
    def _modes(self) -> tuple[bool, ...]:
        return (False, True) if self.environment is Environment.SANDBOX else (False,)

    def _read(self, bodies: Sequence[str], *, as_seen: bool) -> list[tuple[str, Any, list[Any]]]:
        """One signed-in connector reads the account once for each of ``bodies``."""
        line = BalancesLine(DnseMock(as_seen=as_seen))
        config = ConnectorConfig(
            connector_id=self.connector_class.id,
            account="main",
            environment=self.environment,
            fields={"api_key": API_KEY, "api_secret": API_SECRET},
        )

        async def work() -> list[tuple[str, Any, list[Any]]]:
            http = httpx.AsyncClient(
                base_url=self.connector_class.base_urls[self.environment],
                transport=httpx.MockTransport(line.handler),
            )
            read = []
            async with http:
                connector = self.connector_class(config, http=http, clock=line.mock.clock)
                await connector.connect()
                await connector.auth({"api_key": API_KEY, "api_secret": API_SECRET})
                if not connector.authenticated:
                    await connector.auth(dict(_CODE))
                await connector.account()  # the first read alone asks for the loan package
                for line.body in bodies:
                    line.tape.clear()
                    code, result = await _ended(connector.account())
                    read.append((code, result, list(line.tape)))
            return read

        return asyncio.run(work())

    @pytest.mark.parametrize("field", CASH_FIELDS)
    def test_a_field_that_cannot_be_read_is_an_error_that_names_it(self, field: str) -> None:
        """Nothing of the answer is shown, the requests are those of a good read, and the next good
        answer is read."""
        account = f"{self.connector_class.id}:main"
        for as_seen in self._modes:
            for derivative in (False, True):
                bodies = [_balances({field: text}, derivative=derivative) for text in WRONG_AMOUNTS]
                good, *read, last = self._read([_balances(), *bodies, _balances()], as_seen=as_seen)
                assert (good[0], last[0]) == ("ok", "ok")
                assert last[1].to_dict() == good[1].to_dict()
                for (text, problem), (code, result, tape) in zip(
                    WRONG_AMOUNTS.items(), read, strict=True
                ):
                    expected = _unreadable(account, f"DNSE field '{field}' {problem}")
                    assert (code, str(result)) == expected, (text, result)
                    assert tape == good[2], text

    @pytest.mark.parametrize("field", CASH_FIELDS)
    def test_an_amount_that_dnse_sends_is_read_as_it_is(self, field: str) -> None:
        """Zero stays zero, a fraction and a large number stay exact."""
        self._are_read(field, AMOUNTS)

    @pytest.mark.parametrize("field", CASH_FIELDS)
    def test_a_negative_amount_is_shown_as_dnse_sent_it(self, field: str) -> None:
        """No error, no zero and no lost sign; a debt below zero adds to the equity."""
        self._are_read(field, NEGATIVE_AMOUNTS)

    def _are_read(self, field: str, amounts: Mapping[str, Decimal]) -> None:
        for as_seen in self._modes:
            bodies = [_balances({field: text}) for text in amounts]
            (_, saved, _), *read = self._read([_balances(), *bodies], as_seen=as_seen)
            stock = fixture("balances")["response"]["body"]["stock"]
            sent = {name: Decimal(stock[name]) for name in CASH_FIELDS}
            holdings = saved.equity - sent["totalCash"] + sent["totalDebt"]
            for (text, amount), (code, result, _) in zip(amounts.items(), read, strict=True):
                assert code == "ok", (text, result)
                now = {**sent, field: amount}
                assert result.cash == now["availableCash"], text
                assert result.equity == now["totalCash"] + holdings - now["totalDebt"], text
                assert result.positions == saved.positions
                assert result.buying_power == saved.buying_power

    def test_the_saved_answer_reads_as_before(self) -> None:
        """With and without the second part ``derivative``, which changes nothing."""
        for as_seen in self._modes:
            bodies = [_balances(), _balances(derivative=True)]
            for code, result, _ in self._read(bodies, as_seen=as_seen):
                assert code == "ok", result
                # The sandbox's stand-in holds no share here; the saved positions are worth 37,450,000.
                equity = Decimal(306_847_176 if as_seen else 344_297_176)
                assert (result.cash, result.equity) == (Decimal(316_341_327), equity)
                assert result.buying_power == Decimal(305_167_154)

    def test_an_answer_without_a_stock_part_is_an_error(self) -> None:
        """``derivative`` alone is no cash of the stock account; an empty part names the first field."""
        account = f"{self.connector_class.id}:main"
        part = '{"availableCash": 7, "totalCash": 7, "totalDebt": 7}'
        bodies = [
            "",
            "null",
            "[]",
            "{}",
            '{"stock": null}',
            '{"stock": []}',
            f'{{"derivative": {part}}}',
        ]
        for as_seen in self._modes:
            *read, empty = self._read([*bodies, '{"stock": {}}'], as_seen=as_seen)
            for body, (code, result, _) in zip(bodies, read, strict=True):
                assert (code, str(result)) == (
                    "VENUE_UNAVAILABLE",
                    f"DNSE returned no stock balance for account '{account}'. Retry later.",
                ), body
            assert (empty[0], str(empty[1])) == _unreadable(
                account, "DNSE field 'availableCash' is missing"
            )


def the_account_command_names_a_missing_field(
    monkeypatch: pytest.MonkeyPatch,
    home: Path,
    line: BalancesLine,
    process: Callable[[], Any],
    target: str,
) -> None:
    """``vth connectors account <target>`` on the saved answer without one field, on the whole one,
    and with a cash below zero.

    ``process`` gives the service of a new vth process whose account ``target`` is signed in and whose
    requests go to ``line``.
    """
    from typer.testing import CliRunner
    from vector_trading.cli.main import app_for

    argv = ["connectors", "account", target, "--json"]
    monkeypatch.setenv("VT_HOME", str(home))
    # The command makes its service from the home alone; here it gets the one behind the stand-in.
    monkeypatch.setattr(
        "vector_trading.connectors.service.ConnectorService", lambda *_args, **_how: process()
    )

    def command() -> tuple[int, dict[str, Any]]:
        done = CliRunner().invoke(app_for(argv), argv)
        return done.exit_code, json.loads(done.stdout)

    for field in CASH_FIELDS:
        line.body = _balances({field: None}, derivative=True)
        exit_code, said = command()
        code, message = _unreadable(target, f"DNSE field '{field}' is missing")
        assert (exit_code, said["ok"]) == (5, False), said
        assert (said["error"]["code"], said["error"]["message"]) == (code, message)
        assert "data" not in said or not said["data"], said  # no part of the answer is shown
        line.body = _balances(derivative=True)
        exit_code, said = command()
        assert (exit_code, said["ok"]) == (0, True), said
        assert Decimal(said["data"]["cash"]) == Decimal(316_341_327)

    line.body = _balances({"availableCash": "-250000"})
    exit_code, said = command()
    assert (exit_code, said["data"]["cash"]) == (0, "-250000"), said
