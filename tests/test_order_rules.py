"""The rules of an order, LSO-R1 to LSO-R11 and DNO-R1 to DNO-R21, each with its allowed and its
refused case.

They run through vth's connector service, which every command and tool uses, on scratch homes and DNSE's
stand-in. A property runs ``CASES`` drawn cases from a fixed seed, and a failure names its case.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import os
import random
import re
import subprocess
import sys
import threading
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import format_datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from test_stream import GUIDE_SIGNED_IN, GUIDE_WELCOME, Line
from test_stream import order as order_message
from vector_trading.connectors import service as service_module
from vector_trading.connectors import stream
from vector_trading.connectors.errors import (
    ORDERS_REFUSED,
    AccountHalted,
    AuthRequired,
    ConnectorError,
    ConstraintViolation,
)
from vector_trading.connectors.models import (
    Environment,
    FillsPage,
    OrderRequest,
    OrderType,
    TimeInForce,
)
from vector_trading.connectors.models import Side as Way
from vector_trading.connectors.service import AccountRef, ConnectorService
from venue import CLASSES, CODE, FIELDS, ORDER, SANDBOX, Accounts, Venue, error, order

from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import base, testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import Side

CASES, SEED = 1000, 5508
SYMBOLS = ("ACB", "HPG", "FPT")
HOST = "sb-openapi.dnse.com.vn"


@pytest.fixture(autouse=True)
def no_wait_for_the_disk(monkeypatch: pytest.MonkeyPatch) -> None:
    """vth waits for the disk at every journal line; thousands of drawn orders need not."""
    monkeypatch.setattr(os, "fsync", lambda _descriptor: None)


def run(work: Awaitable[None]) -> None:
    async def whole() -> None:
        await work

    asyncio.run(whole())


async def outcome(call: Awaitable[Any]) -> str:
    """``ok``, or the code of the refusal."""
    try:
        await call
    except ConnectorError as exc:
        return exc.code
    return "ok"


def draw(rng: random.Random, client_order_id: str, **changes: Any) -> OrderRequest:
    """A good order: whole lots, on the price step, for the day."""
    good = order(
        client_order_id,
        symbol=rng.choice(SYMBOLS),
        side=rng.choice((Way.BUY, Way.SELL)),
        qty=Decimal(100 * rng.randint(1, 50)),
        limit_price=Decimal(100 * rng.randint(10, 2000)),
    )
    return replace(good, **changes)


def homes(tmp_path: Path, size: int, **how: Any) -> Iterator[tuple[Accounts, range]]:
    """A new home for every ``size`` cases: the core reads the journals again for each order."""
    for first in range(0, CASES, size):
        yield Accounts(tmp_path / f"home{first}", **how), range(first, min(first + size, CASES))


async def submit(service: ConnectorService, request: OrderRequest, target: str = "") -> Any:
    said = await service.submit(target or Accounts.sandbox, request, dry_run=False)
    return said["ack"]


def body(request: httpx.Request) -> dict[str, Any]:
    fields: dict[str, Any] = json.loads(request.content)
    return fields


# ---------------------------------------------------------------- LSO-R1: only the sandbox connector


@pytest.mark.parametrize("demo_only", ["", "1"], ids=["demo-only-off", "demo-only-on"])
def test_r1_an_order_and_a_cancel_of_the_sandbox_connector_reach_the_sandbox_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, demo_only: str
) -> None:
    monkeypatch.setenv("VT_DEMO_ONLY", demo_only)

    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            service.enable_live(accounts.sandbox, max_order_value="2500000", caps_currency="VND")
            assert venue.writes("POST") == []  # an enable sets the caps and sends nothing
            assert not (await submit(service, ORDER))["duplicate"]
            await service.cancel(accounts.sandbox, ORDER.client_order_id)

    accounts = Accounts(tmp_path)
    venue = accounts.venue
    run(work())
    (sent,), (cancelled,) = venue.writes("POST"), venue.writes("DELETE")
    assert sent.url.host == cancelled.url.host == HOST
    assert accounts.live_venue.requests == []


@pytest.mark.parametrize("demo_only", ["", "1"], ids=["demo-only-off", "demo-only-on"])
@pytest.mark.parametrize("call", ["submit", "cancel", "enable"])
def test_r1_the_live_connector_sends_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, call: str, demo_only: str
) -> None:
    """The account is signed in, ``live_enabled`` is true and it has a cap."""
    monkeypatch.setenv("VT_DEMO_ONLY", demo_only)

    async def make(service: ConnectorService) -> None:
        if call == "submit":
            await submit(service, ORDER, accounts.live)
        elif call == "cancel":
            await service.cancel(accounts.live, ORDER.client_order_id)
        else:
            service.enable_live(accounts.live, max_order_value="2500000", caps_currency="VND")

    async def work() -> None:
        async with accounts.process() as service:
            with pytest.raises(AccountHalted) as refused:
                await make(service)
            assert refused.value.details["reason"] == ORDERS_REFUSED

    accounts = Accounts(tmp_path)
    run(work())
    assert accounts.live_venue.requests == accounts.venue.requests == []


def test_r1_drawn_orders_and_cancels_leave_from_the_sandbox_connector_only(tmp_path: Path) -> None:
    rng = random.Random(SEED)

    async def work() -> None:
        for accounts, cases in homes(tmp_path, 25):
            sent, cancelled = 0, 0
            async with accounts.process() as service:
                await accounts.sign_in(service)
                for case in cases:
                    drawn, live = draw(rng, f"case{case}"), rng.random() < 0.5
                    target = accounts.live if live else accounts.sandbox
                    ended = [await outcome(submit(service, drawn, target))]
                    if rng.random() < 0.5:
                        ended.append(await outcome(service.cancel(target, drawn.client_order_id)))
                        cancelled += not live
                    sent += not live
                    assert set(ended) == {"CONNECTOR_HALTED" if live else "ok"}, case
                    assert len(accounts.venue.writes("POST")) == sent, case
                    assert len(accounts.venue.writes("DELETE")) == cancelled, case
            assert accounts.live_venue.requests == []
            assert {r.url.host for r in accounts.venue.requests} == {HOST}

    run(work())


# --------------------------------------------------- LSO-R2: a LIMIT day order, whole lots, on the step

#: What makes a good order one that DNSE is never asked for, and the field the refusal names.
WRONG: dict[str, tuple[Callable[[random.Random, OrderRequest], OrderRequest], str]] = {
    "lot": (lambda rng, o: replace(o, qty=o.qty + rng.randint(1, 99)), "qty"),
    "less than a lot": (lambda rng, o: replace(o, qty=Decimal(rng.randint(1, 99))), "qty"),
    "price step": (
        lambda rng, o: replace(o, limit_price=_price(o) + rng.randint(1, 99)),
        "limit_price",
    ),
    "part of a dong": (
        lambda rng, o: replace(o, limit_price=_price(o) + Decimal(rng.randint(1, 9)) / 10),
        "limit_price",
    ),
    "market": (lambda _rng, o: replace(o, type=OrderType.MARKET, limit_price=None), "type"),
    "time in force": (
        lambda rng, o: replace(
            o, tif=rng.choice([tif for tif in TimeInForce if tif is not TimeInForce.DAY])
        ),
        "type",
    ),
    "reduce only": (lambda _rng, o: replace(o, reduce_only=True), "reduce_only"),
}


def _price(request: OrderRequest) -> Decimal:
    assert request.limit_price is not None
    return request.limit_price


def test_r2_200_shares_at_25000_are_sent(tmp_path: Path) -> None:
    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            await submit(service, order("c-2", qty=Decimal("200")))

    accounts = Accounts(tmp_path)
    run(work())
    (sent,) = accounts.venue.writes("POST")
    fields = body(sent)
    assert (fields["quantity"], fields["price"], fields["orderType"]) == (200, 25000, "LO")
    assert dict(sent.url.params) == {"marketType": "STOCK", "orderCategory": "NORMAL"}


@pytest.mark.parametrize(
    ("changes", "code"),
    [
        ({"qty": Decimal("150")}, "ORDER_CONSTRAINT"),
        ({"limit_price": Decimal("25050")}, "ORDER_CONSTRAINT"),
        ({"tif": TimeInForce.GTC}, "ORDER_CONSTRAINT"),
        ({"reduce_only": True}, "ORDER_CONSTRAINT"),
        # The core cannot value a market order without market data and refuses it before that.
        ({"type": OrderType.MARKET, "limit_price": None}, "CONNECTOR_CONFIG"),
    ],
    ids=["150-shares", "25050-dong", "good-till-cancelled", "reduce-only", "market"],
)
def test_r2_another_order_is_refused_and_the_journals_show_no_send(
    tmp_path: Path, changes: dict[str, Any], code: str
) -> None:
    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            wrong = order("wrong", **changes)
            assert await outcome(submit(service, wrong)) == code
            assert accounts.venue.writes("POST") == []
            (row,) = service.audit(accounts.sandbox).read()
            assert (row["client_order_id"], row["error"]["code"]) == ("wrong", code)
            assert "result" not in row
            assert await outcome(submit(service, order("right"))) == "ok"
            assert len(accounts.venue.writes("POST")) == 1

    accounts = Accounts(tmp_path)
    run(work())


def test_r2_drawn_orders_are_sent_when_they_are_good_and_refused_when_not() -> None:
    """At the connector itself: a wrong order makes no order request; one of a wrong kind, such as
    reduce-only, makes no request of any sort."""
    rng, names = random.Random(SEED), list(WRONG)
    seen: set[str] = set()

    async def work() -> None:
        connector = await venue.signed_in()
        for case in range(CASES):
            drawn, sent = draw(rng, f"case{case}"), len(venue.writes("POST"))
            if case % 2:
                await connector.submit(drawn)
                assert len(venue.writes("POST")) == sent + 1, case
                continue
            name = rng.choice(names)
            change, field = WRONG[name]
            before = len(venue.requests)
            with pytest.raises(ConstraintViolation) as refused:
                await connector.submit(change(rng, drawn))
            assert refused.value.code == "ORDER_CONSTRAINT"
            assert field in {problem["field"] for problem in refused.value.problems}, (case, name)
            assert len(venue.writes("POST")) == sent, (case, name)
            if field in ("type", "reduce_only"):
                assert len(venue.requests) == before, (case, name)
            seen.add(name)

    venue = Venue(Side.SANDBOX)
    run(work())
    assert seen == set(WRONG)


# ------------------------------------------------------------ LSO-R3: price and quantity as given


def test_r3_drawn_numbers_reach_dnse_as_whole_dong_and_shares() -> None:
    """However the number is written, ``25000.00`` or ``2.5E+4``, DNSE reads ``25000``."""
    rng = random.Random(SEED)

    def written(value: Decimal) -> Decimal:
        return rng.choice([value, value.normalize(), Decimal(f"{value}.0"), Decimal(f"{value}.00")])

    async def work() -> None:
        connector = await venue.signed_in()
        for case in range(CASES):
            drawn = draw(rng, f"case{case}")
            price, qty = int(_price(drawn)), int(drawn.qty)
            await connector.submit(
                replace(drawn, qty=written(drawn.qty), limit_price=written(_price(drawn)))
            )
            text = venue.writes("POST")[-1].content.decode()
            assert re.findall(r'"price": ?([^,}]+)', text) == [str(price)], case
            assert re.findall(r'"quantity": ?([^,}]+)', text) == [str(qty)], case
            fields = json.loads(text)
            assert fields["symbol"] == drawn.symbol, case
            assert fields["side"] == ("NB" if drawn.side is Way.BUY else "NS"), case
            assert set(fields) == {
                "symbol", "side", "orderType", "price", "quantity", "loanPackageId",
            }  # fmt: skip

    venue = Venue(Side.SANDBOX)
    run(work())


@pytest.mark.parametrize(
    "changes",
    [{"limit_price": Decimal("25")}, {"limit_price": Decimal("25000.5")}, {"qty": Decimal("1")}],
    ids=["thousands-of-dong", "half-a-dong", "lots"],
)
def test_r3_a_number_in_another_unit_is_refused_and_not_changed(changes: dict[str, Any]) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        assert await outcome(connector.submit(order("unit", **changes))) == "ORDER_CONSTRAINT"

    venue = Venue(Side.SANDBOX)
    run(work())
    assert venue.writes("POST") == []


# ----------------------------------------------------------------------- LSO-R4: at most the cap


@pytest.mark.parametrize(
    ("cap", "ended", "sent"), [("2500000", "ok", 1), ("2499999", "ORDER_CONSTRAINT", 0)]
)
def test_r4_100_shares_at_25000_and_the_cap(
    tmp_path: Path, cap: str, ended: str, sent: int
) -> None:
    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            service.enable_live(accounts.sandbox, max_order_value=cap, caps_currency="VND")
            assert await outcome(submit(service, ORDER)) == ended

    accounts = Accounts(tmp_path)
    run(work())
    assert len(accounts.venue.writes("POST")) == sent


def test_r4_drawn_values_around_drawn_caps(tmp_path: Path) -> None:
    rng = random.Random(SEED)
    ends = set()

    async def work() -> None:
        for accounts, cases in homes(tmp_path, 25):
            sent = 0
            async with accounts.process() as service:
                await accounts.sign_in(service)
                for case in cases:
                    drawn = draw(rng, f"case{case}")
                    value = drawn.qty * _price(drawn)
                    away = rng.choice([-1, 0, 1]) * rng.choice([0, 1, 100, 10**6])
                    cap = max(value + away, Decimal(1))
                    service.enable_live(
                        accounts.sandbox, max_order_value=str(cap), caps_currency="VND"
                    )
                    ended = await outcome(submit(service, drawn))
                    sent += value <= cap
                    ends.add(ended)
                    assert ended == ("ok" if value <= cap else "ORDER_CONSTRAINT"), case
                    assert len(accounts.venue.writes("POST")) == sent, case

    run(work())
    assert ends == {"ok", "ORDER_CONSTRAINT"}


# ----------------------------------------------------------------- LSO-R5: one id, one order request


def test_r5_an_id_twice_and_the_id_with_another_quantity(tmp_path: Path) -> None:
    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            first, again = await submit(service, ORDER), await submit(service, ORDER)
            assert (first["duplicate"], again["duplicate"]) == (False, True)
            assert first["venue_order_id"] == again["venue_order_id"]
            other = replace(ORDER, qty=Decimal("200"))
            assert await outcome(submit(service, other)) == "ORDER_DUPLICATE"

    accounts = Accounts(tmp_path)
    run(work())
    (sent,) = accounts.venue.writes("POST")
    assert body(sent)["quantity"] == 100


def test_r5_drawn_repeats_in_one_process_and_the_next(tmp_path: Path) -> None:
    rng = random.Random(SEED)
    ends = set()

    async def work() -> None:
        for accounts, cases in homes(tmp_path, 25):
            #: What the first order of each id was, and DNSE's number of it.
            known: dict[str, tuple[OrderRequest, str]] = {}
            contents = [draw(rng, "any") for _ in range(3)]
            service = accounts.process()
            await accounts.sign_in(service)
            for case in cases:
                if rng.random() < 0.1:
                    await service.aclose()
                    service = accounts.process()  # the same home; no new one-time code
                name = f"id{rng.randint(0, 19)}"
                drawn = replace(rng.choice(contents), client_order_id=name)
                first = known.get(name)
                try:
                    ack = await submit(service, drawn)
                except ConnectorError as refused:
                    assert refused.code == "ORDER_DUPLICATE", case
                    assert first is not None and first[0] != drawn, case
                    ends.add("another order")
                else:
                    assert ack["duplicate"] is (first is not None), case
                    assert first is None or first == (drawn, ack["venue_order_id"]), case
                    known.setdefault(name, (drawn, ack["venue_order_id"]))
                    ends.add("repeat" if first else "first")
                assert len(accounts.venue.writes("POST")) == len(known), case
            await service.aclose()

    run(work())
    assert ends == {"first", "repeat", "another order"}


# --------------------------------------------- LSO-R6: an unknown outcome stays unknown, never sent again


def _no_answer(kind: type[httpx.TransportError]) -> Callable[[httpx.Request], httpx.Response]:
    def answer(request: httpx.Request) -> httpx.Response:
        raise kind("no answer", request=request)

    return answer


UNKNOWN: dict[str, tuple[Callable[[httpx.Request], httpx.Response], str]] = {
    "read-timeout": (_no_answer(httpx.ReadTimeout), "VENUE_UNAVAILABLE"),
    "write-timeout": (_no_answer(httpx.WriteTimeout), "VENUE_UNAVAILABLE"),
    "connection-lost": (_no_answer(httpx.ReadError), "VENUE_UNAVAILABLE"),
    **{
        str(status): (
            lambda _request, status=status: httpx.Response(status, json={"message": "x"}),
            "VENUE_UNAVAILABLE",
        )
        for status in (500, 502, 503, 504)
    },
    "no-id": (lambda _request: httpx.Response(200, json={"symbol": "ACB"}), "ORDER_UNKNOWN"),
    "empty-id": (lambda _request: httpx.Response(200, json={"id": ""}), "ORDER_UNKNOWN"),
    "not-json": (lambda _request: httpx.Response(200, text="<html>"), "ORDER_UNKNOWN"),
    "no-body": (lambda _request: httpx.Response(200), "ORDER_UNKNOWN"),
}


@pytest.mark.parametrize("taken", [False, True], ids=["dnse-has-no-order", "dnse-has-the-order"])
@pytest.mark.parametrize("name", UNKNOWN)
def test_r6_an_order_without_a_clear_answer_is_unknown_and_never_sent_again(
    tmp_path: Path, name: str, taken: bool
) -> None:
    answer, code = UNKNOWN[name]
    accounts = Accounts(tmp_path)
    venue = accounts.venue

    def lost(request: httpx.Request) -> httpx.Response | None:
        if request.method != "POST" or not request.url.path.endswith("/orders"):
            return None
        if taken:
            venue.mock.handler(request)
        return answer(request)

    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            venue.answer = lost
            with pytest.raises(ConnectorError) as first:
                await submit(service, ORDER)
            assert first.value.code == code
            if code == "VENUE_UNAVAILABLE":
                assert "outcome is unknown" in str(first.value)
            venue.answer = lambda _request: None  # DNSE answers again
            assert await outcome(submit(service, ORDER)) == "ORDER_UNKNOWN"
            await service.open_orders(accounts.sandbox)
        async with accounts.process() as service:
            assert await outcome(submit(service, ORDER)) == "ORDER_UNKNOWN"
            assert (await service.fills(accounts.sandbox, None))["fills"] == []
            rows = service.audit(accounts.sandbox).read()
            assert len(rows) == 3 and not any("result" in row for row in rows)

    run(work())
    assert len(venue.writes("POST")) == 1


# ----------------------------------------------------- LSO-R7: a used-up limit keeps the trading token


@pytest.mark.parametrize("limit", ["quota_used_up", "rate_limited"])
@pytest.mark.parametrize("method", ["POST", "DELETE"], ids=["order", "cancel"])
def test_r7_a_used_up_limit_is_not_tried_again_and_keeps_the_token(
    tmp_path: Path, method: str, limit: str
) -> None:
    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            await submit(service, order("open"))
            venue.requests.clear()
            venue.mock.limit_next(method, limit)
            if method == "POST":
                ended = await outcome(submit(service, order("limited")))
            else:
                ended = await outcome(service.cancel(accounts.sandbox, "open"))
            assert ended == "CONNECTOR_RATE_LIMITED"
            assert len(venue.writes(method)) == 1
            if method == "POST":  # the same id is not sent again
                assert await outcome(submit(service, order("limited"))) == "ORDER_UNKNOWN"
                assert len(venue.writes("POST")) == 1
            venue.requests.clear()
            await submit(service, order("next"))
            await service.cancel(accounts.sandbox, "next")
            assert (len(venue.writes("POST")), len(venue.writes("DELETE"))) == (1, 1)
            assert not any("registration" in r.url.path for r in venue.requests)

    accounts = Accounts(tmp_path)
    venue = accounts.venue
    run(work())
    assert venue.mock.tokens_minted == 1


@pytest.mark.parametrize("method", ["POST", "DELETE"], ids=["order", "cancel"])
def test_r7_a_refused_token_asks_for_a_new_code(tmp_path: Path, method: str) -> None:
    """The other 403: DNSE does not take the token any more, so nothing goes out before a new code."""

    def refuse(request: httpx.Request) -> httpx.Response | None:
        return error("unauthorized") if request.method == method else None

    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            await submit(service, order("open"))
            venue.answer = refuse
            call = (
                submit(service, order("refused"))
                if method == "POST"
                else service.cancel(accounts.sandbox, "open")
            )
            assert await outcome(call) == "CONNECTOR_AUTH_REQUIRED"
            venue.answer = lambda _request: None
            sent = len(venue.requests)
            assert await outcome(submit(service, order("next"))) == "CONNECTOR_AUTH_REQUIRED"
            assert len(venue.requests) == sent

    accounts = Accounts(tmp_path)
    venue = accounts.venue
    run(work())
    assert venue.mock.emails_sent == 0


# --------------------------------------- LSO-R8: a cancel only for an open order that is still the same

OPEN = ("Pending", "PendingNew", "New", "PartiallyFilled")
CHANGES: dict[str, dict[str, Any]] = {
    "symbol": {"symbol": "FPT"},
    "side": {"side": "NS"},
    "quantity": {"quantity": 300},
    "price": {"price": 24900},
    "symbol-and-quantity": {"symbol": "FPT", "quantity": 300},
}


async def _cancel_17(accounts: Accounts, row: dict[str, Any], new_process: bool) -> str:
    """This home's order 17 is ``row`` at DNSE now; how its cancel ends."""
    accounts.venue.mock._next_order = 17
    service = accounts.process()
    await accounts.sign_in(service)
    assert (await submit(service, ORDER))["venue_order_id"] == "17"
    accounts.venue.mock._orders["17"].update(row)
    if new_process:
        await service.aclose()
        service = accounts.process()
    try:
        return await outcome(service.cancel(accounts.sandbox, ORDER.client_order_id))
    finally:
        await service.aclose()


PROCESS = pytest.mark.parametrize("new_process", [False, True], ids=["one-process", "a-new-one"])


@PROCESS
@pytest.mark.parametrize("status", testing.VENUE_STATUSES)
def test_r8_a_cancel_is_sent_for_an_open_order_only(
    tmp_path: Path, status: str, new_process: bool
) -> None:
    accounts = Accounts(tmp_path)
    ended = asyncio.run(_cancel_17(accounts, {"orderStatus": status}, new_process))
    cancels = accounts.venue.writes("DELETE")
    if status in OPEN:
        assert ended == "ok"
        assert [r.url.path for r in cancels] == ["/accounts/0000000001/orders/17"]
    else:
        assert (ended, cancels) == ("ORDER_UNKNOWN", [])


@PROCESS
@pytest.mark.parametrize("change", CHANGES)
def test_r8_no_cancel_when_the_number_is_another_order_now(
    tmp_path: Path, change: str, new_process: bool
) -> None:
    accounts = Accounts(tmp_path)
    row = {"orderStatus": "New", **CHANGES[change]}
    assert asyncio.run(_cancel_17(accounts, row, new_process)) == "ORDER_UNKNOWN"
    assert accounts.venue.writes("DELETE") == []


def test_r8_no_cancel_for_an_order_of_somebody_else(tmp_path: Path) -> None:
    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            number = accounts.venue.order(filled=False)
            (listed,) = await service.open_orders(accounts.sandbox)
            for name in ("never-sent", number, listed["client_order_id"]):
                assert await outcome(service.cancel(accounts.sandbox, name)) == "ORDER_UNKNOWN"

    accounts = Accounts(tmp_path)
    run(work())
    assert accounts.venue.writes("DELETE") == []


def test_r8_drawn_orders_in_drawn_states(tmp_path: Path) -> None:
    rng = random.Random(SEED)
    ends = set()

    async def work() -> None:
        for accounts, cases in homes(tmp_path, 25):
            venue, sent = accounts.venue, 0
            service = accounts.process()
            await accounts.sign_in(service)
            for case in cases:
                drawn = draw(rng, f"case{case}")
                ack = await submit(service, drawn)
                row = venue.mock._orders[ack["venue_order_id"]]
                row["orderStatus"] = rng.choice([*OPEN, *testing.VENUE_STATUSES])
                changes = {
                    "symbol": rng.choice([s for s in SYMBOLS if s != drawn.symbol]),
                    "side": "NS" if row["side"] == "NB" else "NB",
                    "quantity": row["quantity"] + 100 * rng.randint(1, 9),
                    "price": row["price"] + 100 * rng.randint(1, 9),
                }
                changed = rng.sample(list(changes), rng.choice([0, 0, 1, 2]))
                row.update({name: changes[name] for name in changed})
                if rng.random() < 0.2:
                    await service.aclose()
                    service = accounts.process()
                good = row["orderStatus"] in OPEN and not changed
                ended = await outcome(service.cancel(accounts.sandbox, drawn.client_order_id))
                sent += good
                ends.add(ended)
                assert ended == ("ok" if good else "ORDER_UNKNOWN"), (case, row)
                assert len(venue.writes("DELETE")) == sent, (case, row)
            await service.aclose()

    run(work())
    assert ends == {"ok", "ORDER_UNKNOWN"}


# --------------------------------------------- LSO-R9: no order and no cancel without a valid token

LIFE = timedelta(hours=8)


async def _at_age(accounts: Accounts, age: timedelta, call: str, new_process: bool) -> str | None:
    """An order or a cancel with a token of that age: ``None`` when it went out, else the step."""
    venue, service = accounts.venue, accounts.process()
    await accounts.sign_in(service)
    await submit(service, order("open"))
    venue.requests.clear()
    venue.mock.clock.advance(age)
    if new_process:
        await service.aclose()
        service = accounts.process()
    try:
        await (
            submit(service, order("new"))
            if call == "submit"
            else service.cancel(accounts.sandbox, "open")
        )
    except AuthRequired as refused:
        assert venue.requests == []
        assert set(service.send_journal(accounts.sandbox).read()) == {"open"}
        return str(refused.details["step"]["id"])
    finally:
        await service.aclose()
    assert len(venue.writes("POST" if call == "submit" else "DELETE")) == 1
    return None


@pytest.mark.parametrize("call", ["submit", "cancel"])
@pytest.mark.parametrize(
    ("age", "step"),
    [
        (LIFE - timedelta(minutes=1), None),
        (LIFE - timedelta(seconds=1), None),
        (LIFE, "otp"),
        (LIFE + timedelta(minutes=1), "otp"),
    ],
    ids=str,
)
def test_r9_a_token_of_almost_8_hours_and_of_8_hours(
    tmp_path: Path, age: timedelta, step: str | None, call: str
) -> None:
    assert asyncio.run(_at_age(Accounts(tmp_path), age, call, False)) == step


def test_r9_drawn_ages(tmp_path: Path) -> None:
    """A new process has no key in memory, so it starts with the key that vth stored, then the code."""
    rng = random.Random(SEED)

    async def work() -> None:
        for case in range(CASES):
            age = timedelta(seconds=rng.choice([rng.randint(0, 57600), 28800 + rng.randint(-5, 5)]))
            call, new_process = rng.choice(["submit", "cancel"]), rng.random() < 0.3
            step = await _at_age(Accounts(tmp_path / f"home{case}"), age, call, new_process)
            wanted = "credentials" if new_process else "otp"
            assert step == (None if age < LIFE else wanted), (case, age, call, new_process)

    run(work())


@pytest.mark.parametrize("call", ["submit", "cancel"])
def test_r9_an_account_that_never_gave_a_code_sends_nothing(tmp_path: Path, call: str) -> None:
    """Also one that version 2.0.0 signed in with the key: it stays, and is asked for the code."""

    async def make(service: ConnectorService) -> str:
        if call == "submit":
            return await outcome(submit(service, ORDER))
        return await outcome(service.cancel(accounts.sandbox, ORDER.client_order_id))

    async def work() -> None:
        accounts.signed_in_with_part_one()
        async with accounts.process() as service:
            assert await make(service) == "CONNECTOR_AUTH_REQUIRED"
            assert accounts.venue.requests == []
            assert service.send_journal(accounts.sandbox).read() == {}
            step = (await service.auth(accounts.sandbox, {}))["step"]  # the key that vth stored
            assert step["id"] == "otp"
            assert await make(service) == "CONNECTOR_AUTH_REQUIRED"
            assert [r.url.path for r in accounts.venue.requests] == ["/accounts"]
            assert (await service.auth(accounts.sandbox, dict(CODE)))["authenticated"]
            await submit(service, ORDER)
        assert len(accounts.venue.writes("POST")) == 1

    accounts = Accounts(tmp_path)
    run(work())
    assert accounts.venue.mock.emails_sent == 0  # vth never asks DNSE to send a code by itself


# ------------------------------------------------------------------ LSO-R10: each fill once


class Partly:
    """Fills an order at DNSE in parts. ``listed`` says whether DNSE lists the executions, which only its
    document has. The accounts of its tests have ``prices=True``: vth books no fill without a price."""

    def __init__(self, accounts: Accounts, listed: bool) -> None:
        self.mock = accounts.venue.mock
        assert not self.mock.as_seen
        if listed:
            accounts.venue.answer = self._executions

    def _executions(self, request: httpx.Request) -> httpx.Response | None:
        _, found, number = request.url.path.partition("/executions/")
        return self.mock._executions_reply(number) if found else None

    def fill(self, number: str, size: int) -> None:
        row, mock = self.mock._orders[number], self.mock
        mock._sequence += 1
        total, at = row["fillQuantity"] + size, mock._stamp(mock._sequence)
        row.update(
            orderStatus="Filled" if total == row["quantity"] else "PartiallyFilled",
            fillQuantity=total, leaveQuantity=row["quantity"] - total,
            averagePrice=row["price"], modifiedDate=at,
        )  # fmt: skip
        report = dict(testing.fixture("execution")["response"]["body"]["reports"][0])
        report.update(
            lastQuantity=size, fillQuantity=total, lastPrice=row["price"],
            averagePrice=row["price"], createdDate=at, modifiedDate=at,
        )  # fmt: skip
        mock._executions.setdefault(number, []).append(report)

    def cancel_the_rest(self, number: str) -> None:
        row = self.mock._orders[number]
        row.update(orderStatus="Canceled", leaveQuantity=0, modifiedDate=self.mock._stamp())


def _fills(service: ConnectorService) -> list[dict[str, Any]]:
    fills, unreadable = service.fill_journal(Accounts.sandbox).read()
    assert unreadable == 0
    return fills


def _journal(service: ConnectorService) -> dict[str, int]:
    """The shares that vth booked for each order."""
    booked: dict[str, int] = {}
    for fill in _fills(service):
        name = fill["client_order_id"]
        booked[name] = booked.get(name, 0) + int(Decimal(fill["qty"]))
    return booked


LISTED = pytest.mark.parametrize("listed", [False, True], ids=["no-executions", "executions"])


@LISTED
def test_r10_drawn_parts_add_up_to_what_dnse_filled(tmp_path: Path, listed: bool) -> None:
    """The fills are read at drawn moments, by the process that sent the order and by later ones."""
    rng = random.Random(SEED)

    async def work() -> None:
        for accounts, cases in homes(tmp_path, 5, prices=True):
            dnse, filled = Partly(accounts, listed), {}
            service = accounts.process()
            await accounts.sign_in(service)
            for case in cases:
                parts = [100 * rng.randint(1, 9) for _ in range(rng.randint(1, 4))]
                drawn = draw(rng, f"case{case}", qty=Decimal(sum(parts)))
                number = (await submit(service, drawn))["venue_order_id"]
                last = len(parts) - (rng.random() < 0.3)  # the rest is cancelled
                for part in parts[:last]:
                    dnse.fill(number, part)
                    if rng.random() < 0.3:
                        await service.fills(accounts.sandbox, None)
                    if rng.random() < 0.1:
                        await service.aclose()
                        service = accounts.process()
                if last < len(parts):
                    dnse.cancel_the_rest(number)
                if last:
                    filled[drawn.client_order_id] = sum(parts[:last])
                await service.fills(accounts.sandbox, None)
                assert _journal(service) == filled, case
            await service.aclose()

    run(work())


@LISTED
def test_r10_drawn_parts_add_up_with_the_stream(tmp_path: Path, listed: bool) -> None:
    """Each part comes with an order message that has the total so far, some of them twice. Nothing but
    the stream makes the core read the fills."""
    rng = random.Random(SEED)

    async def short(seconds: float) -> None:
        await asyncio.sleep(0.001 if seconds <= 1.0 else 3600)

    async def one_home(accounts: Accounts, cases: range) -> None:
        dnse, filled, line = Partly(accounts, listed), {}, Line(GUIDE_WELCOME, GUIDE_SIGNED_IN)
        updates: list[stream.WatchUpdate] = []

        async def here(_url: str) -> Line:
            return line

        async with accounts.process() as service:
            await accounts.sign_in(service)
            ref = AccountRef.parse(accounts.sandbox)
            watching = asyncio.create_task(
                stream.watch(service, ref, updates.append, (), open_socket=here, sleep=short)
            )
            for case in cases:
                parts = [100 * rng.randint(1, 9) for _ in range(rng.randint(1, 4))]
                drawn = draw(rng, f"case{case}", qty=Decimal(sum(parts)))
                number = (await submit(service, drawn))["venue_order_id"]
                for part in parts:
                    dnse.fill(number, part)
                    for _ in range(rng.choice([1, 1, 2])):
                        line.say(order_message(accounts.venue.mock.order(number)["fillQuantity"]))
                    if rng.random() < 0.3:
                        await asyncio.sleep(0.002)
                filled[drawn.client_order_id] = sum(parts)

            def shown() -> list[str]:
                return [fill["fill_id"] for update in updates for fill in update.fills or []]

            async with asyncio.timeout(30):
                while _journal(service) != filled or len(shown()) < len(_fills(service)):
                    assert not watching.done()
                    await asyncio.sleep(0.005)
            reads = len(updates)
            line.say(order_message(300))  # one more message is one more read and no more shares
            async with asyncio.timeout(30):
                while len(updates) == reads:
                    await asyncio.sleep(0.005)
            await stream.close_all(service)
            await watching
            assert _journal(service) == filled
            assert sorted(shown()) == sorted(fill["fill_id"] for fill in _fills(service))

    async def work() -> None:
        for accounts, cases in homes(tmp_path, 5, prices=True):
            await one_home(accounts, cases)

    run(work())


# --------------------------------------------------------------- LSO-R11: four writes and no other

ACCOUNT = "/accounts/0000000001"
NEVER = [
    ("PUT", f"{ACCOUNT}/orders/1001"),
    ("PATCH", f"{ACCOUNT}/orders/1001"),
    ("POST", f"{ACCOUNT}/orders/1001"),
    ("DELETE", f"{ACCOUNT}/orders"),
    ("POST", f"{ACCOUNT}/positions/1001/close"),
    ("POST", f"{ACCOUNT}/positions/1001/reverse"),
    ("POST", f"{ACCOUNT}/positions/1001/pnl-configs"),
    ("POST", f"{ACCOUNT}/pnl-configs"),
    ("PUT", f"{ACCOUNT}/pnl-configs"),
    ("DELETE", f"{ACCOUNT}/pnl-configs"),
    ("POST", f"{ACCOUNT}/conditional-orders"),
    ("POST", f"{ACCOUNT}/loan-packages"),
    ("POST", "/registration/trading-token/refresh"),
]


def test_r11_the_four_writes() -> None:
    async def work() -> None:
        connector = venue.connector()
        await connector.connect()
        for inputs in (FIELDS, {"otp_type": "email_otp"}, CODE):
            await connector.auth(dict(inputs))
        await connector.submit(ORDER)
        await connector.cancel(ORDER.client_order_id)

    venue = Venue(Side.SANDBOX)
    run(work())
    writes = [(r.method, r.url.host, r.url.path) for r in venue.requests if r.method != "GET"]
    assert writes == [
        ("POST", HOST, "/registration/send-email-otp"),
        ("POST", HOST, "/registration/trading-token"),
        ("POST", HOST, f"{ACCOUNT}/orders"),
        ("DELETE", HOST, f"{ACCOUNT}/orders/1001"),
    ]


@pytest.mark.parametrize("trading", [False, True], ids=["no-token", "token"])
@pytest.mark.parametrize(("method", "path"), NEVER)
def test_r11_another_write_is_refused(method: str, path: str, trading: bool) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.requests.clear()
        with pytest.raises(AccountHalted) as refused:
            await connector._call(method, path, body={}, trading=trading)
        assert refused.value.details["reason"] == ORDERS_REFUSED

    venue = Venue(Side.SANDBOX)
    run(work())
    assert venue.requests == []


# ---------------------------------------------------------- DNO-R1: both reads describe the same order

GONE = object()
#: What the user is told; the field that does not fit stands between the brackets.
NOT_THE_SAME = re.compile(
    r"DNSE's two answers about one order of account '[^']+' do not describe the same order "
    r"\(the (?P<what>[a-z ]+) differs\)\. Nothing was stored\. Read the fills again\."
)


class SecondRead:
    """DNSE's second answer about an order, its executions or its detail, with ``changes`` in it.

    With ``listed`` every answer has the form of DNSE's document, the only one that lists executions."""

    def __init__(self, venue: Venue, listed: bool) -> None:
        self.mock, self.listed = venue.mock, listed
        self.mock.as_seen = self.mock.as_seen and not listed
        self.changes: dict[str, Any] = {}
        venue.answer = self._answer

    def _answer(self, request: httpx.Request) -> httpx.Response | None:
        found = re.fullmatch(r"/accounts/[^/]+/(executions|orders)/([^/]+)", request.url.path)
        if found is None or request.method != "GET":
            return None
        kind, number = found.groups()
        if kind == "executions" and not self.listed:
            return None  # the stand-in answers as DNSE's sandbox does: 404
        listed = kind == "executions"
        said = (self.mock._executions_reply if listed else self.mock._order_detail_reply)(number)
        fields = {**said.json(), **self.changes}
        fields = {name: value for name, value in fields.items() if value is not GONE}
        return httpx.Response(200, json=fields, headers=said.headers)


def _another_order(rng: random.Random, row: dict[str, Any]) -> dict[str, Any]:
    """One to five of the number, symbol, side, quantity and price of ``row``, each another one."""
    others = {
        "id": row["id"] + rng.randint(1, 9),
        "symbol": rng.choice([s for s in SYMBOLS if s != row["symbol"]]),
        "side": "NS" if row["side"] == "NB" else "NB",
        "quantity": row["quantity"] + 100 * rng.randint(1, 9),
        "price": row["price"] + 100 * rng.randint(1, 9),
    }
    return {name: others[name] for name in rng.sample(list(others), rng.randint(1, 5))}


def _written_otherwise(rng: random.Random, row: dict[str, Any]) -> dict[str, Any]:
    """The same order with its number and its amounts written in another way."""

    def written(value: int) -> Any:
        return rng.choice([value, float(value), str(value), f"{value}.00"])

    number = rng.choice([row["id"], str(row["id"])])
    return {"id": number, "quantity": written(row["quantity"]), "price": written(row["price"])}


async def _read(connector: Any, cursor: str | None = None) -> tuple[str, Any]:
    """The next read of the fills: ``ok`` and the page, or how it ended and the error."""
    try:
        return "ok", await connector.fills_since(cursor)
    except Exception as error:  # an error without a code is a wrong end too
        return getattr(error, "code", type(error).__name__), error


async def _fits(connector: Any, cursor: str | None = None) -> Any:
    """The next read of the fills gives a page."""
    ended, page = await _read(connector, cursor)
    assert ended == "ok", page
    return page


async def _differs(connector: Any, cursor: str | None = None) -> str:
    """The next read of the fills gives no page; what differs."""
    ended, error = await _read(connector, cursor)
    assert ended == "VENUE_UNAVAILABLE", error
    said = NOT_THE_SAME.fullmatch(str(error))
    assert said is not None, str(error)
    return said["what"]


@LISTED
def test_reads_describe_same_order(listed: bool) -> None:
    """The example of the rule, then drawn orders. A second answer about another order: no page. One
    about the same order, from the same cursor: its fill, once."""
    rng = random.Random(SEED)

    async def one(connector: Any, case: int, sent: OrderRequest, wrong: dict[str, Any]) -> None:
        number = (await connector.submit(sent)).venue_order_id
        venue.mock.fill(number)
        row, second.changes = venue.mock.order(number), wrong
        assert await _differs(connector) in ("number", "symbol", "side", "quantity", "price"), case
        second.changes = _written_otherwise(rng, row)
        page = await _fits(connector)
        assert [(f.client_order_id, f.symbol, f.side, f.qty) for f in page.fills] == [
            (sent.client_order_id, sent.symbol, sent.side, sent.qty)
        ], (case, second.changes)
        assert (await _fits(connector, page.cursor)).fills == (), case
        venue.mock._orders.clear()
        venue.mock._executions.clear()

    async def work() -> None:
        connector = await venue.signed_in()
        example = {"symbol": "HPG", "side": "NS", "quantity": 300, "price": 26000}
        await one(connector, -1, ORDER, example)
        for case in range(CASES):
            drawn = draw(rng, f"case{case}")
            row = {"id": venue.mock._next_order, "symbol": drawn.symbol, "side": "NB",
                   "quantity": int(drawn.qty), "price": int(_price(drawn))}  # fmt: skip
            row["side"] = "NB" if drawn.side is Way.BUY else "NS"
            await one(connector, case, drawn, _another_order(rng, row))

    venue = Venue(Side.SANDBOX)
    second = SecondRead(venue, listed)
    run(work())


READS = pytest.mark.parametrize(
    ("side", "listed"),
    [(Side.SANDBOX, True), (Side.SANDBOX, False), (Side.LIVE, True)],
    ids=["sandbox-executions", "sandbox-detail", "live"],
)


@READS
@pytest.mark.parametrize(
    ("field", "name", "values"),
    [
        ("id", "number", (1002, "1002", "", None, GONE)),
        ("symbol", "symbol", ("HPG", "acb", "", None, GONE)),
        ("side", "side", ("NS", "BUY", None, GONE)),
        ("quantity", "quantity", (300, 99.99, 0, "x", "NaN", True, None, GONE)),
        ("price", "price", (26000, 22999.99, 23, 0, "x", "NaN", True, None, GONE)),
    ],
    ids=["number", "symbol", "side", "quantity", "price"],
)
def test_dno_r1_one_field_alone_stops_the_read(
    side: Side, listed: bool, field: str, name: str, values: tuple[Any, ...]
) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.order()  # BUY 100 ACB at 23,000
        for value in values:
            second.changes = {field: value}
            assert await _differs(connector) == name, value
        second.changes = {}
        assert len((await _fits(connector)).fills) == 1

    venue = Venue(side)
    second = SecondRead(venue, listed)
    run(work())


@READS
def test_dno_r1_a_price_that_neither_read_has_is_equal(side: Side, listed: bool) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.mock._orders[venue.order()].update(orderType="MTL", price=None)
        for price in (None, GONE):
            second.changes = {"price": price}
            assert len((await _fits(connector)).fills) == 1
        for price in (23000, 0):
            second.changes = {"price": price}
            assert await _differs(connector) == "price"

    venue = Venue(side)
    second = SecondRead(venue, listed)
    run(work())


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE], ids=["sandbox", "live"])
def test_dno_r1_a_second_answer_that_is_no_object_stops_the_read(side: Side) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.order()
        for content in ("null", "[]", '"x"', "5", "<html>", ""):
            reply = httpx.Response(200, content=content.encode())
            venue.answer = lambda r, said=reply: said if "/executions/" in r.url.path else None
            ended, said = await _read(connector)
            assert ended == "VENUE_UNAVAILABLE", (content, said)
            assert "(the second one is not an order). Nothing was stored." in str(said), content
        venue.answer = lambda _request: None
        assert len((await _fits(connector)).fills) == 1

    venue = Venue(side)
    run(work())


@LISTED
def test_dno_r1_a_read_that_does_not_fit_stores_nothing(tmp_path: Path, listed: bool) -> None:
    """Through the service: an error, and the fill journal stays. The next read, from the same cursor,
    fits and its fill is stored once."""

    async def filled(service: ConnectorService, name: str) -> None:
        accounts.venue.mock.clock.advance(timedelta(minutes=1))
        accounts.venue.mock.fill((await submit(service, order(name)))["venue_order_id"])

    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            await filled(service, "c-1")
            cursor = (await service.fills(accounts.sandbox, None))["cursor"]
            await filled(service, "c-2")
            for second.changes in (
                {"symbol": "HPG", "side": "NS", "quantity": 300, "price": 26000},
                {"createdDate": _created(accounts.venue, "1002", 2)},  # as it is shipped
            ):
                for start in (cursor, None):
                    ended = await outcome(service.fills(accounts.sandbox, start))
                    assert ended == "VENUE_UNAVAILABLE", second.changes
                    assert _journal(service) == {"c-1": 100}
            second.changes = {}
            page = await service.fills(accounts.sandbox, cursor)
            assert [fill["client_order_id"] for fill in page["fills"]] == ["c-2"]
        async with accounts.process() as service:
            for start in (cursor, None):
                await service.fills(accounts.sandbox, start)
            assert _journal(service) == {"c-1": 100, "c-2": 100}
            assert len(_fills(service)) == 2

    accounts = Accounts(tmp_path, prices=True)  # vth stores a fill only with its price
    second = SecondRead(accounts.venue, listed)
    run(work())


# ------------------------------------- DNO-R2: the creation time decides only where it was checked


def _created(venue: Venue, number: str, seconds: float) -> str:
    """The creation time of an order of the book, moved by ``seconds``."""
    at = datetime.fromisoformat(venue.mock.order(number)["createdDate"])
    moved = at + timedelta(seconds=seconds)
    return moved.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _lines(caplog: pytest.LogCaptureFixture) -> list[dict[str, str]]:
    """The lines about a creation time, each as its fields."""
    found = [r for r in caplog.records if "created_date" in r.getMessage()]
    assert all(record.levelno == logging.WARNING for record in found)
    return [dict(part.split("=") for part in r.getMessage().split(" ")) for r in found]


def _line(side: Side, listed: bool, apart: str) -> dict[str, str]:
    return {
        "event": "dnse_created_date_differs",
        "connector": Venue(side).cls.id,
        "environment": "live" if side is Side.LIVE else "sandbox",
        "read": "executions" if listed else "detail",
        "apart": apart,
        "orders": "1",
    }


@READS
@pytest.mark.parametrize("checked", [False, True], ids=["before-the-gate", "after-the-gate"])
def test_created_date_decides_only_where_checked(
    side: Side,
    listed: bool,
    checked: bool,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The content fits in every row. As it is shipped, the time decides on the sandbox alone."""
    assert base._TIME_DECIDES == {Environment.SANDBOX}
    monkeypatch.setattr(
        base, "_TIME_DECIDES", frozenset({Environment.SANDBOX} if checked else set())
    )

    async def work() -> None:
        connector = await venue.signed_in()
        number = venue.order()
        for seconds, apart in (
            (0, None),
            (0.4, None),
            (-0.4, None),
            (1, None),
            (-1, None),
            (1.000001, "under_1m"),
            (2, "under_1m"),
            (-2, "under_1m"),
            (60, "under_1h"),
            (7200, "same_day"),
            (-7200, "same_day"),
            (14 * 3600, "other_day"),
        ):
            caplog.clear()
            second.changes = {"createdDate": _created(venue, number, seconds)}
            if apart and checked and side is Side.SANDBOX:
                assert await _differs(connector) == "creation time", seconds
                assert _lines(caplog) == [], seconds
            else:
                assert len((await _fits(connector)).fills) == 1, seconds
                wanted = [_line(side, listed, apart)] if apart else []
                assert _lines(caplog) == wanted, seconds
        caplog.clear()
        for missing in (GONE, None, "", "today", 5):
            second.changes = {"createdDate": missing}
            assert len((await _fits(connector)).fills) == 1, missing
        assert _lines(caplog) == []

    venue = Venue(side)
    second = SecondRead(venue, listed)
    run(work())


def test_dno_r2_the_line_is_there_when_a_later_order_of_the_read_does_not_fit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Two orders of one live read: the creation time of the first differs, the symbol of the second
    does. The read ends with an error, and the line about the first is in the log."""

    def answer(request: httpx.Request) -> httpx.Response | None:
        second.changes = changes.get(request.url.path.rpartition("/")[2], {})
        return second._answer(request)

    async def work() -> None:
        connector = await venue.signed_in()
        first, later = venue.order(), venue.order()
        changes[first] = {"createdDate": _created(venue, first, 2)}
        changes[later] = {"symbol": "HPG"}
        assert await _differs(connector) == "symbol"
        assert _lines(caplog) == [_line(Side.LIVE, True, "under_1m")]

    venue, changes = Venue(Side.LIVE), {}  # type: tuple[Venue, dict[str, dict[str, Any]]]
    second = SecondRead(venue, True)
    venue.answer = answer
    run(work())


def test_live_time_never_stops_a_read(caplog: pytest.LogCaptureFixture) -> None:
    """With the constant as it is shipped: drawn differences up to 400 days, and no time at all."""
    assert Environment.LIVE not in base._TIME_DECIDES
    rng = random.Random(SEED)

    async def work() -> None:
        connector = await venue.signed_in()
        number = venue.order()
        drawn = [rng.choice([-1, 1]) * 10 ** rng.uniform(-1, 7.5) for _ in range(CASES)]
        for value in (
            *(_created(venue, number, s) for s in drawn),
            None,
            GONE,
            "",
            "0001-01-01T00:00:00+14:00",
        ):
            second.changes = {"createdDate": value}
            assert len((await _fits(connector)).fills) == 1, value
        assert len(_lines(caplog)) == sum(abs(seconds) > 1 for seconds in drawn)

    venue = Venue(Side.LIVE)
    second = SecondRead(venue, True)
    run(work())


# --------------------------- DNO-R3: an order without an answer is looked for 5 minutes from its send


def test_find_order_has_an_upper_time_limit() -> None:
    """Drawn creation times and clocks of DNSE. ``ahead`` is how far its clock is ahead of ours."""
    rng = random.Random(SEED)
    venue, ahead = Venue(Side.SANDBOX), timedelta(0)
    sent_at = venue.mock.clock()  # 10:00:00 at DNSE

    def answer(request: httpx.Request) -> httpx.Response:
        said = venue.mock.handler(request)
        said.headers["date"] = format_datetime(sent_at + ahead, usegmt=True)
        return said

    async def found(connector: Any, seconds: float, number: str) -> bool:
        at = sent_at + timedelta(seconds=seconds)
        venue.mock._orders[number]["createdDate"] = at.isoformat().replace("+00:00", "Z")
        lost = order("lost", limit_price=Decimal(23000))
        state = await connector.find_order(lost, sent_at)
        assert state is None or (state.client_order_id, state.venue_order_id) == ("lost", number)
        return state is not None

    async def work() -> None:
        nonlocal ahead
        connector = await venue.signed_in()
        venue.answer = answer
        number = venue.order(filled=False)
        for minutes, seconds, wanted in (
            (0, 299, True),
            (0, 300, True),
            (0, 301, False),
            (0, 3 * 3600, False),
            (4, 480, True),
            (4, 540, True),
            (4, 541, False),
            (-4, 300, True),
            (-4, 301, False),
        ):
            ahead = timedelta(minutes=minutes)
            assert await found(connector, seconds, number) is wanted, (minutes, seconds)
        for case in range(CASES):
            away = rng.randint(-300, 300)
            ahead = timedelta(seconds=away)
            first, last = min(0, away), 300 + max(0, away)
            seconds = rng.choice([rng.randint(-400, 800), first, first - 1, last, last + 1])
            assert await found(connector, seconds, number) is (first <= seconds <= last), (
                case,
                away,
                seconds,
            )

    run(work())


def test_dno_r3_through_the_service_an_order_is_looked_for_5_minutes(tmp_path: Path) -> None:
    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            venue.answer = lost
            assert await outcome(submit(service, ORDER)) == "VENUE_UNAVAILABLE"
            venue.answer = lambda _request: None
            (row,) = venue.mock._orders.values()
            sent = str(row["id"])
            at_4_59, at_3_hours = (_created(venue, sent, s) for s in (299, 3 * 3600))
            row["createdDate"] = at_4_59
            state = await service.find_order(accounts.sandbox, ORDER.client_order_id)
            assert state is not None and state["venue_order_id"] == sent
            row["createdDate"] = at_3_hours
            assert await service.find_order(accounts.sandbox, ORDER.client_order_id) is None

    def lost(request: httpx.Request) -> httpx.Response:
        said = venue.mock.handler(request)
        if request.method == "POST" and request.url.path.endswith("/orders"):
            raise httpx.ReadTimeout("no answer", request=request)
        return said

    accounts = Accounts(tmp_path)
    venue = accounts.venue
    run(work())


# -------------------------- DNO-R7 to DNO-R9: an order and a cancel are checked before they are sent

ACCOUNTS, LIST, BAND, PACKAGES = "/accounts", "/market/instruments", "/secdef", "/loan-packages"
CASH, MARGIN = {"id": 5757, "initialRate": 1}, {"id": 1775, "initialRate": 0.5}
#: How a read that DNSE answers so ends; a 404 has a meaning of its own for two of the four reads.
ENDS = {
    "unavailable": "VENUE_UNAVAILABLE",
    "rate_limited": "CONNECTOR_RATE_LIMITED",
    "quota_used_up": "CONNECTOR_RATE_LIMITED",
    "unauthorized": "CONNECTOR_AUTH_FAILED",
    "not_found": "CONNECTOR_CONFIG",
}


class Market:
    """What DNSE answers to the reads of an order. As it starts, DNSE lists every share, 25,000 VND is
    in the price band and there is a cash package."""

    def __init__(self, venue: Venue) -> None:
        self.listed = True
        self.band: dict[str, Any] | None = {"floorPrice": 20, "ceilingPrice": 30, "basicPrice": 25}
        self.packages: list[dict[str, Any]] = [MARGIN, CASH]
        #: The recorded error that a read gets, by the end of its address.
        self.fails: dict[str, str] = {}
        venue.answer = self._answer

    def _answer(self, request: httpx.Request) -> httpx.Response | None:
        path, symbol = request.url.path, request.url.params.get("symbol")
        for end, name in self.fails.items():
            if request.method == "GET" and path.endswith(end):
                return error(name)
        if path == LIST:
            row = {"symbol": symbol, "marketId": "STO", "securityGroupId": "ST"}
            rows = [row] if symbol in SYMBOLS else []
            said: Any = {"data": rows, "total": len(rows)}
            return httpx.Response(200, json=said) if self.listed else error("not_found")
        if path.endswith(BAND):
            said = {"symbol": path.split("/")[2], "boardId": "G1", **(self.band or {})}
            return error("not_found") if self.band is None else httpx.Response(200, json=[said])
        if path.endswith(PACKAGES):
            return httpx.Response(200, json={"loanPackages": self.packages})
        return None

    def draw(self, rng: random.Random, price: Decimal) -> None:
        """Another day at DNSE: the band is drawn around ``price``, and one read may fail."""
        floor = price + rng.choice((-5000, -5000, -100, 0, 0, 100))
        ceiling = max(floor, price + rng.choice((5000, 5000, 100, 0, 0, -100)))
        self.listed = rng.random() < 0.7
        self.band = {
            "floorPrice": str(floor / 1000),
            "ceilingPrice": str(ceiling / 1000),
            "basicPrice": str((floor + ceiling) / 2000),
            "securityStatus": rng.choice(["NO_HALT"] * 9 + ["HALT"]),
            "symbolTradingSanctionStatusCode": rng.choice(["NRM"] * 8 + ["SUS", "DTL"]),
        }
        if rng.random() < 0.2:
            self.band = rng.choice([None, {}, {**self.band, "ceilingPrice": None}])
        self.packages = rng.choice([[MARGIN, CASH], [CASH], [CASH], [MARGIN], []])
        self.fails = {}
        if rng.random() < 0.2:
            read = rng.choice((ACCOUNTS, LIST, BAND, PACKAGES))
            self.fails[read] = rng.choice(list(ENDS))

    def ends(self, request: OrderRequest, package: str | None) -> str:
        """How an order with a new id ends, as DNSE's rules say; written apart from the connector."""

        def wrong(read: str, *means_none: str) -> str | None:
            name = self.fails.get(read)
            return None if name is None or name in means_none else ENDS[name]

        price, band = request.limit_price, self.band or {}
        if request.reduce_only or price is None or request.type is not OrderType.LIMIT:
            return "ORDER_CONSTRAINT"
        if request.tif is not TimeInForce.DAY:
            return "ORDER_CONSTRAINT"
        if ended := wrong(LIST, "not_found"):
            return ended
        if request.qty % 100 or price % 100:
            return "ORDER_CONSTRAINT"
        if ended := wrong(BAND, "not_found"):
            return ended
        limits = [band.get(name) for name in ("floorPrice", "ceilingPrice", "basicPrice")]
        if BAND not in self.fails and None not in limits:
            if "HALT" in band.values() or {"SUS", "DTL"} & set(band.values()):
                return "CONNECTOR_HALTED"
            if not Decimal(str(limits[0])) * 1000 <= price <= Decimal(str(limits[1])) * 1000:
                return "ORDER_REJECTED"
        if ended := wrong(ACCOUNTS):
            return ended
        if package is not None:
            return "ok" if package.isdigit() else "CONNECTOR_CONFIG"
        return wrong(PACKAGES) or ("ok" if CASH in self.packages else "CONNECTOR_CONFIG")


async def _said(call: Callable[[], Awaitable[Any]]) -> tuple[str, str, Any]:
    """How a call ended: ``ok``, or the code, the words and the details of its refusal."""
    try:
        await call()
    except ConnectorError as refused:
        return refused.code, str(refused), refused.details
    except Exception as wrong:  # an error without a code is a wrong end too
        return type(wrong).__name__, str(wrong), None
    return "ok", "", None


def _asked(venue: Venue) -> list[tuple[str, str]]:
    """The method and the address of every request since the last look."""
    seen = [(r.method, str(r.url)) for r in venue.requests]
    venue.requests.clear()
    return seen


async def _next_process(venue: Venue, first: Any, **options: str) -> Any:
    """A connector that goes on with the stored token of ``first``: it has read nothing yet."""
    connector = venue.connector(**options)
    await connector.connect()
    assert connector.restore_session(*first.export_session())
    return connector


def test_the_check_refuses_what_submit_refuses() -> None:
    """Drawn orders, price bands, loan packages, used ids and failing reads. The check of one process and
    the ``submit`` of another end alike: the code, the words, the details and the reads. An order that
    passed its check is sent with one request."""
    rng, names = random.Random(SEED), list(WRONG)
    seen: set[str] = set()

    async def work() -> None:
        first = await venue.signed_in()
        for case in range(CASES):
            drawn, name = draw(rng, f"case{case}"), rng.choice([*names, *[""] * len(names)])
            drawn = WRONG[name][0](rng, drawn) if name else drawn
            package = rng.choice([None, None, None, "5757", "cash"])
            options = {} if package is None else {"loan_package_id": package}
            alone, checks = [await _next_process(venue, first, **options) for _ in range(2)]
            used = rng.choice(["", "", "", "with this content", "with other content"])
            market.draw(rng, drawn.limit_price or Decimal(25000))
            ended = market.ends(drawn, package)
            if used and ended == "ok":
                other = replace(
                    drawn, note="another intent" if used.endswith("other content") else ""
                )
                for connector in (alone, checks):
                    await connector.submit(other)
                ended = "ok" if other == drawn else "ORDER_DUPLICATE"
                market.fails = {read: "unavailable" for read in (ACCOUNTS, LIST, BAND, PACKAGES)}
            repeat = bool(used) and ended == "ok"
            _asked(venue)
            refused = await _said(lambda c=alone, o=drawn: c.submit(o))
            sent = _asked(venue)
            checked = await _said(lambda c=checks, o=drawn: c.check_order(o))
            reads = _asked(venue)
            assert checked == refused, (case, drawn, market.__dict__)
            assert checked[0] == ended, (case, drawn, market.__dict__)
            assert {method for method, _ in reads} <= {"GET"}, case
            assert reads == [request for request in sent if request[0] == "GET"], case
            posts = [request for request in sent if request[0] != "GET"]
            assert len(posts) == (ended == "ok" and not repeat), case
            if ended == "ok":
                assert (await checks.submit(drawn)).duplicate is repeat, case
                assert _asked(venue) == posts, case
            seen.add("repeat" if repeat else ended)

    venue = Venue(Side.SANDBOX)
    market = Market(venue)
    run(work())
    assert seen == {
        "ok", "repeat", "ORDER_DUPLICATE", "ORDER_CONSTRAINT", "ORDER_REJECTED", "CONNECTOR_HALTED",
        *ENDS.values(),
    }  # fmt: skip


#: Each refusal of ``submit``: what makes it, its code, and how many reads come before it.
REFUSALS: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, str], str, int]] = {
    "reduce-only": ({"reduce_only": True}, {}, {}, "ORDER_CONSTRAINT", 0),
    "market": ({"type": OrderType.MARKET, "limit_price": None}, {}, {}, "ORDER_CONSTRAINT", 0),
    "good-till-cancelled": ({"tif": TimeInForce.GTC}, {}, {}, "ORDER_CONSTRAINT", 0),
    "no-such-share": ({"symbol": "VN30F1M"}, {}, {}, "CONNECTOR_CONFIG", 1),
    "150-shares": ({"qty": Decimal(150)}, {}, {}, "ORDER_CONSTRAINT", 1),
    "25050-dong": ({"limit_price": Decimal(25050)}, {}, {}, "ORDER_CONSTRAINT", 1),
    "halted": ({}, {"band": {"floorPrice": 20, "ceilingPrice": 30, "basicPrice": 25,
                             "securityStatus": "HALT"}}, {}, "CONNECTOR_HALTED", 2),
    "above-the-band": ({"limit_price": Decimal(30100)}, {}, {}, "ORDER_REJECTED", 2),
    "below-the-band": ({"limit_price": Decimal(19900)}, {}, {}, "ORDER_REJECTED", 2),
    "no-such-sub-account": ({}, {}, {"account_no": "none"}, "CONNECTOR_CONFIG", 3),
    "package-option": ({}, {}, {"loan_package_id": "cash"}, "CONNECTOR_CONFIG", 3),
    "no-cash-package": ({}, {"packages": [MARGIN]}, {}, "CONNECTOR_CONFIG", 4),
    "package-without-a-number": (
        {}, {"packages": [{"id": "x", "initialRate": 1}]}, {}, "ValueError", 4,
    ),
}  # fmt: skip


@pytest.mark.parametrize("name", REFUSALS)
def test_dno_r7_every_refusal_of_submit_comes_at_the_check(name: str) -> None:
    changes, day, options, code, reads = REFUSALS[name]

    async def work() -> None:
        first = await venue.signed_in()
        for attribute, value in day.items():
            setattr(market, attribute, value)
        said = []
        for call in ("check_order", "submit"):
            connector = await _next_process(venue, first, **options)
            _asked(venue)
            said.append(
                await _said(lambda c=connector, n=call: getattr(c, n)(order("c-1", **changes)))
            )
            assert [method for method, _ in _asked(venue)] == ["GET"] * reads, call
        assert said[0] == said[1]
        assert said[0][0] == code

    venue = Venue(Side.SANDBOX)
    market = Market(venue)
    run(work())


@pytest.mark.parametrize("call", ["check_order", "submit", "check_cancel", "cancel"])
def test_dno_r7_without_a_token_a_check_asks_for_the_code_and_sends_nothing(call: str) -> None:
    async def work() -> None:
        connector = await _next_process(venue, await venue.signed_in())
        venue.mock.clock.advance(LIFE)
        _asked(venue)
        asked = "c-1" if "cancel" in call else ORDER
        assert await outcome(getattr(connector, call)(asked)) == "CONNECTOR_AUTH_REQUIRED"
        assert connector.next_step().id == "otp"

    venue = Venue(Side.SANDBOX)
    run(work())
    assert venue.requests == []


class HandClocks:
    """The two clocks of a connector, moved by hand: the one it tells the time by, and the monotonic one."""

    def __init__(self, patch: pytest.MonkeyPatch, venue: Venue) -> None:
        self.wall, self.ticks = venue.mock.clock, 1000.0
        patch.setattr(base, "time", SimpleNamespace(monotonic=lambda: self.ticks))

    def move(self, wall: float, ticks: float | None = None) -> None:
        """Time goes on by ``wall`` seconds; with ``ticks`` the other clock goes on by another number."""
        self.wall.advance(timedelta(seconds=wall))
        self.ticks += wall if ticks is None else ticks


async def _ends(venue: Venue, call: Awaitable[Any], *methods: str, code: str = "ok") -> None:
    """The call ends so and sends exactly these requests."""
    _asked(venue)
    assert await outcome(call) == code
    assert [method for method, _ in _asked(venue)] == list(methods)


#: The reads of an order in a process that knows the account and the loan package of the symbol.
AGAIN = ("GET", "GET")


def test_submit_uses_only_its_own_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drawn checks and orders of two ids at a time, with time between them, a clock that is set and a
    band that moves. An order whose own latest check passed at most 60 seconds before is one request and
    no read. Every other one is checked again, and sent only when that check passes."""
    rng = random.Random(SEED)
    seen: set[str] = set()
    contents = [ORDER, order("c-1", limit_price=Decimal(27000)), order("c-1", qty=Decimal(200))]

    async def work() -> None:
        first = connector = await venue.signed_in()
        held: dict[str, tuple[OrderRequest, datetime, float]] = {}
        sent: dict[str, OrderRequest] = {}
        names = ["first", "second"]
        for case in range(CASES):
            if case % 100 == 0:  # the token lives 8 hours, and a new process knows no check
                first._session.expires_at = clocks.wall() + LIFE
                connector = await _next_process(venue, first)
                held, sent = {}, {}
            if rng.random() < 0.3:
                assert market.band is not None
                market.band["ceilingPrice"] = rng.choice((26, 30))
            if rng.random() < 0.1:
                clocks.move(rng.choice((-90, -30, -1, 30, 61)), 0)
            clocks.move(rng.choice((0, 0, 0, 1, 29, 30, 59, 60, 60.000001, 61)))
            slot = rng.randrange(2)
            if names[slot] in sent and rng.random() < 0.7:  # most ids are used once
                names[slot] = f"id{case}"
            name = names[slot]
            drawn = replace(rng.choice(contents), client_order_id=name)
            if name in held and rng.random() < 0.7:  # most checks are about the order that follows
                drawn = held[name][0]
            wanted, checks = market.ends(drawn, None), rng.random() < 0.5
            checked = held.pop(name, None)
            _asked(venue)
            ended = await outcome(
                connector.check_order(drawn) if checks else connector.submit(drawn)
            )
            methods = [method for method, _ in _asked(venue)]
            if name in sent:
                assert ended == ("ok" if sent[name] == drawn else "ORDER_DUPLICATE"), case
                assert methods == [], case
                seen.add("used id")
                continue
            if checks:
                assert (ended, set(methods)) == (wanted, {"GET"}), case
                if ended == "ok":
                    held[name] = (drawn, clocks.wall(), clocks.ticks)
                continue
            fresh = False
            if checked is not None:
                age = (clocks.wall() - checked[1]).total_seconds()
                fresh = 0 <= age <= 60 and clocks.ticks - checked[2] <= 60 and checked[0] == drawn
                if checked[0] != drawn:
                    seen.add("other content")
                elif age in (60.0, 60.000001):
                    seen.add(str(age))
            if fresh:
                assert (ended, methods) == ("ok", ["POST"]), (case, drawn, checked)
                seen.add("sent at once" if wanted == "ok" else "the band moved")
            else:
                assert (ended, methods[0]) == (wanted, "GET"), (case, drawn, checked)
                assert methods.count("POST") == (wanted == "ok"), (case, drawn, checked)
                seen.add("checked again")
            if ended == "ok":
                sent[name] = drawn

    venue = Venue(Side.SANDBOX)
    market, clocks = Market(venue), HandClocks(monkeypatch, venue)
    run(work())
    assert seen == {
        "used id", "other content", "60.0", "60.000001", "sent at once", "the band moved", "checked again",
    }  # fmt: skip


@pytest.mark.parametrize(
    ("wall", "ticks", "reads"),
    [
        (0, 0, ()), (59, 59, ()), (60, 60, ()), (60.000001, 60.000001, AGAIN), (61, 61, AGAIN),
        (30, 30, ()), (-1, 0, AGAIN), (-30, 61, AGAIN), (30, 61, AGAIN), (61, 0, AGAIN),
    ],
    ids=str,
)  # fmt: skip
def test_dno_r8_a_check_holds_for_60_seconds_on_both_clocks(
    monkeypatch: pytest.MonkeyPatch, wall: float, ticks: float, reads: tuple[str, ...]
) -> None:
    async def work() -> None:
        connector = await _next_process(venue, await venue.signed_in())
        await _ends(venue, connector.check_order(ORDER), *["GET"] * 4)
        clocks.move(wall, ticks)
        await _ends(venue, connector.submit(ORDER), *reads, "POST")

    venue = Venue(Side.SANDBOX)
    Market(venue)
    clocks = HandClocks(monkeypatch, venue)
    run(work())


def test_dno_r8_an_order_leaves_after_its_own_check_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """The refused case of the rule first: checked at 25,000, sent at 99,000, above the band."""

    async def work() -> None:
        connector = await venue.signed_in()

        async def checked(name: str) -> OrderRequest:
            await connector.check_order(order(name))
            return order(name)

        one = await checked("c-1")
        above = replace(one, limit_price=Decimal(99000))
        await _ends(venue, connector.submit(above), *AGAIN, code="ORDER_REJECTED")
        await _ends(venue, connector.submit(one), *AGAIN, "POST")  # the check is used up
        await _ends(venue, connector.submit(one))  # a repeat of the order that was sent
        await _ends(venue, connector.check_order(one))
        await _ends(venue, connector.check_order(above), code="ORDER_DUPLICATE")

        for case, changes in enumerate(
            (
                {"qty": Decimal(200)},
                {"side": Way.SELL},
                {"limit_price": Decimal(25100)},
                {"note": "x"},
            )
        ):
            other = replace(await checked(f"other{case}"), **changes)
            await _ends(venue, connector.submit(other), *AGAIN, "POST")
        await checked("this")
        await _ends(venue, connector.submit(order("that")), *AGAIN, "POST")

        # DNSE refuses the order: the next one of the id is checked again.
        two = await checked("c-2")
        venue.mock.reject_next_order_with_code("OA-003")
        await _ends(venue, connector.submit(two), "POST", code="ORDER_REJECTED")
        await _ends(venue, connector.submit(two), *AGAIN, "POST")

        # The latest answer counts: the band moved, and the second check refused.
        three = await checked("c-3")
        assert market.band is not None
        market.band["ceilingPrice"] = 24
        await _ends(venue, connector.check_order(three), *AGAIN, code="ORDER_REJECTED")
        market.band["ceilingPrice"] = 30
        await _ends(venue, connector.submit(three), *AGAIN, "POST")

        # Checks that nobody uses do not pile up.
        clocks.move(61)
        for number in range(200):
            await checked(f"dry{number}")
            clocks.move(1)
            assert len(connector._checked_orders) <= 61

        # The token ends after the check: the one refusal that ``submit`` makes alone.
        four = await checked("c-4")
        connector._session.expires_at = clocks.wall()
        await _ends(venue, connector.submit(four), code="CONNECTOR_AUTH_REQUIRED")

        # A check for the account of another key is made again. DNSE does not take the key here.
        connector = await venue.signed_in()
        five = await checked("c-5")
        connector._key = "another key"
        refused = "CONNECTOR_AUTH_REQUIRED"
        await _ends(venue, connector.submit(five), *AGAIN, "POST", code=refused)

    venue = Venue(Side.SANDBOX)
    market, clocks = Market(venue), HandClocks(monkeypatch, venue)
    run(work())


def test_a_cancel_follows_its_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drawn orders in drawn states, with the content that was sent or another one, some unknown here,
    in the process that sent them or a new one. A cancel at most 60 seconds after a check that passed is
    one request; every other one reads the order first and is sent only when that check passes."""
    rng = random.Random(SEED)
    ends: set[str] = set()

    async def work() -> None:
        first = sender = await venue.signed_in()
        for case in range(CASES):
            if case % 50 == 0:
                first._session.expires_at = clocks.wall() + LIFE
                sender = await _next_process(venue, first)
            drawn = draw(rng, f"case{case}")
            number = str((await sender.submit(drawn)).venue_order_id)
            row, connector = venue.mock._orders[number], sender
            known = rng.random() < 0.9
            later = not known or rng.random() < 0.3
            if later:
                connector = await _next_process(venue, first)
            if later and known:
                connector.remember_orders({drawn.client_order_id: (number, drawn)})
            sent_as = {name: row[name] for name in ("symbol", "side", "quantity", "price")}

            def at_dnse(row: Any = row, sent_as: Any = sent_as) -> bool:
                """DNSE's order gets a drawn state and content; whether it can be cancelled."""
                others = {
                    "symbol": "SHS",
                    "side": "NS" if sent_as["side"] == "NB" else "NB",
                    "quantity": sent_as["quantity"] + 100,
                    "price": sent_as["price"] + 100,
                }
                changed = rng.sample(list(others), rng.choice([0, 0, 0, 1, 2]))
                status = rng.choice([*OPEN, *OPEN, *testing.VENUE_STATUSES])
                row.update(
                    {**sent_as, **{name: others[name] for name in changed}, "orderStatus": status}
                )
                return status in OPEN and not changed

            name, good, passed = drawn.client_order_id, known and at_dnse(), False
            reads = ["GET"] * (1 + later) if known else []
            if rng.random() < 0.8:
                ended = "ok" if good else "ORDER_UNKNOWN"
                await _ends(venue, connector.check_cancel(name), *reads, code=ended)
                passed, reads = good, reads[:1]
            away = rng.choice((0, 1, 59, 60, 60.000001, 61))
            clocks.move(away)
            if rng.random() < 0.3:
                good = known and at_dnse()  # it changed after the check
            if passed and away <= 60:
                await _ends(venue, connector.cancel(name), "DELETE")
                ends.add("at once")
                continue
            ended = "ok" if good else "ORDER_UNKNOWN"
            await _ends(venue, connector.cancel(name), *reads, *["DELETE"] * good, code=ended)
            ends.add(ended)

    venue = Venue(Side.SANDBOX)
    clocks = HandClocks(monkeypatch, venue)
    run(work())
    assert ends == {"at once", "ok", "ORDER_UNKNOWN"}


@pytest.mark.parametrize("status", testing.VENUE_STATUSES)
def test_dno_r9_the_check_passes_for_an_open_order_only(status: str) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        number = str((await connector.submit(ORDER)).venue_order_id)
        venue.mock._orders[number]["orderStatus"] = status
        if status in OPEN:
            await _ends(venue, connector.check_cancel("c-1"), "GET")
            await _ends(venue, connector.cancel("c-1"), "DELETE")
        else:
            for call in (connector.check_cancel, connector.cancel):
                await _ends(venue, call("c-1"), "GET", code="ORDER_UNKNOWN")

    venue = Venue(Side.SANDBOX)
    run(work())


def test_dno_r9_a_cancel_leaves_after_its_own_check_only(monkeypatch: pytest.MonkeyPatch) -> None:
    async def work() -> None:
        connector = await venue.signed_in()

        async def checked(name: str) -> dict[str, Any]:
            number = str((await connector.submit(order(name))).venue_order_id)
            await _ends(venue, connector.check_cancel(name), "GET")
            return venue.mock._orders[number]

        await checked("twice")
        await _ends(venue, connector.cancel("twice"), "DELETE")
        await _ends(
            venue, connector.cancel("twice"), "GET", code="ORDER_UNKNOWN"
        )  # it is cancelled

        for seconds, reads in ((60, ()), (60.000001, ("GET",)), (61, ("GET",))):
            await checked(f"after {seconds}")
            clocks.move(seconds)
            await _ends(venue, connector.cancel(f"after {seconds}"), *reads, "DELETE")

        await checked("this")
        that = await checked("that")
        await _ends(venue, connector.cancel("this"), "DELETE")
        that["orderStatus"] = "Filled"  # the latest answer counts
        for call in (connector.check_cancel, connector.cancel):
            await _ends(venue, call("that"), "GET", code="ORDER_UNKNOWN")

        row = await checked("before")
        venue.mock._next_order = row["id"]  # DNSE gives the number again
        await connector.submit(order("after"))
        await _ends(venue, connector.cancel("before"), code="ORDER_UNKNOWN")

        for name in ("never", "1001", "dnse-1001"):
            for call in (connector.check_cancel, connector.cancel):
                await _ends(venue, call(name), code="ORDER_UNKNOWN")

        await checked("key")  # a check for the account of another key
        key, connector._key = connector._key, "another key"
        await _ends(venue, connector.cancel("key"), "GET", code="CONNECTOR_AUTH_FAILED")
        connector._key = key
        await _ends(venue, connector.cancel("key"), "GET", "DELETE")

        # Orders of another process: the check was about the number and the content of that moment.
        number, following = [str((await checked(name))["id"]) for name in ("p-1", "p-2")]
        dearer = replace(order("x"), limit_price=Decimal(25100))
        for name, then, code, methods in (
            ("moved", (following, order("x")), "ok", ("GET", "DELETE")),
            ("changed", (number, dearer), "ORDER_UNKNOWN", ("GET",)),
        ):
            connector.remember_orders({name: (number, order("x"))})
            await _ends(venue, connector.check_cancel(name), "GET")
            connector.remember_orders({name: then})
            await _ends(venue, connector.cancel(name), *methods, code=code)

        await checked("late")
        connector._session.expires_at = clocks.wall()
        await _ends(venue, connector.cancel("late"), code="CONNECTOR_AUTH_REQUIRED")

    venue = Venue(Side.SANDBOX)
    clocks = HandClocks(monkeypatch, venue)
    run(work())


class NextCore:
    """vth's connector service as it calls a connector that has both checks (FINAL-7201): the check while
    only ``GET`` may leave, then the line in the journal, then the order or the cancel. A dry run ends
    after the check."""

    def __init__(self, venue: Venue, connector: Any) -> None:
        self.venue, self.connector = venue, connector
        self.journal: list[str] = []

    async def _check(self, call: Awaitable[Any]) -> None:
        before = len(self.venue.requests)
        try:
            assert await call is None
        finally:
            assert {request.method for request in self.venue.requests[before:]} <= {"GET"}

    async def submit(self, request: OrderRequest, *, dry_run: bool = False) -> None:
        await self._check(self.connector.check_order(request))
        if not dry_run:
            self.journal.append(request.client_order_id)
            await self.connector.submit(request)

    async def cancel(self, client_order_id: str) -> None:
        await self._check(self.connector.check_cancel(client_order_id))
        self.journal.append(f"cancel {client_order_id}")
        await self.connector.cancel(client_order_id)


def test_a_caller_that_checks_first_stores_no_refused_order() -> None:
    """The plugin with ``NextCore``: a refused order or cancel is in no journal, a dry run sends nothing,
    and an order and a cancel are each one write after their reads."""
    rng = random.Random(SEED)

    async def work() -> None:
        core = NextCore(venue, await venue.signed_in())
        for name, (change, _) in WRONG.items():
            for dry_run in (True, False):
                refused = core.submit(change(rng, order(name)), dry_run=dry_run)
                assert await outcome(refused) == "ORDER_CONSTRAINT", name
        assert await outcome(core.cancel("lot")) == "ORDER_UNKNOWN"
        assert core.journal == [] and venue.writes("POST") == []
        await core.submit(ORDER, dry_run=True)
        assert core.journal == [] and venue.writes("POST") == []
        await _ends(venue, core.submit(ORDER), *AGAIN, "POST")
        await _ends(venue, core.cancel("c-1"), "GET", "DELETE")
        await core.submit(order("c-2"))
        venue.mock.fill("1002")
        await _ends(venue, core.cancel("c-2"), "GET", code="ORDER_UNKNOWN")
        assert core.journal == ["c-1", "cancel c-1", "c-2"]

    venue = Venue(Side.SANDBOX)
    Market(venue)
    run(work())


# ------------------------- DNO-R10 to DNO-R13: a read of the fills asks only for what can be new


@pytest.fixture(autouse=True)
def new_process(monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """From its call on it is as in a new process of vth; every test begins in one."""

    def forget() -> None:
        monkeypatch.setattr(base.settled, "KEPT", base.settled.Kept())

    forget()
    return forget


def _finished(venue: Venue, count: int = 24, **fields: Any) -> list[str]:
    """Orders that finished 10 minutes apart, the last one 10 minutes ago; their numbers."""
    now = venue.mock.clock()
    return [
        venue.mock.past_order(now - timedelta(minutes=10 * (count - index)), 100, **fields)
        for index in range(count)
    ]


async def _later(venue: Venue, first: Any, **options: str) -> Any:
    """A connector as the web makes one for each command: it has the stored sign-in only."""
    if venue.side is Side.SANDBOX:
        return await _next_process(venue, first, **options)
    return await venue.signed_in(**options)


def _orders_asked(venue: Venue) -> list[str]:
    """The numbers of the orders whose fills were asked for since the last look."""
    paths = [re.search(r"/(executions|orders)/([^/]+)$", r.url.path) for r in venue.requests]
    assert all(r.method == "GET" or "/registration/" in r.url.path for r in venue.requests)
    venue.requests.clear()
    return list(dict.fromkeys(found[2] for found in paths if found))


async def _count(venue: Venue, connector: Any, cursor: str | None = None) -> tuple[int, Any]:
    """The requests of the next read of the fills, and its page."""
    venue.requests.clear()
    page = await _fits(connector, cursor)
    count = len(venue.requests)
    _orders_asked(venue)
    return count, page


def _side(listed: bool, side: Side = Side.SANDBOX, *, prices: bool = False) -> Venue:
    """The sandbox, with or without a list of the executions, or the live side, which has one. The sandbox
    without one answers in its real shape, or with ``prices`` in that of DNSE's document."""
    venue = Venue(side, prices=prices)
    if listed:
        SecondRead(venue, listed)
    return venue


@pytest.mark.parametrize(
    ("side", "listed"),
    [(Side.SANDBOX, False), (Side.SANDBOX, True), (Side.LIVE, True)],
    ids=["no-executions", "executions", "live"],
)
def test_old_orders_cost_no_requests(
    side: Side, listed: bool, new_process: Callable[[], None]
) -> None:
    """24 orders finished 10 minutes apart: at most 50 requests, then at most 2 in the same process, and
    at most 4 in a new one that has the last cursor. Each read has its own connector, as in the web."""

    async def work() -> None:
        first = await venue.signed_in()
        numbers = _finished(venue)

        async def read(cursor: str | None = None) -> tuple[int, Any]:
            return await _count(venue, await _later(venue, first), cursor)

        count, page = await read()
        assert [fill.fill_id for fill in page.fills] == [f"{number}-100" for number in numbers]
        assert 24 < count <= 50
        for cursor, fills in ((None, page.fills), (page.cursor, ()), (None, page.fills)):
            count, again = await read(cursor)
            assert (count <= 2, again.fills, again.cursor) == (True, fills, page.cursor), count
        new_process()
        count, again = await read(page.cursor)
        assert (count <= 4, again.fills, again.cursor) == (True, (), page.cursor), count

    venue = _side(listed, side)
    run(work())


@LISTED
def test_the_fills_are_those_of_a_full_read(listed: bool, new_process: Callable[[], None]) -> None:
    """DNO-R10: drawn orders of several days whose state, parts and totals change while they are read,
    with drawn cursors, in this process and in new ones, against a read that asks for every order."""
    rng, left_out = random.Random(SEED), 0
    final = ("Filled", "Canceled", "Expired", "DoneForDay")

    def happens() -> None:
        mock, book = venue.mock, venue.mock._orders
        mock.clock.advance(timedelta(seconds=rng.choice([1, 60, 119, 120, 121, 900, 40000])))
        what = rng.choice(["new", "new", "new", "arrives", "arrives", "ends", "ends", "goes"])
        if what == "new" and len(book) < 8:
            parts = [100 * rng.randint(1, 3) for _ in range(rng.randint(1, 3))]
            status = rng.choice([*final, "Filled", "Filled", "New", "PendingCancel"])
            rest = 0 if status == "Filled" else 100 * rng.randint(0, 2)
            at = mock.clock() - timedelta(seconds=rng.choice([0, 119, 120, 5000]))
            number = mock.past_order(at, *parts, quantity=sum(parts) + rest, orderStatus=status)
            if rng.random() < 0.4:
                mock.late[number] = rng.choice([100, sum(parts)])
        elif what == "arrives" and mock.late:
            mock.late.pop(rng.choice(list(mock.late)))
        elif what == "ends" and book:
            row = book[number := rng.choice(list(book))]
            row["modifiedDate"] = stamp = mock._stamp()
            if rng.random() < 0.7:  # 100 shares more
                row["fillQuantity"] += 100
                row["quantity"] = max(row["quantity"], row["fillQuantity"])
                report = {**mock._executions[number][0], "lastQuantity": 100, "lastPrice": 24900}
                report.update(fillQuantity=row["fillQuantity"], modifiedDate=stamp)
                mock._executions[number].append(report)
            whole = row["quantity"] == row["fillQuantity"]
            row["orderStatus"] = "Filled" if whole else rng.choice(["Canceled", "Expired"])
        elif len(book) > 4:
            mock._orders.pop(gone := rng.choice(list(book)))
            mock.late.pop(gone, None)

    async def work() -> None:
        nonlocal left_out
        first, cursor = await venue.signed_in(), None
        for case in range(CASES):
            if case % 100 == 0:
                first, cursor = await venue.signed_in(), None
            happens()
            first._session.expires_at = venue.mock.clock() + timedelta(hours=8)
            size = rng.choice([1, 4, 50])
            whole, connector = [
                await _next_process(venue, first, fills_page_size=str(n)) for n in (9999, size)
            ]
            sent = {
                f"c{case % 2}-{number}": (
                    number,
                    order("any", side=Way.BUY, qty=Decimal(row["quantity"])),
                )
                for number, row in venue.mock._orders.items()
                if int(number) % 2
            }
            for one in (whole, connector):
                one.remember_orders(sent)
            kept = base.settled.KEPT
            new_process()
            _orders_asked(venue)
            every = (await _fits(whole)).fills  # nothing is in memory: it asks for all
            all_of_them = _orders_asked(venue)
            base.settled.KEPT = kept
            if rng.random() < 0.15:
                new_process()
            if every and rng.random() < 0.3:
                cursor = testing_cursor(rng.choice(every))
            cursor = None if rng.random() < 0.3 else cursor
            after = base.parse_cursor(cursor) if cursor else ("", "")
            wanted = tuple(f for f in every if base.wire.fill_key(f) > after)[:size]
            page = await _fits(connector, cursor)
            assert page.fills == wanted, (case, cursor)
            assert page.cursor == (testing_cursor(wanted[-1]) if wanted else cursor), case
            assert {f.client_order_id.partition("-")[0] for f in every} <= {"dnse", f"c{case % 2}"}
            asked, cursor = _orders_asked(venue), page.cursor
            assert set(asked) <= set(all_of_them), case
            left_out += len(all_of_them) - len(asked)

    testing_cursor = base.fills_cursor
    venue = _side(listed)
    run(work())
    assert left_out > CASES


@LISTED
def test_only_a_settled_order_is_kept(listed: bool, new_process: Callable[[], None]) -> None:
    """DNO-R11: drawn states, quantities, sums and ages of one order. It is asked at each read until it
    is final, its fills add up and its last change is 2 minutes ago; from then on never again."""
    rng = random.Random(SEED)
    final = {"Filled", "Canceled", "Cancelled", "Rejected", "Expired", "DoneForDay"}
    words = [*testing.VENUE_STATUSES, *["Filled"] * 6, *["Canceled"] * 3]

    async def work() -> None:
        for case in range(CASES):
            if case % 50 == 0:
                first = await venue.signed_in()
            mock, status = venue.mock, rng.choice(words)
            mock._orders.clear()
            new_process()
            filled = 100 * rng.randint(1, 5)
            quantity = filled + rng.choice([0, 0, 200])
            short = rng.choice([0, 0, filled, rng.randint(1, filled)])
            age = rng.choice([0, 60, 119, 119.999999, 120, 120.000001, 7200, 200000])
            at = mock.clock() - timedelta(seconds=age)
            number = mock.past_order(at, filled, quantity=quantity, orderStatus=status)
            mock.late = {number: short}
            can_settle = status in final and (status != "Filled" or filled == quantity)
            kept = False
            for turn in range(4):
                _orders_asked(venue)
                await _fits(await _next_process(venue, first))
                asked = _orders_asked(venue)
                assert asked == ([] if kept else [number]), (case, turn, status, age, short)
                kept = kept or (can_settle and not mock.late.get(number) and age >= 120)
                if turn == 1:  # the totals arrive
                    mock.late.clear()
                if turn == 2:
                    mock.clock.advance(timedelta(seconds=1))
                    age += 1

    venue = _side(listed, prices=True)  # its ages have microseconds
    run(work())


@LISTED
@pytest.mark.parametrize(
    ("ago", "fields", "short", "kept"),
    [
        (120, {}, 0, True),
        (119, {}, 0, False),
        (120, {}, 100, False),
        (120, {}, 40, False),
        (120, {"quantity": 200}, 0, False),
        (120, {"quantity": 200, "orderStatus": "Canceled"}, 0, True),
        (119, {"quantity": 200, "orderStatus": "Canceled"}, 0, False),
        (120, {"quantity": 200, "orderStatus": "Canceled"}, 40, False),
        (7200, {"quantity": 200, "orderStatus": "PartiallyFilled"}, 0, False),
        (7200, {"quantity": 200, "orderStatus": "PendingCancel"}, 0, False),
    ],
)
def test_dno_r11_the_examples(
    ago: int, fields: dict[str, Any], short: int, kept: bool, listed: bool
) -> None:
    """100 shares, filled as 60 and 40: exactly 2 minutes and 1 second less, short sums, an order that was
    cancelled after a part. What is not kept is asked at every read."""

    async def work() -> None:
        first = await venue.signed_in()
        at = venue.mock.clock() - timedelta(seconds=ago)
        number = venue.mock.past_order(at, 60, 40, **fields)
        venue.mock.late = {number: short}
        for asked in ([number], *[[] if kept else [number]] * 3):
            _orders_asked(venue)
            await _fits(await _next_process(venue, first))
            assert _orders_asked(venue) == asked

    venue = _side(listed)
    run(work())


@LISTED
@pytest.mark.parametrize("clock", ["no-date", "5-minutes", "over-5-minutes"])
def test_dno_r11_without_a_measured_clock_difference_nothing_is_kept(
    clock: str, listed: bool
) -> None:
    """The 2 minutes are counted on DNSE's clock. Without its time, and with one that is no measurement,
    the order is asked at each read."""
    ahead = {"no-date": None, "5-minutes": 300, "over-5-minutes": 301}[clock]

    def answer(request: httpx.Request) -> httpx.Response:
        said = (inner(request) if listed else None) or venue.mock.handler(request)
        del said.headers["date"]
        if ahead is not None:
            at = venue.mock.clock() + timedelta(seconds=ahead)
            said.headers["date"] = format_datetime(at, usegmt=True)
        return said

    async def work() -> None:
        first = await venue.signed_in()
        venue.answer = answer
        for age, kept in ((120, True), (119, False)):  # on DNSE's clock
            venue.mock._orders.clear()
            number = venue.mock.past_order(
                venue.mock.clock() + timedelta(seconds=(ahead or 0) - age), 100
            )
            _orders_asked(venue)
            await _fits(await _next_process(venue, first))
            assert _orders_asked(venue) == [number]
            await _fits(await _next_process(venue, first))
            assert _orders_asked(venue) == ([] if kept and ahead == 300 else [number]), age

    venue = _side(listed)
    inner = venue.answer
    run(work())


@pytest.mark.parametrize(("ago", "asked"), [(120, False), (119, True), (0, True)])
@pytest.mark.parametrize("status", ["Filled", "Canceled"])
@LISTED
def test_dno_r12_a_final_order_2_minutes_before_the_cursor_is_not_asked(
    ago: int, asked: bool, status: str, listed: bool, new_process: Callable[[], None]
) -> None:
    async def work() -> None:
        first = await venue.signed_in()
        end = venue.mock.clock() - timedelta(hours=5)
        older = venue.mock.past_order(end - timedelta(seconds=ago), 100, orderStatus=status)
        still_open = venue.mock.past_order(end - timedelta(hours=1), 100, orderStatus="New")
        last = venue.mock.past_order(end, 100)
        cursor = (await _fits(await _next_process(venue, first))).cursor
        assert cursor.endswith(f"|{last}-100")
        new_process()
        _orders_asked(venue)
        page = await _fits(await _next_process(venue, first), cursor)
        assert (page.fills, page.cursor) == ((), cursor)
        assert _orders_asked(venue) == [*[older] * asked, still_open, last]

    venue = _side(listed)
    run(work())


@LISTED
def test_dno_r10_a_kept_order_that_changed_is_asked_also_before_the_cursor(listed: bool) -> None:
    async def work() -> None:
        first = await venue.signed_in()
        numbers = _finished(venue, 3)
        cursor = (await _fits(await _next_process(venue, first))).cursor
        _orders_asked(venue)
        for wanted in ([], [numbers[0]], []):
            if wanted:
                row = venue.mock._orders[numbers[0]]
                row["modifiedDate"] = row["createdDate"]  # another time, as old as before
            await _fits(await _next_process(venue, first), cursor)
            assert _orders_asked(venue) == wanted

    venue = _side(listed)
    run(work())


@pytest.mark.parametrize("other", ["key", "account", "environment"])
def test_dno_r10_two_accounts_in_one_process_never_share_an_order(other: str) -> None:
    """Two keys, two account numbers, and the live and the sandbox side: their lists are equal to the last
    letter, and each reads its own fills, at first and from memory."""

    def answer_of(price: int) -> Callable[[httpx.Request], httpx.Response | None]:
        mock = testing.DnseMock()
        _finished(SimpleNamespace(mock=mock), 3, averagePrice=None)  # type: ignore[arg-type]
        for report in (r for some in mock._executions.values() for r in some):
            report["lastPrice"] = price

        def answer(request: httpx.Request) -> httpx.Response | None:
            path = request.url.path
            if path.endswith("/orders"):
                return mock._order_book_reply(dict(request.url.params))
            _, found, number = path.partition("/executions/")
            return mock._executions_reply(number) if found else None

        return answer

    async def work() -> None:
        one, two = Venue(Side.SANDBOX), Venue(Side.LIVE if other == "environment" else Side.SANDBOX)
        connectors = [await venue.signed_in() for venue in (one, two)]
        for venue, price in ((one, 25000), (two, 26000)):
            venue.answer = answer_of(price)
        if other == "key":
            connectors[1]._key = "another key"
        elif other == "account":
            connectors[1]._account_no = "0000000002"
        books = [v.answer(httpx.Request("GET", "https://dnse.invalid/orders")) for v in (one, two)]
        assert books[0].content == books[1].content
        for asked in (3, 0, 0):
            for venue, connector, price in zip((one, two), connectors, (25000, 26000), strict=True):
                _orders_asked(venue)
                page = await _fits(connector)
                assert [fill.price for fill in page.fills] == [price] * 3
                assert len(_orders_asked(venue)) == asked

    run(work())


@LISTED
def test_dno_r10_two_reads_at_the_same_time(listed: bool, new_process: Callable[[], None]) -> None:
    """Two tasks read at once while an order changes, then two threads. No page misses a fill or has one
    twice, and the next read is right."""
    rng = random.Random(SEED)

    async def reader(first: Any) -> Any:
        connector = await _next_process(venue, first)
        call = connector._call

        async def slowly(*args: Any, **how: Any) -> Any:
            for _ in range(rng.randint(0, 3)):
                await asyncio.sleep(0)
            return await call(*args, **how)

        connector._call = slowly
        return connector

    async def grows(number: str) -> None:
        for _ in range(rng.randint(0, 80)):
            await asyncio.sleep(0)
        reports = venue.mock._executions[number]
        reports.append({**reports[0], "fillQuantity": 200})
        venue.mock._orders[number].update(fillQuantity=200, quantity=200)

    async def work() -> None:
        first = await venue.signed_in()
        numbers = _finished(venue)
        for turn, number in enumerate(numbers):
            if turn % 2:
                new_process()
            ended = await asyncio.gather(
                *[_read(await reader(first)) for _ in range(2)], grows(number)
            )
            for code, page in ended[:2]:
                if code == "ok":
                    assert {f.fill_id.partition("-")[0] for f in page.fills} == set(numbers)
                    assert len({f.fill_id for f in page.fills}) == len(page.fills)
                else:  # the list and the second read are of two states of the order
                    assert "do not describe the same order" in str(page)
            whole = await _fits(await reader(first))
            assert sum(f.qty for f in whole.fills) == 100 * (24 + turn + 1)
            assert await _count(venue, await reader(first)) == (2, whole)
        new_process()
        pages: list[Any] = []
        readers = [await reader(first) for _ in range(2)]
        threads = [
            threading.Thread(target=lambda one=one: pages.append(asyncio.run(_read(one))))
            for one in readers
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)
        assert pages == [("ok", whole)] * 2

    venue = _side(listed)
    run(work())


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE], ids=["sandbox", "live"])
@pytest.mark.parametrize("counts", [("totalPages", "totalRecords"), ("totalPages",), ()])
@pytest.mark.parametrize("size", [0, 99, 100, 101, 140, 200, 201])
def test_the_order_list_is_read_to_its_end(size: int, counts: tuple[str, ...], side: Side) -> None:
    """DNO-R13: all orders are read, each page once. A page that comes again is no end of the list."""

    async def work() -> None:
        connector = await venue.signed_in(fills_page_size="999")
        venue.mock.counts = counts
        for _ in range(size):
            venue.mock.past_order(venue.mock.clock(), 100, quantity=200, orderStatus="New")
        for call in (connector.open_orders, lambda: connector.fills_since(None)):
            venue.requests.clear()
            said = await call()
            assert len(getattr(said, "fills", said)) == size
            pages = [
                r.url.params["pageIndex"] for r in venue.requests if "pageIndex" in r.url.params
            ]
            wanted = max(1, -(-size // 100)) if counts else size // 100 + 1
            assert pages == [str(page) for page in range(wanted)]
        if counts or size < 100:
            return
        venue.answer = lambda r: (
            venue.mock._order_book_reply({}) if r.url.path.endswith("/orders") else None
        )
        for call in (connector.open_orders, lambda: connector.fills_since(None)):
            assert await outcome(call()) == "VENUE_UNAVAILABLE"

    venue = Venue(side)
    if side is Side.SANDBOX:
        SecondRead(venue, True)
    run(work())


def test_dno_r13_more_than_100_pages_are_not_read(monkeypatch: pytest.MonkeyPatch) -> None:
    async def work() -> None:
        connector = await venue.signed_in()
        venue.mock.counts = ()
        for wanted, count in (("ok", 100), ("VENUE_UNAVAILABLE", 1)):
            for _ in range(count):
                venue.mock.past_order(venue.mock.clock())
            assert await outcome(connector.open_orders()) == wanted

    monkeypatch.setattr(base, "_ORDERS_PAGE_SIZE", 1)
    venue = Venue(Side.SANDBOX)
    run(work())


def _of_three_days(accounts: Accounts) -> list[str]:
    """24 orders that finished 10 minutes apart on three days; their numbers."""
    mock = accounts.venue.mock
    return [
        mock.past_order(mock.clock() - timedelta(days=2 - day, minutes=10 * (8 - index)), 60, 40)
        for day in range(3)
        for index in range(8)
    ]


async def _read_once(accounts: Accounts, cursor: str | None) -> tuple[int, dict[str, Any]]:
    """The requests of one read by a new connector, and its page."""
    async with accounts.process() as service:
        accounts.venue.requests.clear()
        page = await service.fills(accounts.sandbox, cursor)
        assert {r.method for r in accounts.venue.requests} == {"GET"}
        return len(accounts.venue.requests), page


def in_a_new_process(home: str, listed: bool, cursor: str) -> None:
    """What the new Python process of the next test does: it prints the count and the page."""

    async def work() -> None:
        accounts = Accounts(Path(home), prices=True)
        Partly(accounts, listed)
        _of_three_days(accounts)
        async with accounts.process() as service:
            await accounts.sign_in(service)
        for after in (cursor, None):
            count, page = await _read_once(accounts, after)
            print(json.dumps([count, page["fills"], page["cursor"], _journaled(accounts)]))

    run(work())


def _journaled(accounts: Accounts) -> list[str]:
    return sorted(fill["fill_id"] for fill in _fills(accounts.process()))


@LISTED
def test_dno_r12_through_the_service_old_orders_are_asked_once(
    tmp_path: Path, listed: bool
) -> None:
    """24 orders of three days, read three times by new connectors in one process, then by a new Python
    process with the last cursor: each fill is stored once, with at most 50, 2, 2 and 4 requests."""

    async def work() -> tuple[int, dict[str, Any]]:
        async with accounts.process() as service:
            await accounts.sign_in(service)
        first = await _read_once(accounts, None)
        for _ in range(2):
            count, page = await _read_once(accounts, None)
            assert (count <= 2, page["fills"]) == (True, first[1]["fills"]), count
        return first

    accounts = Accounts(tmp_path, prices=True)
    Partly(accounts, listed)
    numbers = _of_three_days(accounts)
    count, page = asyncio.run(work())
    ids = sorted(f"{n}-{total}" for n in numbers for total in ((60, 100) if listed else (100,)))
    assert 24 < count <= 50
    assert _journaled(accounts) == ids
    done = subprocess.run(
        [sys.executable, "-c", "import json, sys, test_order_rules as t\n"
         "t.in_a_new_process(*json.loads(sys.argv[1]))",
         json.dumps([str(tmp_path), listed, page["cursor"]])],
        capture_output=True, text=True, timeout=120,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, sys.path))},
    )  # fmt: skip
    assert done.returncode == 0, done.stderr[-2000:]
    (count, fills, cursor, stored), (every, again, _, at_last) = map(
        json.loads, done.stdout.splitlines()
    )
    assert (count <= 4, fills, cursor) == (True, [], page["cursor"]), count
    # Without a cursor a new process asks for every order once.
    assert (every > 24, again) == (True, page["fills"])
    assert stored == at_last == ids


# ------------------------------------- DNO-R14 to DNO-R19: a page of fills is complete up to its cursor


def _own_names(venue: Venue, connector: Any) -> dict[str, str]:
    """The connector's home sent every second order; the client id of each order by its number."""
    names = {number: f"dnse-{number}" for number in venue.mock._orders}
    for number, row in venue.mock._orders.items():
        if int(number) % 2 == 0:
            names[number] = name = f"ours-{number}"
            sent = order(name, qty=Decimal(row["quantity"]))
            connector.remember_orders({name: (number, sent)})
    return names


def _ids(page: Any) -> list[str]:
    return [fill.fill_id for fill in page.fills]


@LISTED
def test_a_page_is_complete_up_to_its_cursor(listed: bool, new_process: Callable[[], None]) -> None:
    """The example of DNO-R14 at 10:02:00. Then drawn orders whose fills come late, clock differences,
    page sizes and reads one after the other, each from the cursor of the one before it: the page ends
    before the oldest waiting order, and no fill is passed whose order is not named."""
    rng, seen = random.Random(SEED), set()

    async def the_example(first: Any) -> None:
        one, two, three = testing.the_three_orders(venue.mock)
        venue.mock.clock.advance(timedelta(minutes=2))
        connector = await _later(venue, first)
        page = await _fits(connector)
        assert (_ids(page), page.cursor) == (
            [f"{one}-100"],
            f"dnse1|2026-03-24T03:00:05.000000Z|{one}-100",
        )
        assert page.incomplete == (f"dnse-{two}",)
        assert three not in str(page)

    async def work() -> None:
        first = await venue.signed_in()
        await the_example(first)
        for case in range(CASES // 4):
            late.begin()
            for _ in range(rng.randint(1, 5)):
                late.order()
            first = await venue.signed_in()
            size, cursor = rng.choice([1, 2, 50]), None
            for turn in range(5):
                if rng.random() < 0.3:
                    new_process()
                if rng.random() < 0.3:
                    late.between()
                late.look()
                connector = await _later(venue, first, fills_page_size=str(size))
                names = _own_names(venue, connector)
                page = await _fits(connector, cursor)
                wanted = late.wanted(cursor, size)
                assert (_ids(page), page.cursor) == (wanted.fills, wanted.cursor), (case, turn)
                assert page.incomplete == tuple(sorted(names[n] for n in wanted.named)), (
                    case,
                    turn,
                )
                assert {f.client_order_id for f in page.fills} <= set(names.values())
                testing.nothing_is_passed(cursor, wanted)
                waits = len(wanted.named) > len(wanted.passed)
                seen.add((waits, bool(wanted.passed), bool(wanted.fills)))
                cursor = page.cursor
                late.pass_(rng.choice([1, 30, 60, 119, 120, 121, 300]))

    venue = _side(listed)
    late = testing.LateFills(venue.mock, rng, listed=listed)
    run(work())
    assert len(seen) == 8, seen


def _incomplete_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The lines about fills that are not all there, since the last look."""
    found = [r for r in caplog.records if "incomplete" in r.getMessage()]
    assert {record.levelno for record in found} <= {logging.WARNING}
    lines = [record.getMessage() for record in found]
    caplog.clear()
    return lines


def _incomplete_line(side: Side, clock: str = "known", orders: int = 1) -> str:
    """The whole line: its event and the other four fields."""
    environment = "live" if side is Side.LIVE else "sandbox"
    return (
        f"event=dnse_fills_incomplete connector={CLASSES[side].id} environment={environment} "
        f"clock={clock} orders={orders}"
    )


SIDES = pytest.mark.parametrize(
    ("side", "listed"),
    [(Side.SANDBOX, False), (Side.SANDBOX, True), (Side.LIVE, True)],
    ids=["no-executions", "executions", "live"],
)


@SIDES
def test_an_order_is_waited_for_at_most_two_minutes(
    side: Side, listed: bool, caplog: pytest.LogCaptureFixture, new_process: Callable[[], None]
) -> None:
    """The examples of DNO-R15, then drawn ages and clock differences of an order without its fills
    between an earlier and a later one. While it waits, the page ends before it and nothing is logged.
    Else the page goes on, names it, and there is one line."""
    rng, seen = random.Random(SEED), set()

    async def the_examples() -> None:
        for seconds, ahead, clock in ((190, 0, "known"), (120, None, "unknown")):
            venue.mock._orders.clear()
            venue.mock.clock = testing.MockClock()
            venue.mock.ahead = None if ahead is None else timedelta(seconds=ahead)
            first = await venue.signed_in()
            one, two, three = testing.the_three_orders(venue.mock)
            venue.mock.clock.advance(timedelta(seconds=seconds))
            caplog.clear()
            page = await _fits(await _later(venue, first))
            assert (_ids(page), page.incomplete) == (
                [f"{one}-100", f"{three}-100"],
                (f"dnse-{two}",),
            )
            assert _incomplete_lines(caplog) == [_incomplete_line(side, clock)]

    async def work() -> None:
        await the_examples()
        mock = venue.mock
        for case in range(CASES // 2):
            mock._orders.clear(), mock._executions.clear(), mock.late.clear(), mock.in_list.clear()
            new_process()
            ahead = rng.choice([0, 0, 240, -240, 300, -300, 301, -301, None])
            mock.ahead = None if ahead is None else timedelta(seconds=ahead)
            now = mock.clock() + timedelta(seconds=ahead or 0)
            age = rng.choice(
                [-3600, -1.000001, -1, 0, 1, 60, 119, 119, 119.999999, 120, 120, 120.000001, 900]
            )
            state = rng.choice(
                ["Filled", "Filled", "Canceled", "Expired", "DoneForDay", "Rejected"]
            )
            changed = now - timedelta(seconds=age)
            created = min(changed, now) - timedelta(seconds=rng.choice([0, 30, 500]))
            before = mock.past_order(created - timedelta(microseconds=1), 100)
            short = mock.past_order(
                changed, 100, 100, orderStatus=state, quantity=200 + 100 * (state != "Filled"),
                createdDate=created.isoformat(),
            )  # fmt: skip
            after = mock.past_order(max(now, created), 100)
            mock.late = {short: 200}
            unreadable = rng.choice([None] * 6 + ["createdDate", "modifiedDate"])
            if unreadable:
                mock.in_list[short] = {unreadable: rng.choice([None, "", "soon", 5])}
            known = ahead is not None and abs(ahead) <= 300
            waits = known and -1 <= age < 120 and not unreadable
            first = await venue.signed_in()
            connector = await _later(venue, first)
            name = f"dnse-{short}"
            if rng.random() < 0.3 and state == "Filled":
                name = "ours"
                sent = order(name, qty=Decimal(200))
                connector.remember_orders({name: (short, sent)})
            caplog.clear()
            page = await _fits(connector)
            wanted = [f"{before}-100"] if waits else [f"{before}-100", f"{after}-100"]
            assert (_ids(page), page.incomplete) == (wanted, (name,)), (
                case,
                age,
                ahead,
                unreadable,
            )
            line = _incomplete_line(side, "known" if known else "unknown")
            assert _incomplete_lines(caplog) == ([] if waits else [line]), (case, age, ahead)
            seen.add((waits, known, bool(unreadable), name == "ours"))

    venue = _side(listed, side, prices=True)  # its times have microseconds, too
    run(work())
    assert len(seen) >= 9, seen


@LISTED
def test_dno_r15_the_line_counts_the_orders_that_are_not_waited_for(
    listed: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Four orders without their fills, two of them older than 2 minutes: the page names all four, and
    the one line says 2. While all that are named still wait there is no line."""

    async def work() -> None:
        first, now = await venue.signed_in(), venue.mock.clock()
        ages = (300, 200, 60, 30)
        numbers = [venue.mock.past_order(now - timedelta(seconds=age), 100) for age in ages]
        venue.mock.late = dict.fromkeys(numbers, 100)
        for left, line in ((4, [_incomplete_line(Side.SANDBOX, orders=2)]), (2, [])):
            page = await _fits(await _later(venue, first))
            assert (_ids(page), page.cursor) == ([], None)
            assert page.incomplete == tuple(f"dnse-{number}" for number in numbers[-left:])
            assert _incomplete_lines(caplog) == line
            for number in numbers[:2]:
                venue.mock._orders.pop(number, None)

    venue = _side(listed)
    run(work())


@LISTED
def test_dno_r14_the_document_names_an_order_only_when_there_is_one(listed: bool) -> None:
    """Else it is the core's own document of a page, and the page is a page of the core."""

    async def work() -> None:
        first = await venue.signed_in()
        _, two, _ = testing.the_three_orders(venue.mock)
        venue.mock.clock.advance(timedelta(minutes=2))
        for late, named in (({two: 200}, {"incomplete": [f"dnse-{two}"]}), ({}, {})):
            venue.mock.late = late
            page = await _fits(await _later(venue, first))
            assert isinstance(page, FillsPage)
            assert page.to_dict() == {**FillsPage(page.fills, page.cursor).to_dict(), **named}
            assert len(page.fills) == (1 if late else 3)
        assert json.dumps(page.to_dict()) == json.dumps(
            FillsPage(page.fills, page.cursor).to_dict()
        )

    venue = _side(listed)
    run(work())


@LISTED
@pytest.mark.parametrize("size", ["1", "50"])
@pytest.mark.parametrize("older_first", [True, False], ids=["older-first", "younger-first"])
def test_dno_r14_two_waiting_orders(
    older_first: bool, size: str, listed: bool, new_process: Callable[[], None]
) -> None:
    """The page ends before the older one. When that one is complete it goes on to the younger one; when
    the younger one is complete first, the page stays where it is. Then all fills come, each once."""

    async def work() -> None:
        first, now = await venue.signed_in(), venue.mock.clock()
        older, between, younger, last = [
            venue.mock.past_order(
                now - timedelta(seconds=ago), 100,
                createdDate=(now - timedelta(seconds=ago + 5)).isoformat(),
            )
            for ago in (90, 70, 50, 30)
        ]  # fmt: skip
        venue.mock.late = {older: 100, younger: 100}

        async def rest(cursor: str | None) -> tuple[list[str], Any]:
            """The fills of all pages from ``cursor`` on, and the last page."""
            found: list[str] = []
            while True:
                new_process()
                page = await _fits(await _later(venue, first, fills_page_size=size), cursor)
                if not page.fills:
                    assert page.cursor == cursor
                    return found, page
                found, cursor = found + _ids(page), page.cursor

        found, page = await rest(None)
        assert (found, page.incomplete) == ([], (f"dnse-{older}", f"dnse-{younger}"))
        del venue.mock.late[older if older_first else younger]
        found, page = await rest(None)
        assert found == ([f"{older}-100", f"{between}-100"] if older_first else [])
        assert page.incomplete == (f"dnse-{younger if older_first else older}",)
        venue.mock.late.clear()
        more, page = await rest(page.cursor)
        assert found + more == [f"{number}-100" for number in (older, between, younger, last)]
        assert page.incomplete == ()

    venue = _side(listed)
    run(work())


@LISTED
def test_dno_r14_a_cursor_past_the_place_of_the_order_stays(listed: bool) -> None:
    """The cursor is later than the ``createdDate`` of the waiting order: an empty page, and the same
    cursor. Then a fill that is behind the cursor does not come, and one after it does."""

    async def work() -> None:
        first = await venue.signed_in()
        _, two, three = testing.the_three_orders(venue.mock)
        venue.mock.clock.advance(timedelta(minutes=2))
        cursor = "dnse1|2026-03-24T03:01:20.000000Z|9999-100"
        page = await _fits(await _later(venue, first), cursor)
        assert (page.fills, page.cursor, page.incomplete) == ((), cursor, (f"dnse-{two}",))
        venue.mock.late.clear()
        page = await _fits(await _later(venue, first), cursor)
        assert (_ids(page), page.incomplete) == ([f"{three}-100"], ())

    venue = _side(listed)
    run(work())


@pytest.mark.parametrize("apart", [-1, -0.5, 0.5, 1])
@pytest.mark.parametrize(
    "state", ["Filled", "PartiallyFilled"], ids=["finished", "open-in-the-list"]
)
def test_dno_r14_the_place_is_the_createdDate_of_the_list(state: str, apart: float) -> None:
    """The order detail has another ``createdDate`` than the list, by at most the second of DNO-R2: earlier
    or later. The page ends before the one of the list. A fill from just before it is in the page, and one
    from the same moment or just after it is not."""

    async def work() -> None:
        first, mock = await venue.signed_in(), venue.mock
        created = mock.clock() - timedelta(seconds=30)
        near = timedelta(seconds=abs(apart) / 2)
        before, same, after = (mock.past_order(created + at, 100) for at in (-near, near * 0, near))
        waits = mock.past_order(mock.clock(), 200, createdDate=testing._iso(created))
        mock.in_list = {waits: {"orderStatus": state, "fillQuantity": 100}}
        said = testing._iso(created + timedelta(seconds=apart))
        mock.in_detail = {waits: {"createdDate": said}}
        if state == "Filled":  # the detail is behind the list
            mock.late = {waits: 100}
        page = await _fits(await _later(venue, first))
        assert _ids(page) == [f"{before}-100"]
        assert page.cursor == base.fills_cursor(page.fills[-1])
        assert page.incomplete == (f"dnse-{waits}",)
        mock.late, mock.in_list = {}, {}
        page = await _fits(await _later(venue, first), page.cursor)
        assert _ids(page) == [f"{same}-100", f"{after}-100", f"{waits}-200"]
        assert page.incomplete == ()

    venue = _side(False)
    run(work())


@LISTED
def test_dno_r15_an_order_that_finishes_while_dnse_answers_waits(listed: bool) -> None:
    """Each answer about the order takes 4 seconds and the order finishes just before the last one. Its
    last change is not in the future: the page ends before it, also before the fill of a later order, and
    the next read returns its fill."""

    def slowly(request: httpx.Request) -> httpx.Response | None:
        if re.search(rf"/(executions|orders)/{number}$", request.url.path):
            venue.mock.clock.advance(timedelta(seconds=4))
            last = listed or "/orders/" in request.url.path
            if last and row["orderStatus"] != "Filled":
                stamp = venue.mock._stamp()
                row.update(orderStatus="Filled", fillQuantity=200, modifiedDate=stamp)
                reports = venue.mock._executions[number]
                reports.append({**reports[0], "lastQuantity": 100, "fillQuantity": 200})
                reports[-1]["modifiedDate"] = stamp
        return inner(request)

    async def work() -> None:
        nonlocal number, row
        first = await venue.signed_in()
        now = venue.mock.clock()
        created = testing._iso(now - timedelta(seconds=10))
        number = venue.mock.past_order(
            now - timedelta(seconds=5),
            100,
            quantity=200,
            orderStatus="PartiallyFilled",
            createdDate=created,
        )
        other = f"{venue.mock.past_order(now, 100)}-100"
        row = venue.mock._orders[number]
        venue.answer = slowly
        page = await _fits(await _later(venue, first))
        assert _ids(page) == ([f"{number}-100", other] if listed else [])
        assert page.incomplete == (() if listed else (f"dnse-{number}",))
        page = await _fits(await _later(venue, first), page.cursor)
        assert (_ids(page), page.incomplete) == (
            [f"{number}-200"] if listed else [other, f"{number}-200"],
            (),
        )

    venue = _side(listed)
    number, row, inner = "", {}, venue.answer
    run(work())


@LISTED
def test_a_later_fill_is_booked_once(listed: bool, new_process: Callable[[], None]) -> None:
    """The example of DNO-R16, then drawn arrival times up to 15 minutes, by reads without a cursor and
    reads that go on from the last one, in this process and in new ones. Every fill is booked once by
    its id, and all of them are there in the end. A cursor past the fill does not return it."""
    rng, passed = random.Random(SEED), 0

    async def work() -> None:
        nonlocal passed
        mock = venue.mock
        for case in range(CASES // 8):
            mock._orders.clear(), mock._executions.clear()
            mock.clock = testing.MockClock()
            new_process()
            first = await venue.signed_in()
            one, two, three = testing.the_three_orders(mock)
            comes = 300 if case == 0 else rng.randint(70, 70 + 900)
            booked: dict[str, Any] = {}
            chain = cursor = None
            now = 0
            reads = [120, 190, 300] if case == 0 else sorted(rng.choices(range(91, 1100), k=6))
            for seconds in [*reads, *[1100] * (case > 0)]:
                mock.clock.advance(timedelta(seconds=seconds - now))
                now = seconds
                mock.late = {two: 200} if now < comes else {}
                if rng.random() < 0.4:
                    new_process()
                for start in (None, chain):
                    page = await _fits(await _later(venue, first), start)
                    for fill in page.fills:
                        assert booked.setdefault(fill.fill_id, fill) == fill
                    there = {f"{one}-100", f"{three}-100", *[f"{two}-200"] * (now >= comes)}
                    waits = now < comes and now < 70 + 120
                    if start is None:
                        whole = {f"{one}-100"} if waits else there
                        assert set(_ids(page)) == whole, (case, now, comes)
                        assert page.incomplete == ((f"dnse-{two}",) if now < comes else ())
                    else:
                        after = base.parse_cursor(start)
                        assert _ids(page) == [
                            fill.fill_id
                            for fill in sorted(booked.values(), key=base.wire.fill_key)
                            if base.wire.fill_key(fill) > after
                        ]
                chain = page.cursor
                cursor = cursor or chain
            assert sum(fill.qty for fill in booked.values()) == 400
            assert len(booked) == 3
            page = await _fits(await _later(venue, first), cursor)  # from before the fill
            if base.parse_cursor(cursor)[1] == f"{one}-100":
                assert _ids(page) == [f"{two}-200", f"{three}-100"]
            else:  # the first read went past the order, so this cursor is past its fill
                passed += 1
                assert _ids(page) == []

    venue = _side(listed)
    run(work())
    assert 10 < passed < CASES // 8 - 10


READS: dict[str, Callable[[Any], Awaitable[Any]]] = {
    "open orders": lambda c: c.open_orders(),
    "account": lambda c: c.account(),
    "find order": lambda c: c.find_order(order("lost", qty=Decimal(700)), c.now()),
    "submit": lambda c: c.submit(order("new")),
    "check": lambda c: c.check_order(order("next")),
    "cancel": lambda c: c.cancel("ours"),
}


@LISTED
@pytest.mark.parametrize("read", READS)
def test_only_the_fills_wait(read: str, listed: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    """DNO-R17 as a table: 1002 waits and 1004 is open. Each other read, an order and a cancel answer as
    they do when 1002 is complete and when it is not there, with the same requests."""

    async def one(waiting: bool, there: bool) -> tuple[Any, list[tuple[Any, ...]], Any]:
        venue, numbers = _side(listed), itertools.count(1)
        monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID(int=next(numbers), version=4))
        connector = await venue.signed_in()
        _, two, _ = testing.the_three_orders(venue.mock)
        now = venue.mock.clock()
        four = venue.mock.past_order(now, quantity=100, orderStatus="New")
        connector.remember_orders({"ours": (four, order("ours"))})
        venue.mock.clock.advance(timedelta(minutes=2))
        if not waiting:
            venue.mock.late.clear()
        if not there:
            del venue.mock._orders[two]
        venue.requests.clear()
        said = await READS[read](connector)
        sent = [(r.method, str(r.url), r.headers.raw, r.content) for r in venue.requests]
        page = await _fits(connector)
        assert page.incomplete == ((f"dnse-{two}",) if waiting else ())
        if read == "open orders":
            assert [state.venue_order_id for state in said] == [four]
        return said, sent, page

    async def work() -> None:
        said, sent, page = await one(waiting=True, there=True)
        complete, same, whole = await one(waiting=False, there=True)
        assert (said, sent) == (complete, same)
        assert (len(page.fills), len(whole.fills)) == (1, 3)
        assert sent
        assert (await one(waiting=False, there=False))[1] == sent

    run(work())


def test_the_detail_and_the_list_name_one_quantity(new_process: Callable[[], None]) -> None:
    """The examples of DNO-R18, then drawn states and quantities in the list and in the detail at drawn
    ages: a fill only when both are finished and the detail has what the list names. Else the read
    returns none of this order and names it. When both say the same, its one fill comes once."""
    rng, seen = random.Random(SEED), set()
    final = ("Filled", "Canceled", "Expired", "DoneForDay", "Rejected")

    async def read(age: float, listed: dict[str, Any], detail: dict[str, Any]) -> Any:
        """One order whose list and whose detail are as given; the page, after a later order."""
        mock = venue.mock
        mock._orders.clear(), mock.in_list.clear(), mock.in_detail.clear()
        changed = mock.clock() - timedelta(seconds=age)
        mock.past_order(changed - timedelta(minutes=5), 100)
        number = mock.past_order(changed, 60, quantity=100)
        mock.in_list[number], mock.in_detail[number] = listed, detail
        mock.past_order(changed + timedelta(seconds=1), 100)
        return number, await _fits(await _later(venue, first))

    def said(state: str, filled: int, **more: Any) -> dict[str, Any]:
        return {"orderStatus": state, "fillQuantity": filled, **more}

    async def the_examples() -> None:
        early = {"modifiedDate": "2026-03-24T02:00:00Z"}  # the list, of an order that was open then
        for listed, detail, fill in (
            (said("Canceled", 60), said("Canceled", 60), 60),
            (said("Canceled", 60), said("Canceled", 40), None),
            (said("Canceled", 60), said("PartiallyFilled", 60), None),
            (said("Canceled", 40), said("Canceled", 60), None),
            (said("Rejected", 60), said("Rejected", 40), None),
            (said("Filled", 100), said("Filled", 100), 100),
            (said("Filled", 0), said("Filled", 100), 100),
            (said("Filled", 60), said("Filled", 100), 100),
            (said("Filled", 100), said("Filled", 60), None),
            (said("PartiallyFilled", 60, **early), said("Filled", 100), None),
            (said("PartiallyFilled", 60, **early), said("Canceled", 60), None),
        ):
            for age in (0, 119, 120, 600):
                new_process()
                number, page = await read(age, listed, detail)
                ids = [f"{int(number) - 1}-100"]
                ids += [f"{number}-{fill}"] * bool(fill)
                ids += [f"{int(number) + 1}-100"] * bool(fill or age >= 120)
                assert _ids(page) == ids, (listed, detail, age)
                assert page.incomplete == (() if fill else (f"dnse-{number}",)), (listed, detail)

        # An open order in both is never waited for and not named.
        number, page = await read(0, said("PartiallyFilled", 60), said("PartiallyFilled", 60))
        assert (len(page.fills), page.incomplete) == (2, ())

    async def work() -> None:
        nonlocal first
        first = await venue.signed_in()
        await the_examples()
        for case in range(CASES // 2):
            new_process()
            states = [rng.choice((*final, "Filled", "New", "PendingCancel")) for _ in range(2)]
            amounts = [rng.choice([20, 60, 100]) for _ in range(2)]
            age = rng.choice([0, 1, 119, 120, 121, 900])
            both = [said(state, amount) for state, amount in zip(states, amounts, strict=True)]
            number, page = await read(age, *both)
            named = 100 if states[0] == "Filled" else amounts[0]
            ended = [state in final for state in states]
            unsure = states[1] == "Filled" and amounts[1] != 100
            whole = all(ended) and amounts[1] == named and not unsure
            fills = [fill.qty for fill in page.fills if fill.fill_id.startswith(f"{number}-")]
            assert fills == ([Decimal(named)] if whole else []), (case, both)
            assert bool(page.incomplete) == (any(ended) and not whole), (case, both)
            stops = bool(page.incomplete) and age < 120
            assert len(page.fills) - len(fills) == (1 if stops else 2), (case, both, age)
            seen.add((*ended, whole, stops))
            venue.mock.in_detail[number] = venue.mock.in_list[number] = said("Canceled", 60)
            for _ in range(2):  # from the start, and then from the cursor
                page = await _fits(await _later(venue, first), None if _ == 0 else page.cursor)
                fills = [fill.qty for fill in page.fills if fill.fill_id.startswith(f"{number}-")]
                assert (fills, page.incomplete) == ([] if _ else [Decimal(60)], ()), case

    venue, first = _side(False), None
    run(work())
    assert len(seen) == 8, seen


@LISTED
def test_dno_r18_an_order_that_finishes_after_the_list_is_passed_by_no_fill(listed: bool) -> None:
    """After the list, 1006 of which it has no fill gets one, and then 1005 its last one. This read
    returns neither. The next one from its cursor returns both, each once, with the same requests."""

    async def work() -> None:
        first, mock = await venue.signed_in(), venue.mock
        five = mock.past_order(mock.clock(), 60, quantity=100, orderStatus="PartiallyFilled")
        six = mock.past_order(mock.clock(), quantity=100, orderStatus="New")

        def happens() -> None:
            for number, share in ((six, 100), (five, 40)):
                mock.clock.advance(timedelta(seconds=1))
                stamp, row = mock._stamp(), mock._orders[number]
                row.update(orderStatus="Filled", fillQuantity=100, modifiedDate=stamp)
                report = dict(testing.fixture("execution")["response"]["body"]["reports"][0])
                report.update(lastQuantity=share, fillQuantity=100, modifiedDate=stamp)
                mock._executions[number].append(report)

        mock.meanwhile = happens
        _orders_asked(venue)
        page = await _fits(await _later(venue, first))
        assert _orders_asked(venue) == [five]
        assert _ids(page) == ([f"{five}-60"] if listed else [])
        assert page.incomplete == (() if listed else (f"dnse-{five}",))
        page = await _fits(await _later(venue, first), page.cursor)
        assert (_ids(page), page.incomplete) == ([f"{six}-100", f"{five}-100"], ())

    venue = _side(listed)
    run(work())


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE], ids=["sandbox", "live"])
def test_an_open_order_gives_what_the_list_names(
    side: Side, new_process: Callable[[], None], caplog: pytest.LogCaptureFixture
) -> None:
    """The examples of DNO-R19, then drawn executions, quantities in the list, clock differences and
    cursors. An execution above the list is held back for less than 2 minutes, and the page ends before
    the first one. The order is not named and nothing is logged."""
    rng, seen = random.Random(SEED), set()

    async def the_examples() -> None:
        mock, now = venue.mock, venue.mock.clock()
        number = mock.past_order(now, 60, 40, quantity=200, orderStatus="PartiallyFilled")
        mock.in_list[number] = {"fillQuantity": 60}
        later = mock.past_order(now + timedelta(microseconds=1), 100)
        cursor = None
        for seconds, ids in (
            (0, [f"{number}-60"]),
            (119, []),
            (1, [f"{number}-100", f"{later}-100"]),
        ):
            mock.clock.advance(timedelta(seconds=seconds))
            page = await _fits(await _later(venue, first), cursor)
            assert (_ids(page), page.incomplete) == (ids, ()), seconds
            cursor = page.cursor
        mock.clock = testing.MockClock()
        mock.in_list.clear()  # the next read, with a list that has it
        page = await _fits(
            await _later(venue, first), f"dnse1|{'2026-03-24T02:59:59.000000Z'}|{number}-60"
        )
        assert _ids(page) == [f"{number}-100", f"{later}-100"]
        mock.in_list[number], mock.ahead = {"fillQuantity": 60}, None  # a new process has no clock
        new_process()
        page = await _fits(await _later(venue, first))
        assert _ids(page) == [f"{number}-60", f"{number}-100", f"{later}-100"]

    async def work() -> None:
        nonlocal first
        first, mock = await venue.signed_in(), venue.mock
        if side is Side.LIVE:
            assert first.authenticated
        await the_examples()
        for case in range(CASES // 2):
            mock._orders.clear(), mock._executions.clear(), mock.in_list.clear()
            new_process()
            ahead = rng.choice([0, 0, 240, -240, 301, None])
            mock.ahead = None if ahead is None else timedelta(seconds=ahead)
            now = mock.clock() + timedelta(seconds=ahead or 0)
            ages = sorted(rng.choices([0, 1, 60, 118, 119, 120, 121, 700], k=rng.randint(1, 4)))[
                ::-1
            ]
            if rng.random() < 0.1:
                ages[-1] = rng.choice([-1, -3600])
            parts = [100 * rng.randint(1, 3) for _ in ages]
            state = rng.choice(["PartiallyFilled", "New", "PendingCancel", "Settling"])
            number = mock.past_order(now, *parts, quantity=sum(parts) + 100, orderStatus=state)
            for report, age in zip(mock._executions[number], ages, strict=True):
                report["modifiedDate"] = base.wire.fill_key(
                    SimpleNamespace(at=now - timedelta(seconds=age), fill_id="")
                )[0]
            named = rng.choice([*itertools.accumulate(parts), 50, 150])
            mock.in_list[number] = {"fillQuantity": named}
            other = mock.past_order(now - timedelta(seconds=rng.choice([0, 1, 119, 500])), 100)
            known = ahead is not None and abs(ahead) <= 300
            totals = list(itertools.accumulate(parts))
            shown, held = [], []
            for report, age, total in zip(mock._executions[number], ages, totals, strict=True):
                late = total > named and known and -1 <= age < 120
                (held if late else shown).append((report["modifiedDate"], f"{number}-{total}"))
            shown.append((mock._executions[other][0]["modifiedDate"], f"{other}-100"))
            start = rng.choice([("", ""), *shown])
            cursor = "|".join(("dnse1", *start)) if start[0] else None
            end = min(held)[0] if held else "9"
            wanted = [one[1] for one in sorted(shown) if one > start and one[0] < end]
            connector = await venue.signed_in()
            caplog.clear()
            page = await _fits(connector, cursor)
            assert _ids(page) == wanted, (case, ages, parts, named, ahead)
            assert page.cursor == (base.fills_cursor(page.fills[-1]) if wanted else cursor), case
            assert (page.incomplete, _incomplete_lines(caplog)) == ((), []), case
            seen.add((bool(held), len(wanted) < len(shown), known))

    venue, first = _side(True, side), None
    run(work())
    assert len(seen) == 6, seen


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE], ids=["sandbox", "live"])
def test_dno_r19_one_share_above_the_list(side: Side) -> None:
    """The list names 60 shares of an open order, and its executions add up to 60 and then to 61: the page
    has the 60 and ends before the one share. The next read, with a list that names 61, returns it."""

    async def work() -> None:
        first, mock = await venue.signed_in(), venue.mock
        now = mock.clock()
        number = mock.past_order(now, 60, 1, quantity=200, orderStatus="PartiallyFilled")
        later = mock.past_order(now + timedelta(microseconds=1), 100)
        mock.in_list[number] = {"fillQuantity": 60}
        page = await _fits(await _later(venue, first))
        assert (_ids(page), page.incomplete) == ([f"{number}-60"], ())
        assert page.cursor == base.fills_cursor(page.fills[-1])
        mock.clock.advance(timedelta(seconds=1))
        mock.in_list[number] = {"fillQuantity": 61}
        page = await _fits(await _later(venue, first), page.cursor)
        assert (_ids(page), page.incomplete) == ([f"{number}-61", f"{later}-100"], ())
        assert [fill.qty for fill in page.fills] == [Decimal(1), Decimal(100)]

    venue = _side(True, side)
    run(work())


#: What the three orders of the examples give at each time, in seconds after 10:00:00: the orders whose
#: fills are in the page of a read without a cursor, whether 1002 is named, and the journal after it.
THE_READS = ((120, "1", True, "1"), (190, "13", True, "13"), (300, "123", False, "123"))


async def _read_the_three_orders(accounts: Accounts, seconds: int, cursor: str | None) -> Any:
    """The page of one read by a new connector at that time, and all that vth has stored then."""
    accounts.venue.mock.late = {"1002": 200} if seconds < 300 else {}
    _, page = await _read_once(accounts, cursor)
    return page, [(fill["fill_id"], fill["qty"]) for fill in _fills(accounts.process())]


def the_three_orders_in_a_new_process(home: str, listed: bool, seconds: int) -> None:
    """What each new Python process of the next test does: it prints the page and the journal."""

    async def work() -> None:
        accounts = Accounts(Path(home), prices=True)
        Partly(accounts, listed)
        testing.the_three_orders(accounts.venue.mock)
        accounts.clock.advance(timedelta(seconds=seconds))
        async with accounts.process() as service:
            await accounts.sign_in(service)
        print(json.dumps(await _read_the_three_orders(accounts, seconds, None)))

    run(work())


@LISTED
@pytest.mark.parametrize("processes", ["one-process", "new-processes"])
def test_dno_r14_through_the_service_the_three_orders(
    tmp_path: Path, processes: str, listed: bool
) -> None:
    """The three orders of the examples through vth's connector service, read at 10:02:00, 10:03:10 and
    10:05:00: the pages of the rules, and each fill once in the journal."""
    said: list[Any] = []

    async def in_one_process() -> None:
        accounts = Accounts(tmp_path, prices=True)
        Partly(accounts, listed)
        testing.the_three_orders(accounts.venue.mock)
        async with accounts.process() as service:
            await accounts.sign_in(service)
        now, first = 0, None
        for seconds, *_ in THE_READS:
            accounts.clock.advance(timedelta(seconds=seconds - now))
            now = seconds
            said.append(await _read_the_three_orders(accounts, seconds, None))
            first = first or said[0][0]["cursor"]
        page, stored = await _read_the_three_orders(accounts, now, first)  # on from the first page
        assert [fill["fill_id"] for fill in page["fills"]] == ["1002-200", "1003-100"]
        assert len(stored) == 3

    if processes == "one-process":
        run(in_one_process())
    else:
        for seconds, *_ in THE_READS:
            done = subprocess.run(
                [sys.executable, "-c", "import json, sys, test_order_rules as t\n"
                 "t.the_three_orders_in_a_new_process(*json.loads(sys.argv[1]))",
                 json.dumps([str(tmp_path), listed, seconds])],
                capture_output=True, text=True, timeout=120,
                env={**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, sys.path))},
            )  # fmt: skip
            assert done.returncode == 0, done.stderr[-2000:]
            said.append(json.loads(done.stdout))
    fills = {"1": ("1001-100", "100"), "2": ("1002-200", "200"), "3": ("1003-100", "100")}
    for (seconds, shown, named, booked), (page, stored) in zip(THE_READS, said, strict=True):
        ids = [fills[number][0] for number in shown]
        assert [fill["fill_id"] for fill in page["fills"]] == ids, seconds
        assert page["cursor"].endswith(f"|{ids[-1]}")
        assert page.get("incomplete") == (["dnse-1002"] if named else None), seconds
        assert sorted(tuple(one) for one in stored) == [fills[number] for number in booked], seconds


# ------------------ DNO-R4 to DNO-R6: an order is named by its number, its day and its send time


def _utc(text: str) -> datetime:
    """A time of DNSE's day, UTC+7, as ``28 10:00:00`` of December 2026."""
    day, _, clock = text.partition(" ")
    return datetime.fromisoformat(f"2026-12-{day}T{clock}+07:00").astimezone(UTC)


async def _goes_on(read: Callable[[], Awaitable[Any]]) -> Any:
    """What the read returns: the rule about the send time stops no read, whatever DNSE says."""
    try:
        return await read()
    except Exception as stopped:
        raise AssertionError(f"the read was stopped: {stopped!r}") from stopped


class SentOrder:
    """One order of this home at DNSE's stand-in, which then says another creation time or content of it.

    ``later`` asks in new processes: a connector that has the stored sign-in, and the order and its send
    time from vth. Without it the connector that sent the order is asked.
    """

    def __init__(self, venue: Venue, sender: Any) -> None:
        self.venue, self.sender = venue, sender
        self.name, self.number, self.sent = "", "", ORDER
        self.sent_at = venue.mock.clock()

    async def submit(self, name: str) -> None:
        """Send ``ORDER`` as ``name``: the only order that DNSE has now."""
        self.sender._session.expires_at = self.venue.mock.clock() + LIFE
        self.venue.mock._orders.clear()
        self.name, self.sent = name, order(name)
        ack = await self.sender.submit(self.sent)
        self.number, self.sent_at = ack.venue_order_id, ack.submitted_at

    def says(self, created: Any, **changes: Any) -> None:
        """From now on DNSE says this of the order: ``created`` is a time, or what stands for one."""
        if isinstance(created, datetime):
            created = created.astimezone(UTC).isoformat(timespec="milliseconds")
            created = created.replace("+00:00", "Z")
        row = self.venue.mock._orders[self.number]
        row.update({"createdDate": created, **changes})

    async def asked_by(self, *, later: bool) -> Any:
        """The connector that is asked."""
        self.sender._session.expires_at = self.venue.mock.clock() + LIFE
        if not later:
            return self.sender
        connector = await _next_process(self.venue, self.sender)
        connector.remember_send_times({self.name: self.sent_at})
        connector.remember_orders({self.name: (self.number, self.sent)})
        return connector

    async def names(self, connector: Any, *, find: bool = True) -> set[str]:
        """The names that the reads give the order: open, filled and, with ``find``, looked for by its id."""
        row = self.venue.mock._orders[self.number]
        row.update(orderStatus="New", fillQuantity=0)
        (state,) = await _goes_on(connector.open_orders)
        row.update(orderStatus="Filled", fillQuantity=row["quantity"])
        (fill,) = (await _goes_on(lambda: connector.fills_since(None))).fills
        assert fill.fill_id == f"{self.number}-{row['quantity']}"  # its fill is there in any case
        found = await connector.find_order(self.sent, self.sent_at) if find else None
        row.update(orderStatus="New", fillQuantity=0)
        said = {state.client_order_id, fill.client_order_id}
        if found is None:  # the order that DNSE has is not the one that is looked for
            return said
        assert found.venue_order_id == self.number
        return said | {found.client_order_id}


def test_an_order_is_named_by_number_day_and_send_time(new_process: Callable[[], None]) -> None:
    """Drawn creation times around the send, drawn clocks of DNSE, and the content that was sent or another
    one, in the process that sent the order and in a new one. The order has our id when its content is
    that of the order and DNSE created it at most 5 minutes before or after the send. A clock of DNSE
    that is ahead moves the later limit, one that is behind the earlier one."""
    rng = random.Random(SEED)
    others = {"symbol": "HPG", "side": "NS", "quantity": 200, "price": 25100}
    seen = set()

    async def work() -> None:
        sent = SentOrder(venue, await venue.signed_in())
        # The example of the rule: 28 December 10:00:00, created 2 seconds later or on the next day.
        venue.mock.clock._now = _utc("28 10:00:00")
        await sent.submit("c-1")
        assert (sent.number, sent.sent_at) == ("1001", _utc("28 10:00:00"))
        for later in (False, True):
            sent.says(_utc("28 10:00:02"))
            assert await sent.names(await sent.asked_by(later=later)) == {"c-1"}
            sent.says(_utc("29 09:15:00"))
            assert await sent.names(await sent.asked_by(later=later)) == {"dnse-1001"}

        for case in range(CASES):
            if case % 50 == 0:
                sent.sender = await _next_process(venue, sent.sender)
            await sent.submit(f"case{case}")
            new_process()
            away = rng.choice([0, 0, rng.randint(-300, 300)])
            venue.mock.ahead = timedelta(seconds=away)
            first, last = -300 + min(0, away), 300 + max(0, away)
            apart = rng.choice(
                [
                    first,
                    first - 1,
                    last,
                    last + 1,
                    rng.randint(-900, 900),
                    rng.randint(-90000, 90000),
                ]
            )
            changed = rng.sample(list(others), rng.choice([0, 0, 0, 1, 2]))
            created = sent.sent_at + timedelta(seconds=apart)
            sent.says(created, **{name: others[name] for name in changed})
            ours = first <= apart <= last and not changed
            later = rng.random() < 0.5
            names = await sent.names(await sent.asked_by(later=later))
            assert names == {sent.name if ours else f"dnse-{sent.number}"}, (
                case,
                away,
                apart,
                later,
            )
            seen.add((ours, later))

    venue = Venue(Side.SANDBOX)
    run(work())
    assert seen == {(ours, later) for ours in (True, False) for later in (True, False)}


@pytest.mark.parametrize("later", [False, True], ids=["one-process", "a-new-one"])
@pytest.mark.parametrize(
    ("ahead", "first", "last"),
    [
        (0, -300, 300),
        (240, -300, 540),
        (-240, -540, 300),
        (300, -300, 600),
        (-300, -600, 300),
        (None, -300, 300),  # DNSE's answers have no Date
        (301, -300, 300),  # more than 5 minutes is no measurement of the clocks
        (-301, -300, 300),
    ],
)
def test_dno_r4_exactly_5_minutes_and_one_second_more(
    ahead: int | None, first: int, last: int, later: bool
) -> None:
    """``ahead``: how far DNSE's clock is ahead of ours. No read is stopped by the rule."""

    async def work() -> None:
        sent = SentOrder(venue, await venue.signed_in())
        venue.mock.ahead = None if ahead is None else timedelta(seconds=ahead)
        for apart, ours in (
            (first, True),
            (first - 0.001, False),
            (first - 1, False),
            (last, True),
            (last + 0.001, False),
            (last + 1, False),
            (0, True),
        ):
            await sent.submit(f"at {apart}")
            sent.says(sent.sent_at + timedelta(seconds=apart))
            asked = await sent.asked_by(later=later)
            names = await sent.names(asked, find=ahead is None or abs(ahead) <= 300)
            assert names == {sent.name if ours else f"dnse-{sent.number}"}, apart

    venue = Venue(Side.SANDBOX)
    run(work())


@pytest.mark.parametrize("later", [False, True], ids=["one-process", "a-new-one"])
@pytest.mark.parametrize(
    ("sent_at", "created", "ours"),
    [
        ("28 20:00:00", "28 20:00:02", True),  # taken in the evening for the next day
        ("28 23:58:00", "29 00:01:00", True),  # the day follows from the time
        ("28 20:00:00", "29 09:00:00", False),
        ("28 09:15:00", "28 14:15:00", False),  # the same day is not enough
    ],
)
def test_dno_r4_the_day_follows_from_the_send_time(
    sent_at: str, created: str, ours: bool, later: bool
) -> None:
    """Read on 29 December at 09:30. There is no rule "sent today"."""

    async def work() -> None:
        clock = venue.mock.clock
        clock._now = _utc(sent_at)
        sent = SentOrder(venue, await venue.signed_in())
        await sent.submit("c-1")
        sent.says(_utc(created))
        clock._now = _utc("29 09:30:00")
        connector = await sent.asked_by(later=later)
        assert await sent.names(connector, find=False) == {"c-1" if ours else "dnse-1001"}
        code, methods = ("ok", ["DELETE"]) if ours else ("ORDER_UNKNOWN", [])
        _asked(venue)
        assert await outcome(connector.cancel("c-1")) == code
        assert [method for method, _ in _asked(venue) if method != "GET"] == methods

    venue = Venue(Side.SANDBOX)
    run(work())


def test_dno_r4_a_number_that_dnse_gave_again() -> None:
    """``c-1`` and ``c-2``, equal orders of two days with number 1001. The number is that of the last one,
    in the process that sent both and in a new one, and it names only the order of its own day."""

    async def work() -> None:
        first = connector = await venue.signed_in()
        times = {}
        for name in ("c-1", "c-2"):
            venue.mock._orders.clear()
            venue.mock._next_order = 1001
            venue.mock.clock.advance(timedelta(days=1))
            connector._session.expires_at = venue.mock.clock() + LIFE
            ack = await connector.submit(order(name))
            assert ack.venue_order_id == "1001"
            times[name] = ack.submitted_at
        later = await _next_process(venue, first)
        later.remember_send_times(times)
        later.remember_orders({"c-2": ("1001", order("c-2"))})  # vth gives the last owner alone
        row = venue.mock._orders["1001"]
        for connector in (first, later):
            for day, name in (("c-2", "c-2"), ("c-1", "dnse-1001")):
                row["createdDate"] = times[day].isoformat().replace("+00:00", "Z")
                (state,) = await connector.open_orders()
                assert state.client_order_id == name
                assert await outcome(connector.check_cancel("c-1")) == "ORDER_UNKNOWN"
                wanted = "ok" if name == "c-2" else "ORDER_UNKNOWN"
                assert await outcome(connector.check_cancel("c-2")) == wanted
        assert venue.writes("DELETE") == []

    venue = Venue(Side.SANDBOX)
    run(work())


def test_dno_r4_a_lost_order_is_found_under_the_number_of_an_older_one() -> None:
    """``c-1`` of yesterday had number 1001. ``c-2`` is equal, its answer was lost, and DNSE gave it the
    number again: the order of the book is ``c-2``."""

    async def work() -> None:
        sent = SentOrder(venue, await venue.signed_in())
        await sent.submit("c-1")
        venue.mock.clock.advance(timedelta(days=1))
        now = venue.mock.clock()
        sent.says(now)
        for later in (False, True):
            connector = await sent.asked_by(later=later)
            state = await connector.find_order(order("c-2"), now)
            assert (state.client_order_id, state.venue_order_id) == ("c-2", "1001")
            assert await connector.find_order(order("c-3", qty=Decimal(200)), now) is None

    venue = Venue(Side.SANDBOX)
    run(work())


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE], ids=["sandbox", "live"])
def test_dno_r4_one_order_that_does_not_fit_stops_no_other(
    side: Side, caplog: pytest.LogCaptureFixture
) -> None:
    """Six orders of this home in one read, with creation times that fit, that do not, that are not there
    and that cannot be read. Each read ends well and gives all of them. A time that cannot be read is in
    doubt: where the time decides, the order is not named ours."""
    out_of_the_calendar = "9999-12-31T23:59:59Z"

    async def work() -> None:
        first = await venue.signed_in()
        now = venue.mock.clock()
        day_before = (now - timedelta(days=1)).isoformat().replace("+00:00", "Z")
        said = [_iso(now), day_before, None, "yesterday", out_of_the_calendar, _iso(now)]
        numbers = [venue.order(filled=False) for _ in said]
        sent = {f"c-{n}": (n, order(f"c-{n}", limit_price=Decimal(23000))) for n in numbers}
        for number, created in zip(numbers, said, strict=True):
            venue.mock._orders[number]["createdDate"] = created
        fit = {numbers[0], numbers[2], numbers[5]} if side is Side.SANDBOX else set(numbers)
        connector = await _later(venue, first)
        connector.remember_send_times(dict.fromkeys(sent, now))
        connector.remember_orders(sent)
        wanted = {n: f"c-{n}" if n in fit else f"dnse-{n}" for n in numbers}
        for read in (connector.open_orders, lambda: connector.fills_since(None)):
            caplog.clear()
            page = await _goes_on(read)
            states = getattr(page, "fills", page)
            named = {
                getattr(s, "venue_order_id", None) or s.fill_id.split("-")[0]: s.client_order_id
                for s in states
            }
            assert named == wanted
            call = "orders" if states is page else "fills"
            assert _send_time_lines(caplog) == [_send_time_line(side, call, "other_day", 2)]
            for number in numbers:
                venue.mock.fill(number)

    def _iso(moment: datetime) -> str:
        return moment.isoformat().replace("+00:00", "Z")

    venue = Venue(side)
    run(work())


def test_dno_r4_the_name_in_memory_follows_the_send_time(new_process: Callable[[], None]) -> None:
    """A settled order is answered from memory, and its name is worked out at each read: with a send time
    that fits, one that does not, none, and one that comes later to the same connector."""

    async def work() -> None:
        first = await venue.signed_in()
        now = venue.mock.clock()
        number = venue.mock.past_order(now - timedelta(minutes=9), 100)
        created = now - timedelta(minutes=10)
        for turn, (at, name) in enumerate(
            (
                (created, "ours"),
                (created - timedelta(days=1), f"dnse-{number}"),
                (None, "ours"),
                (created + timedelta(minutes=5), "ours"),
                (created + timedelta(minutes=5, seconds=1), f"dnse-{number}"),
            )
        ):
            connector = await _next_process(venue, first)
            connector.remember_send_times({} if at is None else {"ours": at})
            connector.remember_orders({"ours": (number, order("ours"))})
            _asked(venue)
            (fill,) = (await connector.fills_since(None)).fills
            assert fill.client_order_id == name, turn
            assert bool(_orders_asked(venue)) is (turn == 0)
        connector.remember_send_times({"ours": created})
        connector.remember_orders({"ours": (number, order("ours"))})
        (fill,) = (await connector.fills_since(None)).fills
        assert fill.client_order_id == "ours"

    venue = Venue(Side.SANDBOX, prices=True)
    run(work())


def test_dno_r4_the_sender_keeps_the_time_of_its_own_answer() -> None:
    """The process that sent the order goes by its own acknowledgement, in the whole seconds in which vth
    stores it, so that the next process gives the same name. A repeat and vth's times change nothing."""

    async def work() -> None:
        sent = SentOrder(venue, await venue.signed_in())
        venue.mock.ahead = None  # DNSE's Date has whole seconds, so it would be 0.9 seconds behind
        sent.sender._last_skew = None
        venue.mock.clock.advance(timedelta(milliseconds=900))
        await sent.submit("c-1")
        whole = sent.sent_at.replace(microsecond=0)
        sent.sent_at = whole  # what the next process gets from vth
        venue.mock.clock.advance(timedelta(minutes=20))
        assert (await sent.sender.submit(sent.sent)).duplicate
        sent.sender.remember_send_times({"c-1": whole + timedelta(days=1)})
        sent.sender.remember_orders({"c-1": ("1001", sent.sent)})
        for apart, ours in ((-300, True), (-300.001, False), (300, True), (300.001, False)):
            sent.says(whole + timedelta(seconds=apart))
            for later in (False, True):
                names = await sent.names(await sent.asked_by(later=later))
                assert names == {"c-1" if ours else "dnse-1001"}, (apart, later)

    venue = Venue(Side.SANDBOX)
    run(work())


def test_cancel_uses_the_send_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drawn creation times and clocks of DNSE, open and filled orders, with and without a check before,
    in the process that sent the order and in a new one. A cancel request goes out only for an open order
    whose creation time fits. Every other cancel is ``ORDER_UNKNOWN`` with no cancel request."""
    rng = random.Random(SEED)
    ends = set()

    async def work() -> None:
        sent = SentOrder(venue, await venue.signed_in())
        # The example of the rule: 28 December 10:00:00, created 2 seconds later or on the next day.
        clocks.wall._now = _utc("28 10:00:00")
        for later in (False, True):
            for created, code, writes in (
                ("29 09:15:00", "ORDER_UNKNOWN", ()),
                ("28 10:00:02", "ok", ("DELETE",)),
            ):
                await sent.submit(f"{created} {later}")
                sent.says(_utc(created))
                connector = await sent.asked_by(later=later)
                reads = ["GET"] * (1 + later)
                ended, words, _ = await _said(partial(connector.cancel, sent.name))
                assert (ended, "Nothing was cancelled" in words) == (code, code != "ok")
                assert [method for method, _ in _asked(venue)][-len(reads) - len(writes) :] == [
                    *reads,
                    *writes,
                ]

        for case in range(CASES):
            if case % 50 == 0:
                sent.sender = await _next_process(venue, sent.sender)
            await sent.submit(f"case{case}")
            away = rng.choice([0, rng.randint(-300, 300)])
            venue.mock.ahead = timedelta(seconds=away)
            first, last = -300 + min(0, away), 300 + max(0, away)

            def at_dnse(first: int = first, last: int = last) -> bool:
                """DNSE's order gets a drawn time and state; whether it can be cancelled."""
                apart = rng.choice(
                    [0, first, first - 1, last, last + 1, rng.randint(-90000, 90000)]
                )
                status = rng.choice(["New", "New", "PartiallyFilled", "Filled"])
                sent.says(sent.sent_at + timedelta(seconds=apart), orderStatus=status)
                return first <= apart <= last and status != "Filled"

            later = rng.random() < 0.5
            connector = await sent.asked_by(later=later)
            good, passed, reads = at_dnse(), False, ["GET"] * (1 + later)
            if rng.random() < 0.7:
                code = "ok" if good else "ORDER_UNKNOWN"
                await _ends(venue, connector.check_cancel(sent.name), *reads, code=code)
                passed, reads = good, reads[:1]
            clocks.move(away := rng.choice([0, 60, 61]))
            if rng.random() < 0.3:
                good = at_dnse()  # it changed after the check
            if passed and away <= 60:
                await _ends(venue, connector.cancel(sent.name), "DELETE")
                ends.add("at once")
                continue
            code = "ok" if good else "ORDER_UNKNOWN"
            writes = ["DELETE"] * good
            await _ends(venue, connector.cancel(sent.name), *reads, *writes, code=code)
            ends.add(code)

    venue = Venue(Side.SANDBOX)
    clocks = HandClocks(monkeypatch, venue)
    run(work())
    assert ends == {"at once", "ok", "ORDER_UNKNOWN"}


def test_dno_r5_a_check_is_about_the_send_time_too() -> None:
    """vth gives another send time between the check and the cancel: the order is read again."""

    async def work() -> None:
        sent = SentOrder(venue, await venue.signed_in())
        for before, then, code, writes in (
            (None, timedelta(days=-1), "ORDER_UNKNOWN", ()),
            (timedelta(0), timedelta(minutes=6), "ORDER_UNKNOWN", ()),
            (timedelta(minutes=1), timedelta(0), "ok", ("DELETE",)),
        ):
            await sent.submit(f"{before} {then}")
            connector = await _next_process(venue, sent.sender)
            await connector.account()
            for moved, call, methods, ended in (
                (before, connector.check_cancel, ("GET",), "ok"),
                (then, connector.cancel, ("GET", *writes), code),
            ):
                times = {} if moved is None else {sent.name: sent.sent_at + moved}
                connector.remember_send_times(times)
                connector.remember_orders({sent.name: (sent.number, sent.sent)})
                await _ends(venue, call(sent.name), *methods, code=ended)

    venue = Venue(Side.SANDBOX)
    run(work())


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE], ids=["sandbox", "live"])
@pytest.mark.parametrize("checked", [True, False], ids=["as-shipped", "before-the-gate"])
def test_without_a_time_the_content_decides(
    side: Side, checked: bool, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The table of the rule: the environment, whether the time was checked there, the send time and the
    creation time, each there or not, and the content that was sent or another one."""
    assert base._TIME_DECIDES == {Environment.SANDBOX}
    if not checked:
        monkeypatch.setattr(base, "_TIME_DECIDES", frozenset())

    async def work() -> None:
        first = await venue.signed_in()
        now = venue.mock.clock()
        number, decides = venue.order(filled=False), checked and side is Side.SANDBOX
        row = venue.mock._orders[number]
        near, a_day = (
            (now + away).isoformat().replace("+00:00", "Z")
            for away in (timedelta(seconds=2), timedelta(days=1))
        )
        for at, created, price in itertools.product(
            (now, None), (near, a_day, None, ""), (23000, 23100)
        ):
            row.update(createdDate=created, price=price, orderStatus="New", fillQuantity=0)
            connector = await _later(venue, first)
            connector.remember_send_times({} if at is None else {"c-1": at})
            connector.remember_orders({"c-1": (number, order("c-1", limit_price=Decimal(23000)))})
            differs = at is not None and created == a_day and price == 23000
            ours = price == 23000 and not (differs and decides)
            what = (at, created, price)
            caplog.clear()
            (state,) = await connector.open_orders()
            assert state.client_order_id == ("c-1" if ours else f"dnse-{number}"), what
            line = [_send_time_line(side, "orders", "other_day")] if differs else []
            assert _send_time_lines(caplog) == line, what
            if side is Side.SANDBOX:
                ended = "ok" if ours else "ORDER_UNKNOWN"
                assert await outcome(connector.check_cancel("c-1")) == ended, what

    venue = Venue(side)
    run(work())


def test_dno_r6_live_is_never_an_environment_in_which_the_time_decides(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Drawn creation times up to 400 days from the send on live, with the constant as it is shipped: the
    order keeps our id, every read ends well, and a time that does not fit is one line in the log."""
    assert Environment.LIVE not in base._TIME_DECIDES
    rng = random.Random(SEED)

    async def work() -> None:
        connector = await venue.signed_in()
        now, number = venue.mock.clock(), venue.order(filled=False)
        connector.remember_send_times({"c-1": now})
        connector.remember_orders({"c-1": (number, order("c-1", limit_price=Decimal(23000)))})
        for _ in range(CASES):
            apart = rng.choice([-1, 1]) * 10 ** rng.uniform(0, 7.5)
            at = now + timedelta(seconds=apart)
            venue.mock._orders[number]["createdDate"] = at.isoformat().replace("+00:00", "Z")
            caplog.clear()
            (state,) = await connector.open_orders()
            assert state.client_order_id == "c-1", apart
            assert len(_send_time_lines(caplog)) == (abs(at - now) > timedelta(minutes=5)), apart

    venue = Venue(Side.LIVE)
    run(work())


def _send_time_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The whole lines about a send time."""
    found = [r for r in caplog.records if "send_time" in r.getMessage()]
    assert all(record.levelno == logging.WARNING for record in found)
    return [record.getMessage() for record in found]


def _send_time_line(side: Side, call: str, apart: str, orders: int = 1) -> str:
    """The event and its five other fields, and nothing else."""
    return (
        f"event=dnse_send_time_differs connector={CLASSES[side].id} environment={side.name.lower()} "
        f"call={call} apart={apart} orders={orders}"
    )


def test_dno_r6_the_line_has_six_fields_and_there_is_one_for_a_call(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each call says one line, about the largest difference and with the number of the orders. No line has
    a value of an order or an account, whatever its level."""
    caplog.set_level(logging.DEBUG)

    async def work() -> None:
        first = await venue.signed_in()
        now = venue.mock.clock()
        numbers = [venue.order(filled=False) for _ in range(3)]
        sent = {f"ours-{n}": (n, order(f"ours-{n}", limit_price=Decimal(23000))) for n in numbers}

        def created(*apart: int) -> None:
            for number, seconds in zip(numbers, apart, strict=True):
                at = (now + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")
                venue.mock._orders[number]["createdDate"] = at

        for apart, word, count in (
            ((301, 0, 0), "under_1h", 1),
            ((-3599, 300, -301), "under_1h", 2),
            ((3600, -301, 0), "same_day", 2),
            ((400, 7200, 86400), "other_day", 3),
            ((0, 300, -300), "", 0),
        ):
            connector = await _later(venue, first)
            connector.remember_send_times(dict.fromkeys(sent, now))
            connector.remember_orders(sent)
            created(*apart)
            calls: dict[str, Callable[[], Awaitable[Any]]] = {
                "orders": connector.open_orders,
                "find": lambda c=connector: c.find_order(order("never", qty=Decimal(900)), now),
                "fills": lambda c=connector: c.fills_since(None),
            }
            for call, read in calls.items():
                for number in numbers:
                    row = venue.mock._orders[number]
                    row.update(orderStatus="New", fillQuantity=0)
                    if call == "fills":
                        venue.mock.fill(number)
                caplog.clear()
                await read()
                line = [_send_time_line(venue.side, call, word, count)] if count else []
                assert _send_time_lines(caplog) == line, (call, apart)
                own = [r.getMessage() for r in caplog.records if r.name == base.__name__]
                for value in (*numbers, "ours", "ACB", "23000", "2026-", "0000000001", "main"):
                    assert value not in "\n".join(own), value

        if venue.side is Side.LIVE:
            return
        created(-301, 0, 0)
        for number in numbers:
            venue.mock._orders[number].update(orderStatus="New", fillQuantity=0)
        connector = await _later(venue, first)
        connector.remember_send_times(dict.fromkeys(sent, now))
        connector.remember_orders(sent)
        for call in (connector.check_cancel, connector.cancel):
            for name, lines in (
                (f"ours-{numbers[0]}", [_send_time_line(venue.side, "cancel", "under_1h")]),
                (f"ours-{numbers[1]}", []),
            ):
                caplog.clear()
                assert await outcome(call(name)) == ("ORDER_UNKNOWN" if lines else "ok")
                assert _send_time_lines(caplog) == lines

    for side in (Side.SANDBOX, Side.LIVE):
        venue = Venue(side)
        run(work())


@pytest.mark.parametrize(
    ("sent_at", "created", "word"),
    [
        ("28 23:30:00", "29 01:00:00", "other_day"),  # one day in UTC
        ("28 06:00:00", "28 08:00:00", "same_day"),  # two days in UTC
    ],
)
def test_dno_r6_a_day_of_the_line_is_one_at_dnse(
    caplog: pytest.LogCaptureFixture, sent_at: str, created: str, word: str
) -> None:
    async def work() -> None:
        first = await venue.signed_in()
        number = venue.order(filled=False)
        venue.mock._orders[number]["createdDate"] = _utc(created).isoformat()
        connector = await _later(venue, first)
        connector.remember_send_times({"c-1": _utc(sent_at)})
        connector.remember_orders({"c-1": (number, order("c-1", limit_price=Decimal(23000)))})
        await connector.open_orders()
        assert _send_time_lines(caplog) == [_send_time_line(Side.SANDBOX, "orders", word)]

    venue = Venue(Side.SANDBOX)
    run(work())


def test_dno_r6_the_line_is_there_when_the_read_fails_later(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The first order of the read has another creation time, and DNSE does not answer about the second."""

    def answer(request: httpx.Request) -> httpx.Response | None:
        if request.url.path.endswith(f"/{numbers[1]}"):
            raise httpx.ReadTimeout("no answer", request=request)
        return None

    async def work() -> None:
        connector = await venue.signed_in()
        numbers.extend(venue.order() for _ in range(2))
        day_before = venue.mock.clock() - timedelta(days=1)
        connector.remember_send_times({"c-1": day_before})
        connector.remember_orders({"c-1": (numbers[0], order("c-1", limit_price=Decimal(23000)))})
        venue.answer = answer
        assert await outcome(connector.fills_since(None)) == "VENUE_UNAVAILABLE"
        assert _send_time_lines(caplog) == [_send_time_line(Side.SANDBOX, "fills", "other_day")]
        venue.answer = lambda _request: None
        names = [fill.client_order_id for fill in (await connector.fills_since(None)).fills]
        assert names == [f"dnse-{number}" for number in numbers]

    venue, numbers = Venue(Side.SANDBOX), []  # type: tuple[Venue, list[str]]
    run(work())


def test_an_order_of_an_earlier_day_is_not_said_to_be_gone() -> None:
    """The sandbox lists orders of earlier days too, so the words do not say that DNSE has them no more."""

    async def work() -> None:
        connector = await venue.signed_in()
        yesterday = venue.mock.clock() - timedelta(days=1)
        _asked(venue)
        code, words, details = await _said(partial(connector.find_order, ORDER, yesterday))
        assert (code, details["reason"], _asked(venue)) == ("ORDER_UNKNOWN", "day_over", [])
        assert "no longer" not in words
        assert "only orders of today are looked for" in words

    venue = Venue(Side.SANDBOX)
    run(work())


# ------------------------------------------ the way through vth: its send times, checks and journals


class NoSendTimes:
    """In place of ``RemembersSendTimes`` in vth's service: a vth without FINAL-7101 asks for no times."""


@pytest.fixture(params=["send-times", "no-send-times"])
def gives_times(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> bool:
    """Whether vth gives the send times."""
    if request.param == "no-send-times":
        monkeypatch.setattr(service_module, "RemembersSendTimes", NoSendTimes)
    return bool(request.param == "send-times")


def _sent_rows(service: ConnectorService) -> list[tuple[str, str, bool, bool]]:
    """What the order audit says: action, client id, whether it was sent and whether it was a dry run."""
    rows = service.audit(Accounts.sandbox).read()
    return [(r["action"], r["client_order_id"], r["sent"], r["dry_run"]) for r in rows]


def the_sent_order_in_a_new_process(home: str, created: str, old_row: bool) -> None:
    """What the new Python process of the next test does: DNSE has the order 1001 of the home, created
    then. It prints the names of its reads, how the cancel ended, and the cancel requests."""

    async def work() -> None:
        accounts = Accounts(Path(home), prices=True)
        mock, parts = accounts.venue.mock, Partly(accounts, True)
        mock.clock._now = datetime.fromisoformat(created) + timedelta(minutes=30)
        number = accounts.venue.order(filled=False, quantity=200)
        mock._orders[number].update(price=25000, createdDate=created)
        async with accounts.process() as service:
            await accounts.sign_in(service)
            if old_row:
                path = service.audit(accounts.sandbox).path
                text = path.read_text("utf-8")
                assert '"submitted_at"' in text
                path.write_text(text.replace('"submitted_at"', '"another_name"'), "utf-8")
            (state,) = await service.open_orders(accounts.sandbox)
            parts.fill(number, 100)
            (fill,) = (await service.fills(accounts.sandbox))["fills"]
            ended = await outcome(service.cancel(accounts.sandbox, "c-1"))
        names = [state["client_order_id"], fill["client_order_id"]]
        booked, (*_, last) = _journal(accounts.process()), _sent_rows(accounts.process())
        print(json.dumps([names, booked, ended, len(accounts.venue.writes("DELETE")), last[:3]]))

    run(work())


@pytest.mark.parametrize(
    ("after", "old_row", "ours"),
    [(2, False, True), (86400, False, False), (86400, True, True)],
    ids=["its-own", "of-the-next-day", "a-row-without-a-time"],
)
def test_dno_r4_through_the_service_in_the_next_process(
    tmp_path: Path, after: int, old_row: bool, ours: bool
) -> None:
    """Send; a new Python process; read; cancel. The new one has the files of the home alone. A row of the
    order audit without the time is one of an older vth: the content decides."""

    async def work() -> datetime:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            sent = await submit(service, order("c-1", qty=Decimal(200)))
            assert sent["venue_order_id"] == "1001"
            return datetime.fromisoformat(sent["submitted_at"])

    accounts = Accounts(tmp_path)
    created = asyncio.run(work()) + timedelta(seconds=after)
    done = subprocess.run(
        [sys.executable, "-c", "import json, sys, test_order_rules as t\n"
         "t.the_sent_order_in_a_new_process(*json.loads(sys.argv[1]))",
         json.dumps([str(tmp_path), created.isoformat(), old_row])],
        capture_output=True, text=True, timeout=120,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, sys.path))},
    )  # fmt: skip
    assert done.returncode == 0, done.stderr[-2000:]
    names, booked, ended, cancels, last = json.loads(done.stdout)
    name = "c-1" if ours else "dnse-1001"
    assert (names, booked) == ([name, name], {name: 100})
    assert (ended, cancels) == (("ok", 1) if ours else ("ORDER_UNKNOWN", 0))
    assert last == ["cancel", "c-1", ours]


@LISTED
def test_dno_r4_through_the_service_two_days_with_equal_numbers(
    tmp_path: Path, listed: bool, gives_times: bool, new_process: Callable[[], None]
) -> None:
    """DNSE gives number 1001 on two days, to ``c-1`` and to its equal ``c-2``: two fills in the journal,
    each under its own name. Then the number is an equal order of a third day that nobody here sent. With
    the send times it is not ours, and its fill is a third one; without them the content decides."""

    async def day(name: str | None) -> None:
        mock.clock.advance(timedelta(days=1))
        mock._orders.clear()
        mock._executions.clear()
        mock._next_order = 1001
        async with accounts.process() as service:
            await accounts.sign_in(service)
            if name is None:
                assert accounts.venue.order(filled=False) == "1001"
                mock._orders["1001"]["price"] = 25000
            else:
                assert (await submit(service, order(name)))["venue_order_id"] == "1001"
        mock.clock.advance(timedelta(minutes=10))
        parts.fill("1001", 100)
        mock.clock.advance(timedelta(minutes=10))
        for again in (False, True):  # in the process that sent it, and in the next one
            if again:
                new_process()
            async with accounts.process() as service:
                (fill,) = (await service.fills(accounts.sandbox))["fills"]
                assert fill["client_order_id"] == name or name is None

    async def work() -> None:
        for index, name in enumerate(("c-1", "c-2"), 1):
            await day(name)
            fills = _fills(accounts.process())
            assert [(f["fill_id"], f["client_order_id"]) for f in fills] == [
                ("1001-100", n) for n in ("c-1", "c-2")[:index]
            ]
        await day(None)
        fills = _fills(accounts.process())
        last = "dnse-1001" if gives_times else "c-2"
        assert [f["client_order_id"] for f in fills] == ["c-1", "c-2", last]
        assert len({f["at"][:10] for f in fills}) == 3
        async with accounts.process() as service:
            for name in ("c-1", "c-2"):
                assert await outcome(service.cancel(accounts.sandbox, name)) == "ORDER_UNKNOWN"

    accounts = Accounts(tmp_path, prices=True)
    mock, parts = accounts.venue.mock, Partly(accounts, listed)
    run(work())
    assert (len(accounts.venue.writes("POST")), accounts.venue.writes("DELETE")) == (2, [])


def test_dno_r5_through_the_service_a_cancel_uses_the_send_time(
    tmp_path: Path, gives_times: bool
) -> None:
    """In the next process number 1001 is an equal order of the next day, open. With the send times its
    cancel is refused, sends nothing and is not stored as sent. Without them the content decides."""

    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            await submit(service, ORDER)
        row = accounts.venue.mock._orders["1001"]
        row["createdDate"] = _created(accounts.venue, "1001", 86400)
        async with accounts.process() as service:
            code, words, _ = await _said(partial(service.cancel, accounts.sandbox, "c-1"))
            wanted = ("ORDER_UNKNOWN", True) if gives_times else ("ok", False)
            assert (code, "Nothing was cancelled" in words) == wanted
            assert _sent_rows(service)[-1] == ("cancel", "c-1", not gives_times, False)

    accounts = Accounts(tmp_path)
    run(work())
    assert len(accounts.venue.writes("DELETE")) == (not gives_times)


def test_dno_r7_through_the_service_a_refused_order_is_not_sent_and_not_counted(
    tmp_path: Path,
) -> None:
    """A reduce-only order: the dry run says that it would not be sent, ``--live`` twice gives the same
    refusal, and nothing is stored as sent. Of 3 orders for the day, the next one is the second."""

    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
            await submit(service, order("c-1"))
            wrong = order("r-1", reduce_only=True)
            dry = await service.submit(accounts.sandbox, wrong, dry_run=True)
            assert dry["would_submit"] is False
            (rule,) = (c for c in dry["risk"]["checks"] if not c["ok"])
            assert (rule["name"], "reduce_only" in rule["detail"]) == ("venue_rules", True)
            said = [
                await _said(partial(service.submit, accounts.sandbox, wrong, dry_run=False))
                for _ in range(2)
            ]
            assert said[0] == said[1]
            assert (said[0][0], said[0][1][:12]) == ("ORDER_CONSTRAINT", "reduce_only ")
            assert set(service.send_journal(accounts.sandbox).read()) == {"c-1"}
            assert _sent_rows(service) == [
                ("submit", "c-1", True, False),
                ("submit", "r-1", False, True),
                ("submit", "r-1", False, False),
                ("submit", "r-1", False, False),
            ]
            for name, code in (("c-2", "ok"), ("c-3", "ok"), ("c-4", "ORDER_CONSTRAINT")):
                assert await outcome(submit(service, order(name))) == code
            assert set(service.send_journal(accounts.sandbox).read()) == {"c-1", "c-2", "c-3"}

    accounts = Accounts(tmp_path)
    stored = accounts.store.load(SANDBOX.id, "main")
    accounts.store.save(replace(stored, max_orders_per_day=3))
    run(work())
    assert len(accounts.venue.writes("POST")) == 3


@PROCESS
def test_dno_r9_through_the_service_a_cancel_of_a_filled_order_is_not_stored_as_sent(
    tmp_path: Path, new_process: bool
) -> None:
    async def work() -> None:
        service = accounts.process()
        await accounts.sign_in(service)
        await submit(service, ORDER)
        accounts.venue.mock.fill("1001")
        if new_process:
            await service.aclose()
            service = accounts.process()
        assert await outcome(service.cancel(accounts.sandbox, "c-1")) == "ORDER_UNKNOWN"
        assert _sent_rows(service)[-1] == ("cancel", "c-1", False, False)
        await service.aclose()

    accounts = Accounts(tmp_path)
    run(work())
    assert accounts.venue.writes("DELETE") == []


@LISTED
def test_dno_r16_through_the_service_a_page_that_names_an_order_moves_no_state(
    tmp_path: Path, listed: bool, new_process: Callable[[], None]
) -> None:
    """A whole page moves the state of vth's journal. A page that names an order in ``incomplete`` stores its
    fills and moves nothing, however often it is read. The fill that comes later is stored once, and the
    state moves again."""

    async def read(cursor: str | None = None) -> tuple[Any, Any, list[str]]:
        new_process()
        async with accounts.process() as service:
            page = await service.fills(accounts.sandbox, cursor)
            state = service.fill_journal(accounts.sandbox).state()
        return page, state, _journaled(accounts)

    async def work() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)
        now = mock.clock()
        mock.past_order(now - timedelta(minutes=30), 100)
        page, before, _ = await read()
        assert before.cursor == page["cursor"] is not None
        mock.past_order(now - timedelta(minutes=20), 200)
        mock.past_order(now - timedelta(minutes=10), 100)
        mock.late = {"1002": 200}
        for cursor in (page["cursor"], page["cursor"], None):
            short, state, stored = await read(cursor)
            assert short["incomplete"] == ["dnse-1002"]
            assert (state, stored) == (before, ["1001-100", "1003-100"])
        mock.late = {}
        for _ in range(2):
            whole, state, stored = await read(page["cursor"])
            assert ("incomplete" in whole, state.cursor) == (False, whole["cursor"])
            assert stored == ["1001-100", "1002-200", "1003-100"]
        assert state != before

    accounts = Accounts(tmp_path, prices=True)
    mock = accounts.venue.mock
    Partly(accounts, listed)
    run(work())


# --------------------------------- DNO-R20: without market data the tick is 100 VND and the lot 100


@pytest.mark.parametrize("shipped", [False, True], ids=["no profile", "profiles of other steps"])
def test_dno_r20_an_order_without_market_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shipped: bool
) -> None:
    run(testing.an_order_without_market_data(SANDBOX, monkeypatch, tmp_path, shipped=shipped))


# ----- DNO-R21: on the sandbox an unknown price of the order detail keeps no order from being settled


class OnePrice:
    """One order of 100 shares at 25,000, whose price the list, the detail and the execution name or not.

    ``detail``: the fill comes from the order detail. The live connector never asks for one, because DNSE
    lists every execution on live. There the test gives it the detail by hand.
    """

    def __init__(self, side: Side, forget: Callable[[], None], *, detail: bool = True) -> None:
        self.venue, self.forget, self.detail = Venue(side, prices=True), forget, detail
        self.second = SecondRead(self.venue, listed=not detail)
        self.number, self.first = "", None

    async def order(
        self, ago: float, in_list: Any = GONE, price: Any = GONE, **fields: Any
    ) -> None:
        """A new process and a new order, filled ``ago`` seconds ago."""
        self.forget()
        mock, self.first = self.venue.mock, self.first or await self.venue.signed_in()
        mock._orders.clear()
        self.number = mock.past_order(mock.clock() - timedelta(seconds=ago), 100, **fields)
        self.names(in_list, price)

    def names(self, in_list: Any, price: Any) -> None:
        """What DNSE says from now on: the price in the list, and in the detail and the execution."""
        row, (report,) = (
            self.venue.mock._orders[self.number],
            self.venue.mock._executions[self.number],
        )
        for held, name, value in ((row, "averagePrice", in_list), (report, "lastPrice", price)):
            held.pop(name, None)
            held.update({} if value is GONE else {name: value})
        self.second.changes = {"averagePrice": price}

    async def read(self) -> tuple[bool, str, Any]:
        """The next read by a new connector: whether it asked for the order, how it ended and its fills."""
        connector, by_hand = await _later(self.venue, self.first), []
        if self.detail and self.venue.side is Side.LIVE:
            call = connector._call

            async def not_listed(method: str, path: str, **how: Any) -> Any:
                if "/executions/" in path:
                    raise base._NotOnSandbox("not found")
                if "/orders/" in path:
                    by_hand.append(path.rpartition("/")[2])
                    return self.second._answer(
                        httpx.Request(method, f"https://{HOST}{path}")
                    ).json()
                return await call(method, path, **how)

            connector._call = not_listed
        self.venue.requests.clear()
        ended, page = await _read(connector, None)
        asked = _orders_asked(self.venue) or by_hand
        assert asked in ([], [self.number])
        return bool(asked), ended, page.fills if ended == "ok" else None

    async def asked(self, times: int = 3) -> list[bool]:
        """Whether each of the next reads asked for the order. No fill has a price."""
        said = [await self.read() for _ in range(times)]
        for _, ended, fills in said:
            assert ended == "ok"
            assert [(f.price, f.fee) for f in fills] == [(None, None) if self.detail else (0, 0)]
        return [asked for asked, _, _ in said]


def test_dno_r21_an_unknown_price_can_be_settled(new_process: Callable[[], None]) -> None:
    """Drawn environments, sources, prices and ages against a read that asks for all. An order whose fill
    has no price is in memory only on the sandbox, from the detail, after 2 minutes, and while neither
    answer names a price. The page is that of the full read, also after DNSE names a price."""
    rng, seen = random.Random(SEED), set()
    prices = (GONE, GONE, None, None, 0, "0", -1, 24900)
    sides = [
        OnePrice(side, new_process, detail=detail)
        for side in (Side.SANDBOX, Side.LIVE)
        for detail in (True, False)
    ]

    async def same_as_a_full_read(one: OnePrice) -> tuple[bool, Any]:
        kept = base.settled.KEPT
        new_process()
        every = await one.read()
        base.settled.KEPT = kept
        asked, *said = await one.read()
        assert (every[0], said) == (True, list(every[1:]))
        return asked, said[1]

    async def work() -> None:
        for case in range(CASES):
            one, in_list, price = rng.choice(sides), rng.choice(prices), rng.choice(prices)
            age = rng.choice([0, 60, 119, 119.999999, 120, 120.000001, 7200, 200000])
            rest = rng.choice([0, 100])
            state = {"quantity": 200, "orderStatus": "Canceled"} if rest else {}
            await one.order(age, in_list, price, **state)
            none = {GONE, None}
            unknown = one.detail and price in none and in_list in none
            has_price = price not in none and Decimal(price) > 0
            sandbox = one.venue.side is Side.SANDBOX
            keeps = age >= 120 and (has_price or (unknown and sandbox))
            for turn in range(3):
                asked, fills = await same_as_a_full_read(one)
                assert asked is not (keeps and turn > 0), (
                    case,
                    one.venue.side,
                    in_list,
                    price,
                    age,
                )
                for fill in (fills or ()) if one.detail else ():
                    wanted = Decimal(24900) if has_price else None
                    assert (fill.price, fill.fee is None) == (wanted, not has_price), case
            seen.add((sandbox, unknown, age >= 120, keeps))
            one.names(24800, 24800)
            for turn in range(2):
                asked, (fill,) = await same_as_a_full_read(one)
                assert (asked, fill.price) == (turn == 0 or age < 120, 24800), case

    run(work())
    assert {(True, True, True, True), (True, True, False, False)} <= seen
    assert {(False, True, True, False), (False, True, False, False)} <= seen


@pytest.mark.parametrize("nothing", [GONE, None], ids=["no field", "null"])
def test_dno_r21_the_examples(nothing: Any, new_process: Callable[[], None]) -> None:
    """100 of 100 without a price: exactly 2 minutes, and 1 second less until the second is over. A new
    process asks once. On live the order is asked for at every read."""

    async def work() -> None:
        sandbox, live = (OnePrice(side, new_process) for side in (Side.SANDBOX, Side.LIVE))
        await sandbox.order(120, nothing, nothing)
        assert await sandbox.asked() == [True, False, False]
        new_process()
        assert await sandbox.asked() == [True, False, False]
        await sandbox.order(119, nothing, nothing)
        assert await sandbox.asked() == [True, True, True]
        sandbox.venue.mock.clock.advance(timedelta(seconds=1))
        assert await sandbox.asked() == [True, False, False]
        for ago in (120, 7200):
            await live.order(ago, nothing, nothing)
            assert await live.asked() == [True, True, True]

    run(work())


def test_dno_r21_a_price_of_0_in_the_detail_is_asked_for(new_process: Callable[[], None]) -> None:
    async def work() -> None:
        one = OnePrice(Side.SANDBOX, new_process)
        for in_list in (GONE, None, 0, 24900):
            for zero in (0, "0"):
                await one.order(7200, in_list, zero)
                assert await one.asked() == [True, True, True], (in_list, zero)

    run(work())


def test_dno_r21_a_price_that_only_the_list_names_is_asked_for(
    new_process: Callable[[], None],
) -> None:
    async def work() -> None:
        one = OnePrice(Side.SANDBOX, new_process)
        for in_list in (24900, "24900", 0):
            for nothing in (GONE, None):
                await one.order(7200, in_list, nothing)
                assert await one.asked() == [True, True, True], (in_list, nothing)

    run(work())


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE])
def test_dno_r21_an_execution_without_a_price_is_asked_for(
    side: Side, new_process: Callable[[], None]
) -> None:
    async def work() -> None:
        one = OnePrice(side, new_process, detail=False)
        await one.order(7200)
        assert await one.asked() == [True, True, True]

    run(work())


@pytest.mark.parametrize("later", [False, True], ids=["same process", "new process"])
def test_dno_r21_a_price_that_is_named_later_is_read(
    later: bool, new_process: Callable[[], None]
) -> None:
    async def work() -> None:
        one = OnePrice(Side.SANDBOX, new_process)
        await one.order(7200)
        assert await one.asked() == [True, False, False]
        for price in (24900, 24800):
            one.names(price, price)
            if later:
                new_process()
            for asks in (True, False):
                asked, _, (fill,) = await one.read()
                assert (asked, fill.price) == (asks, price)
                assert fill.fee is not None

    run(work())
