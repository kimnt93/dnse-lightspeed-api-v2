"""The sandbox connector on answers in the shape that DNSE's sandbox sent on 28 December 2026, with made-up
values (`_dnse/NOTES.md`, "What the sandbox answers")."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from test_stream import order as documented
from test_stream import read
from venue import CODE, FIELDS, ORDER, SANDBOX, Accounts, Venue

from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import Side


def test_the_sandbox_answers_in_its_real_shape() -> None:
    mock = Venue(Side.SANDBOX).mock
    asyncio.run(testing.the_sandbox_answers_in_its_real_shape(SANDBOX, mock, ORDER))


def test_the_sandbox_through_the_service(tmp_path: Path) -> None:
    accounts = Accounts(tmp_path)
    tape = testing.SeenTape(accounts.venue.mock)
    accounts.venue.answer = tape.handler

    def enable(vth: Any) -> None:
        vth.enable_live(Accounts.sandbox, max_order_value="2500000", caps_currency="VND")

    asyncio.run(
        testing.the_sandbox_through_the_service(
            accounts.process,
            lambda _vth: None,
            (dict(FIELDS), dict(CODE)),
            enable,
            Accounts.sandbox,
            ORDER,
            tape,
        )
    )


def test_dno_r21_through_the_service_orders_without_a_price_are_asked_once(tmp_path: Path) -> None:
    accounts = Accounts(tmp_path)
    tape = testing.SeenTape(accounts.venue.mock)
    accounts.venue.answer = tape.handler
    asyncio.run(
        testing.filled_orders_without_a_price_are_asked_once(
            accounts.process,
            lambda _vth: None,
            (dict(FIELDS), dict(CODE)),
            Accounts.sandbox,
            tape,
            tmp_path,
        )
    )


def test_the_order_event_of_the_sandbox_is_read() -> None:
    """The event has a price, a fee and times with 9 decimals. It says the same as the documented one: the
    account is to be read again."""
    mock = Venue(Side.SANDBOX).mock
    event = mock.order_event(mock.past_order(mock.clock(), 100))
    assert {"averagePrice", "feeRate"} <= set(event["order"])
    recorded = testing.fixture("seen_order_event")["message"]
    for message in (event, recorded):
        said = read(Side.SANDBOX, message)
        assert said == read(Side.SANDBOX, documented(100))
        assert said.events
