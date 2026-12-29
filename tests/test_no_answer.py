"""DNSE cannot be reached: what both connectors say of a sign-in, a read, a plan, an order and a cancel."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any

import httpx
import pytest
from vector_trading.connectors.models import Environment
from venue import FIELDS, LIVE, ORDER, SANDBOX, Accounts

from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import ENDPOINTS, Side


def _rows(side: Side) -> tuple[tuple[str, str], ...]:
    """The rows of the endpoint table of one connector: each of them must have failed."""
    paths = [(row.method, row.path) for row in ENDPOINTS if side in row.side]
    for name in ("accountNo", "orderId", "symbol"):
        paths = [(method, path.replace(f"{{{name}}}", "[^/]+")) for method, path in paths]
    return tuple(paths)


class TestSandbox(testing.NoAnswerCase):
    connector_class = SANDBOX
    requests = _rows(Side.SANDBOX)


class TestLive(testing.NoAnswerCase):
    """It sends no order, so nothing it says has an unknown outcome."""

    connector_class = LIVE
    environment = Environment.LIVE
    requests = _rows(Side.LIVE)


@pytest.mark.parametrize("error", [httpx.ReadTimeout, httpx.ConnectError])
def test_through_the_service(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: type[httpx.TransportError]
) -> None:
    monkeypatch.setattr(os, "fsync", lambda _descriptor: None)  # many homes; no wait for the disk
    homes = iter(range(1000))

    def new_home() -> tuple[testing.BrokenLine, Any]:
        accounts = Accounts(tmp_path / str(next(homes)))
        line = testing.BrokenLine(accounts.venue.mock)
        accounts.venue.answer = line.handler
        return line, accounts.process()

    email = {"otp_type": "email_otp"}
    steps = (dict(FIELDS), email, {**email, "passcode": testing.OTP_CODE})

    def enable(vth: Any) -> None:
        vth.enable_live(Accounts.sandbox, max_order_value="2500000", caps_currency="VND")

    asyncio.run(
        testing.through_the_service_without_an_answer(
            new_home, lambda _vth: None, steps, enable, Accounts.sandbox, ORDER, error
        )
    )
