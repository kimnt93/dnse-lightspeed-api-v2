"""A cash figure that DNSE does not send: both connectors name it and never show zero."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from vector_trading.connectors.models import Environment
from venue import LIVE, SANDBOX, Accounts

from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing
from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import Side


class TestSandbox(testing.CashCase):
    connector_class = SANDBOX


class TestLive(testing.CashCase):
    connector_class = LIVE
    environment = Environment.LIVE


@pytest.mark.parametrize("side", [Side.SANDBOX, Side.LIVE], ids=["sandbox", "live"])
def test_the_account_command(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, side: Side) -> None:
    accounts = Accounts(tmp_path)
    venue = accounts.venues[side]
    line = testing.BalancesLine(venue.mock)
    venue.answer = line.handler

    async def sign_in() -> None:
        async with accounts.process() as service:
            await accounts.sign_in(service)

    asyncio.run(sign_in())
    target = accounts.live if side is Side.LIVE else accounts.sandbox
    testing.the_account_command_names_a_missing_field(
        monkeypatch, tmp_path, line, accounts.process, target
    )
