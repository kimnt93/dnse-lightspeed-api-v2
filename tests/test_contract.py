"""Both connectors meet the core's contract, over DNSE's stand-in. Only the sandbox takes an order."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import ClassVar

import httpx
import pytest
from vector_trading.connectors.base import Connector
from vector_trading.connectors.models import ConnectorConfig, Environment
from vector_trading.extensions.testing import check_connector

from vth.community_kimnt93.dnse_lightspeed_api_v2 import (
    DnseLightspeedApiV2,
    DnseLightspeedApiV2Sandbox,
)
from vth.community_kimnt93.dnse_lightspeed_api_v2._dnse import testing


@pytest.mark.parametrize("cls", [DnseLightspeedApiV2, DnseLightspeedApiV2Sandbox])
def test_the_connector_meets_the_contract(cls: type[Connector]) -> None:
    check_connector(cls)


class _Contract(testing.ContractCase):
    environment: Environment
    options: ClassVar[dict[str, str]] = {}

    @pytest.fixture
    def config(self) -> ConnectorConfig:
        return ConnectorConfig(
            connector_id=self.connector_class.id,
            account="main",
            environment=self.environment,
            fields=self.credentials(),
            options=self.options,
        )

    @pytest.fixture
    def connector(
        self, config: ConnectorConfig, mock: testing.DnseMock, clock: testing.MockClock
    ) -> Iterator[Connector]:
        self._contract_mock = mock
        http = httpx.AsyncClient(
            base_url=self.connector_class.base_urls[config.environment],
            transport=httpx.MockTransport(mock.handler),
        )
        connector = self.connector_class(config, http=http, clock=clock)
        mock.attach(connector)
        yield connector
        asyncio.run(http.aclose())


class TestSandboxContract(_Contract):
    connector_class = DnseLightspeedApiV2Sandbox
    environment = Environment.SANDBOX
    options: ClassVar[dict[str, str]] = {"fills_page_size": "2"}  # three fills need two pages


class TestLiveContract(_Contract):
    connector_class = DnseLightspeedApiV2
    environment = Environment.LIVE

    def answers(self) -> dict[str, dict[str, str]]:
        return {}  # the key is the whole sign-in
